package fulfillment

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"math"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sankevichsima-lab/order-tracker/internal/events"
	"github.com/sankevichsima-lab/order-tracker/internal/inventory"
)

// OrderItem represents a single line item inside an order payload.
// OrderItem описывает одну товарную позицию внутри payload заказа.
type OrderItem struct {
	SKU      string `json:"sku"`
	Quantity int    `json:"quantity"`
}

// OrderCreatedPayload holds the payload data for an order.created event.
// OrderCreatedPayload описывает данные payload для события создания заказа (order.created).
type OrderCreatedPayload struct {
	DealID string      `json:"deal_id,omitempty"`
	Items  []OrderItem `json:"items"`
}

// ItemsReservedPayload holds the payload emitted after inventory reservation succeeds.
// ItemsReservedPayload описывает payload события успешного резервирования товаров.
type ItemsReservedPayload struct {
	DealID string                   `json:"deal_id,omitempty"`
	Items  []inventory.ReservedItem `json:"items"`
}

// OrderEventHandler processes incoming order lifecycle events and coordinates inventory and status updates.
// OrderEventHandler обрабатывает входящие события жизненного цикла заказа и координирует склад и статусы.
type OrderEventHandler struct {
	pool            *pgxpool.Pool
	repo            *inventory.Repository
	producer        *events.Producer
	fulfillmentRepo *Repository
}

// NewOrderEventHandler creates an OrderEventHandler with its required dependencies.
// NewOrderEventHandler создает обработчик событий заказа с необходимыми зависимостями.
func NewOrderEventHandler(pool *pgxpool.Pool, repo *inventory.Repository, producer *events.Producer, fulfillmentRepo *Repository) *OrderEventHandler {
	return &OrderEventHandler{
		pool:            pool,
		repo:            repo,
		producer:        producer,
		fulfillmentRepo: fulfillmentRepo,
	}
}

// Handle routes an incoming event envelope by EventType to its corresponding handler.
// Handle маршрутизирует входящий конверт события по EventType в нужный обработчик.
func (h *OrderEventHandler) Handle(ctx context.Context, env events.Envelope) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	switch env.EventType {
	case events.TopicOrderCreated:
		return h.handleOrderCreated(ctx, env)
	case events.TopicItemsReserved:
		return h.applyStatusTransition(
			ctx,
			env,
			StatusReserved,
			"items reserved; order marked as RESERVED",
		)
	case events.TopicShipmentDispatched:
		return h.applyStatusTransition(
			ctx,
			env,
			StatusDispatched,
			"shipment dispatched; order marked as DISPATCHED",
		)
	case events.TopicOrderCancelled:
		return h.handleOrderCancelled(ctx, env)
	default:
		log.Printf("skipping event with unexpected type: event_id=%s type=%s order_id=%s",
			env.EventID,
			env.EventType,
			env.OrderID)
		return nil
	}
}

func (h *OrderEventHandler) handleOrderCancelled(ctx context.Context, env events.Envelope) error {
	if h.fulfillmentRepo == nil {
		return fmt.Errorf("fulfillment repository is nil (event_id=%s, order_id=%s)",
			env.EventID, env.OrderID)
	}

	changed, err := h.fulfillmentRepo.TransitionOrder(ctx, OrderEventEntry{
		OrderID: env.OrderID,
		Status:  StatusCancelled,
		Source:  "fulfillment-service",
		Comment: fmt.Sprintf("order cancelled; order marked as CANCELLED (event_id=%s)", env.EventID),
	})
	if err != nil {
		// Ignore invalid transitions (e.g., cancelling an already delivered order) to avoid retry loops.
		// Игнорируем невалидные переходы (например, отмену уже доставленного заказа), чтобы не зацикливать ретраи.
		if errors.Is(err, ErrInvalidTransition) {
			log.Printf("ignoring invalid transition on cancel: event_id=%s type=%s order_id=%s err=%v",
				env.EventID, env.EventType, env.OrderID, err)
			return nil
		}
		return fmt.Errorf("transition order to %s (event_id=%s, order_id=%s): %w",
			StatusCancelled, env.EventID, env.OrderID, err)
	}

	// Skip releasing stock on duplicate cancellation events so reserved stock is not released twice.
	// Пропускаем снятие резерва при дубликате отмены, чтобы не освободить остатки повторно.
	if !changed {
		log.Printf("idempotent cancel event skipped: event_id=%s type=%s order_id=%s status=%s",
			env.EventID, env.EventType, env.OrderID, StatusCancelled)
		return nil
	}

	if h.repo == nil || h.pool == nil {
		log.Printf("order cancelled without inventory release (repo/pool nil): event_id=%s order_id=%s",
			env.EventID, env.OrderID)
		return nil
	}

	tx, err := h.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin tx to release reservation for order_id=%s: %w", env.OrderID, err)
	}

	defer func() {
		_ = tx.Rollback(context.WithoutCancel(ctx))
	}()

	rows, err := tx.Query(ctx, `
		SELECT product_id::text, quantity
		FROM order_items
		WHERE order_id = $1::uuid
	`, env.OrderID)
	if err != nil {
		return fmt.Errorf("query order_items for order_id=%s: %w", env.OrderID, err)
	}
	defer rows.Close()

	var releaseInputs []inventory.ReserveInput
	for rows.Next() {
		var (
			productID string
			qty       int32
		)

		if err := rows.Scan(&productID, &qty); err != nil {
			return fmt.Errorf("scan order_item for order_id=%s: %w", env.OrderID, err)
		}

		releaseInputs = append(releaseInputs, inventory.ReserveInput{
			ProductId: productID,
			Quantity:  qty,
		})
	}

	if err := rows.Err(); err != nil {
		return fmt.Errorf("iterate order_items for order_id=%s: %w", env.OrderID, err)
	}

	if len(releaseInputs) == 0 {
		if err := tx.Commit(ctx); err != nil {
			return fmt.Errorf("commit empty release tx for order_id=%s: %w", env.OrderID, err)
		}
		log.Printf("order cancelled with no items to release: event_id=%s order_id=%s",
			env.EventID, env.OrderID)
		return nil
	}

	if err := h.repo.ReleaseItems(ctx, tx, releaseInputs); err != nil {
		return fmt.Errorf("release items for order_id=%s: %w", env.OrderID, err)
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit release tx for order_id=%s: %w", env.OrderID, err)
	}

	log.Printf("order cancelled and reservation released: event_id=%s order_id=%s released_items=%d occurred_at=%s",
		env.EventID,
		env.OrderID,
		len(releaseInputs),
		env.OccurredAt.Format(time.RFC3339),
	)

	return nil
}

func (h *OrderEventHandler) publishItemsReserved(
	ctx context.Context,
	sourceEnv events.Envelope,
	dealID string,
	reserved []inventory.ReservedItem,
) {
	if h.producer == nil {
		return
	}

	reservedPayload := ItemsReservedPayload{
		DealID: dealID,
		Items:  reserved,
	}

	rawPauload, err := json.Marshal(reservedPayload)
	if err != nil {
		log.Printf("marshal items.reserved payload: event_id=%s order_id=%s err=%v",
			sourceEnv.EventID, sourceEnv.OrderID, err)
		return
	}

	// Keep OrderID as the event key so downstream consumers preserve per-order event ordering.
	// Сохраняем OrderID в конверте, чтобы события одного заказа оставались в одной партиции Kafka.
	now := time.Now().UTC()
	reservedEnv := events.Envelope{
		EventID:    uuid.NewString(),
		EventType:  events.TopicItemsReserved,
		OrderID:    sourceEnv.OrderID,
		OccurredAt: now,
		Payload:    rawPauload,
	}

	// Detach from parent cancellation with a bounded timeout so Kafka publish is not aborted mid-flight.
	// Отвязываем от отмены родительского ctx с таймаутом, чтобы публикация в Kafka не обрывалась на лету.
	pubCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()

	if err := h.producer.Publish(pubCtx, events.TopicItemsReserved, reservedEnv); err != nil {
		log.Printf("publish %s failed: event_id=%s order_id=%s err=%v",
			events.TopicItemsReserved, reservedEnv.EventID, sourceEnv.OrderID, err)
	}
}

func (h *OrderEventHandler) applyStatusTransition(
	ctx context.Context,
	env events.Envelope,
	targetStatus string,
	comment string,
) error {
	if h.fulfillmentRepo == nil {
		return fmt.Errorf("fulfillment repository is nil (event_id=%s, order_id=%s)",
			env.EventID, env.OrderID)
	}

	changed, err := h.fulfillmentRepo.TransitionOrder(ctx, OrderEventEntry{
		OrderID: env.OrderID,
		Status:  targetStatus,
		Source:  "fulfillment-service",
		Comment: fmt.Sprintf("%s (event_id=%s)", comment, env.EventID),
	})
	if err != nil {
		// Treat invalid state transitions as non-retriable so out-of-order or post-cancel events do not loop.
		// Считаем недопустимые переходы статусов неретрабельными, чтобы события не зацикливали консьюмер.
		if errors.Is(err, ErrInvalidTransition) {
			log.Printf("ignoring invalid transition: event_id=%s type=%s order_id=%s err=%v",
				env.EventID, env.EventType, env.OrderID, err)
			return nil
		}
		return fmt.Errorf("transition order to %s (event_id=%s, order_id=%s): %w",
			targetStatus, env.EventID, env.OrderID, err)
	}

	if !changed {
		log.Printf("idempotent event skipped: event_id=%s type=%s order_id=%s status=%s",
			env.EventID, env.EventType, env.OrderID, targetStatus)
		return nil
	}

	log.Printf("order status updated: event_id=%s type=%s order_id=%s status=%s occurred_at=%s",
		env.EventID,
		env.EventType,
		env.OrderID,
		targetStatus,
		env.OccurredAt.Format(time.RFC3339))

	return nil
}

func (h *OrderEventHandler) handleOrderCreated(ctx context.Context, env events.Envelope) error {
	var payload OrderCreatedPayload
	if err := json.Unmarshal(env.Payload, &payload); err != nil {
		return fmt.Errorf("unmarshal order.created payload (event_id=%s, order_id=%s): %w",
			env.EventID,
			env.OrderID,
			err)
	}

	if len(payload.Items) == 0 {
		return fmt.Errorf("order.created payload has no items (event_id=%s, order_id=%s)",
			env.EventID,
			env.OrderID)
	}

	// Validate item quantities and int32 bounds before starting a database transaction.
	// Проверяем позиции и границы int32 до открытия транзакции в базе.
	for i, item := range payload.Items {
		if strings.TrimSpace(item.SKU) == "" || item.Quantity <= 0 {
			return fmt.Errorf("invalid item at index %d (sku=%q, qty=%d) for order_id=%s",
				i,
				item.SKU,
				item.Quantity,
				env.OrderID)
		}

		if item.Quantity > math.MaxInt32 {
			return fmt.Errorf("quantity overflow at index %d (qty=%d) for order_id=%s",
				i,
				item.Quantity,
				env.OrderID)
		}
	}

	tx, err := h.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin tx for order_id=%s: %w", env.OrderID, err)
	}
	defer func() {
		_ = tx.Rollback(context.WithoutCancel(ctx))
	}()

	reserveInputs := make([]inventory.ReserveInput, 0, len(payload.Items))
	for _, item := range payload.Items {
		cleanSKU := strings.TrimSpace(item.SKU)
		productID, err := h.repo.GetProductIDBySKU(ctx, tx, cleanSKU)
		if err != nil {
			return fmt.Errorf("resolve sku %q for order_id=%s: %w", cleanSKU, env.OrderID, err)
		}

		reserveInputs = append(reserveInputs, inventory.ReserveInput{
			ProductId: productID,
			Quantity:  int32(item.Quantity),
		})
	}

	reserved, err := h.repo.ReservedItems(ctx, tx, reserveInputs)
	if err != nil {
		return fmt.Errorf("reserve items for order_id=%s: %w", env.OrderID, err)
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit tx for order_id=%s: %w", env.OrderID, err)
	}

	log.Printf("reserved items for order.created: event_id=%s order_id=%s deal_id=%s reserved_count=%d occurred_at=%s",
		env.EventID,
		env.OrderID,
		payload.DealID,
		len(reserved),
		env.OccurredAt.Format(time.RFC3339))

	h.publishItemsReserved(ctx, env, payload.DealID, reserved)

	return nil
}
