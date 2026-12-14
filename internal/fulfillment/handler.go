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

// OrderItem описывает одну товарную позицию внутри заказа.
type OrderItem struct {
	SKU      string `json:"sku"`      // Артикул товара из JSON-поля "sku"
	Quantity int    `json:"quantity"` // Количество единиц товара из JSON-поля "quantity"
}

// OrderCreatedPayload описывает структуру данных внутри поля Payload
// для события создания заказа (order.created).
type OrderCreatedPayload struct {
	DealID string      `json:"deal_id,omitempty"` // Необязательный ID сделки; omitempty нужен при обратной сериализации в JSON
	Items  []OrderItem `json:"items"`             // Список позиций заказа из JSON-массива "items"
}

// ItemsReservedPayload описывает полезную нагрузку события успешного резервирования товаров.
type ItemsReservedPayload struct {
	DealID string                   `json:"deal_id,omitempty"` // Необязательный ID сделки; omitempty нужен при обратной сериализации в JSON
	Items  []inventory.ReservedItem `json:"items"`             // Фактически зарезервированные позиции с ценой и количеством
}

// OrderEventHandler обрабатывает входящие события заказов и атомарно
// резервирует товары на складе в PostgreSQL.
type OrderEventHandler struct {
	pool            *pgxpool.Pool         // Пул подключений к PostgreSQL
	repo            *inventory.Repository // Репозиторий операций с остатками товаров
	producer        *events.Producer      // Продюсер Kafka для публикации событий
	fulfillmentRepo *Repository           // НОВОЕ: репозиторий смены статусов заказа и записи в order_events
}

// NewOrderEventHandler создаёт обработчик событий заказа с нужными зависимостями.
func NewOrderEventHandler(pool *pgxpool.Pool, repo *inventory.Repository, producer *events.Producer, fulfillmentRepo *Repository) *OrderEventHandler {
	return &OrderEventHandler{
		pool:            pool,
		repo:            repo,
		producer:        producer,
		fulfillmentRepo: fulfillmentRepo,
	}
}

// Handle проверяет конверт события, валидирует payload заказа и внутри транзакции
// находит товары по SKU и резервирует их остатки в таблице products.
func (h *OrderEventHandler) Handle(ctx context.Context, env events.Envelope) error {
	// Если контекст уже отменён (например, при остановке сервиса) — сразу выходим.
	if err := ctx.Err(); err != nil {
		return err
	}

	// Пропускаем события с типом, отличным от order.created.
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
		return h.applyStatusTransition(
			ctx,
			env,
			StatusCancelled,
			"order cancelled; order marked as CANCELLED",
		)
	default:
		log.Printf("skipping event with unexpected type: event_id=%s type=%s order_id=%s",
			env.EventID,
			env.EventType,
			env.OrderID)
		return nil
	}
}

// publishItemsReserved формирует и публикует событие items.reserved в Kafka
// после успешного резервирования позиций в БД.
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

	// Формируем новый конверт события: свой EventID, тип items.reserved и тот же OrderID,
	// чтобы Kafka направила его в ту же партицию, что и исходное событие заказа.
	now := time.Now().UTC()
	reservedEnv := events.Envelope{
		EventID:    uuid.NewString(),
		EventType:  events.TopicItemsReserved,
		OrderID:    sourceEnv.OrderID,
		OccurredAt: now,
		Payload:    rawPauload,
	}

	// Отдельный таймаут на отправку в Kafka, чтобы медленная сеть не подвешивала обработку;
	pubCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()

	if err := h.producer.Publish(pubCtx, events.TopicItemsReserved, reservedEnv); err != nil {
		log.Printf("publish %s failed: event_id=%s order_id=%s err=%v",
			events.TopicItemsReserved, reservedEnv.EventID, sourceEnv.OrderID, err)
	}
}

// applyStatusTransition выполняет атомарную смену статуса заказа и запись в order_events
// через fulfillmentRepo, учитывая идемпотентность и правила переходов.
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
		// Если переход запрещён (например, заказ уже отменён или событие пришло не в том порядке),
		// логируем и возвращаем nil, чтобы не зацикливать консьюмер на невалидном переходе.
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

// handleOrderCreated валидирует payload заказа, внутри транзакции находит товары
// по SKU и резервирует их остатки в таблице products, затем публикует items.reserved.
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

	// Валидируем каждую позицию до открытия транзакции БД.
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

	// Собираем позиции в формат репозитория (ProductId + Quantity).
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
