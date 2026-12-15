package fulfillment

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// ErrInvalidTransition is returned when a requested status change violates the order state machine.
// ErrInvalidTransition возвращается, когда запрошенный переход статуса нарушает правила состояний заказа.
var ErrInvalidTransition = errors.New("invalid order status transition")

// OrderEventEntry describes a status transition record persisted to the order_events audit log.
// OrderEventEntry описывает запись о смене статуса для журнала событий order_events.
type OrderEventEntry struct {
	OrderID string
	Status  string
	Source  string
	Comment string
}

// Repository manages order statuses and immutable audit entries in PostgreSQL.
// Repository управляет статусами заказов и неизменяемым журналом событий в PostgreSQL.
type Repository struct {
	pool *pgxpool.Pool
}

// NewRepository creates a Repository backed by the given PostgreSQL connection pool.
// NewRepository создает Repository на базе переданного пула подключений PostgreSQL.
func NewRepository(pool *pgxpool.Pool) *Repository {
	return &Repository{
		pool: pool,
	}
}

// TransitionOrder atomically validates and applies an order status change and appends an order_events row.
// Returns changed=false with nil error when the order already has the target status.
// TransitionOrder атомарно проверяет и применяет смену статуса заказа и пишет запись в order_events.
// Возвращает changed=false и nil-ошибку, если заказ уже находится в целевом статусе.
func (r *Repository) TransitionOrder(ctx context.Context, entry OrderEventEntry) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}

	orderUUID, err := uuid.Parse(strings.TrimSpace(entry.OrderID))
	if err != nil {
		return false, fmt.Errorf("parse order_id %q: %w", entry.OrderID, err)
	}

	targetStatus := strings.ToUpper(strings.TrimSpace(entry.Status))
	if targetStatus == "" {
		return false, fmt.Errorf("target status is empty for order_id=%s", entry.OrderID)
	}

	source := strings.TrimSpace(entry.Source)
	if source == "" {
		source = "fulfillment-service"
	}

	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return false, fmt.Errorf("begin tx for order_id=%s: %w", entry.OrderID, err)
	}
	// Roll back with a detached context so cleanup still runs if the caller context was canceled.
	// Откатываем транзакцию через отвязанный контекст, чтобы откат сработал даже при отмене ctx.
	defer func() {
		_ = tx.Rollback(context.WithoutCancel(ctx))
	}()

	// Lock the order row with FOR UPDATE to serialize concurrent transitions for the same order.
	// Блокируем строку заказа через FOR UPDATE, чтобы сериализовать параллельные переходы по одному заказу.
	var currentStatus string
	err = tx.QueryRow(ctx,
		`SELECT status FROM orders WHERE id = $1 FOR UPDATE`,
		orderUUID,
	).Scan(&currentStatus)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return false, fmt.Errorf("order not found: order_id=%s: %w", entry.OrderID, err)
		}
		return false, fmt.Errorf("select order status for order_id=%s: %w", entry.OrderID, err)
	}

	currentNorm := strings.ToUpper(strings.TrimSpace(currentStatus))

	// Treat matching target status as a no-op to keep duplicate event deliveries idempotent.
	// Считаем совпадение целевого статуса no-op операцией, чтобы дубликаты событий были идемпотентны.
	if currentNorm == targetStatus {
		if err := tx.Commit(ctx); err != nil {
			return false, fmt.Errorf("commit idempotent tx for order_id=%s: %w", entry.OrderID, err)
		}
		return false, nil
	}

	if !CanTransition(currentNorm, targetStatus) {
		return false, fmt.Errorf("%w: from %s to %s (order_id=%s)",
			ErrInvalidTransition, currentNorm, targetStatus, entry.OrderID)
	}

	now := time.Now().UTC()
	cmdTag, err := tx.Exec(ctx,
		`UPDATE orders SET status = $1, updated_at = $2 WHERE id = $3`,
		targetStatus, now, orderUUID,
	)
	if err != nil {
		return false, fmt.Errorf("update order status for order_id=%s: %w", entry.OrderID, err)
	}
	if cmdTag.RowsAffected() == 0 {
		return false, fmt.Errorf("no rows updated for order_id=%s", entry.OrderID)
	}

	eventID := uuid.New()
	_, err = tx.Exec(ctx,
		`INSERT INTO order_events (id, order_id, status, source, comment, created_at)
		 VALUES ($1, $2, $3, $4, $5, $6)`,
		eventID, orderUUID, targetStatus, source, entry.Comment, now,
	)
	if err != nil {
		return false, fmt.Errorf("insert order_event for order_id=%s: %w", entry.OrderID, err)
	}

	if err := tx.Commit(ctx); err != nil {
		return false, fmt.Errorf("commit tx for order_id=%s: %w", entry.OrderID, err)
	}

	return true, nil
}
