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

// ErrInvalidTransition возвращается, когда переход между статусами заказа
// запрещён правилами жизненного цикла (CanTransition вернул false).
var ErrInvalidTransition = errors.New("invalid order status transition")

// OrderEventEntry описывает запись для неизменяемого журнала order_events.
type OrderEventEntry struct {
	OrderID string // Идентификатор заказа (UUID в строковом виде)
	Status  string // Новый/зафиксированный статус заказа
	Source  string // Сервис/компонент, который зафиксировал событие (например, fulfillment-service)
	Comment string // Пояснение/контекст перехода статуса
}

// Repository управляет статусами заказов и записью истории в order_events.
type Repository struct {
	pool *pgxpool.Pool // Пул подключений к PostgreSQL
}

// NewRepository создаёт новый репозиторий для работы с orders и order_events.
func NewRepository(pool *pgxpool.Pool) *Repository {
	return &Repository{
		pool: pool,
	}
}

// TransitionOrder атомарно проверяет возможность смены статуса заказа,
// обновляет orders.status и добавляет запись в order_events внутри одной транзакции.
// Если заказ уже находится в нужном статусе, операция завершается идемпотентно (nil).
func (r *Repository) TransitionOrder(ctx context.Context, entry OrderEventEntry) (bool, error) {
	// Проверяем, что контекст ещё активен.
	if err := ctx.Err(); err != nil {
		return false, err
	}

	// Проверяем корректность UUID заказа до обращения к БД.
	orderUUID, err := uuid.Parse(strings.TrimSpace(entry.OrderID))
	if err != nil {
		return false, fmt.Errorf("parse order_id %q: %w", entry.OrderID, err)
	}

	// Нормализуем целевой статус (верхний регистр, без лишних пробелов).
	targetStatus := strings.ToUpper(strings.TrimSpace(entry.Status))
	if targetStatus == "" {
		return false, fmt.Errorf("target status is empty for order_id=%s", entry.OrderID)
	}

	source := strings.TrimSpace(entry.Source)
	if source == "" {
		source = "fulfillment-service"
	}

	// Открываем транзакцию: обновление заказа и запись в журнал должны пройти вместе.
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return false, fmt.Errorf("begin tx for order_id=%s: %w", entry.OrderID, err)
	}
	// Откатываем транзакцию при любой ошибке до tx.Commit; context.WithoutCancel
	// позволяет корректно откатить tx даже если родительский ctx уже отменился.
	defer func() {
		_ = tx.Rollback(context.WithoutCancel(ctx))
	}()

	// Читаем текущий статус заказа и ставим блокировку FOR UPDATE на строку заказа,
	// чтобы параллельные обработчики по этому же order_id не работали с устаревшими данными.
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

	// Идемпотентность: если заказ уже в целевом статусе, повторное событие
	// не меняет состояние и не плодит дубли в order_events.
	if currentNorm == targetStatus {
		if err := tx.Commit(ctx); err != nil {
			return false, fmt.Errorf("commit idempotent tx for order_id=%s: %w", entry.OrderID, err)
		}
		return false, nil
	}

	// Проверяем разрешённость перехода по нашей карте состояний.
	if !CanTransition(currentNorm, targetStatus) {
		return false, fmt.Errorf("%w: from %s to %s (order_id=%s)",
			ErrInvalidTransition, currentNorm, targetStatus, entry.OrderID)
	}

	// Обновляем статус и время изменения в таблице orders.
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

	// Добавляем неизменяемую запись о смене статуса в журнал order_events.
	eventID := uuid.New()
	_, err = tx.Exec(ctx,
		`INSERT INTO order_events (id, order_id, status, source, comment, created_at)
		 VALUES ($1, $2, $3, $4, $5, $6)`,
		eventID, orderUUID, targetStatus, source, entry.Comment, now,
	)
	if err != nil {
		return false, fmt.Errorf("insert order_event for order_id=%s: %w", entry.OrderID, err)
	}

	// Фиксируем транзакцию: и статус заказа, и запись в истории теперь видны другим подключениям.
	if err := tx.Commit(ctx); err != nil {
		return false, fmt.Errorf("commit tx for order_id=%s: %w", entry.OrderID, err)
	}

	// true означает, что статус реально изменился и событие добавлено в order_events.
	return true, nil
}
