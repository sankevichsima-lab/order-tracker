package fulfillment

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"strings"
	"time"

	"github.com/sankevichsima-lab/order-tracker/internal/events"
)

type OrderItem struct {
	SKU      string `json:"sku"` // Артикул товара из JSON-поля "sku"
	Quantity int    `json:"quantity"`
}

// OrderCreatedPayload описывает структуру данных внутри поля Payload
// для события создания заказа (order.created).
type OrderCreatedPayload struct {
	DealID string      `json:"deal_id,omitempty"` // Необязательный ID сделки; omitempty нужен при обратной сериализации в JSON
	Items  []OrderItem `json:"items"`             // Список позиций заказа из JSON-массива "items"
}

// HandleOrderEvent проверяет входящий конверт события, распаковывает Payload
// в типизированную структуру и проверяет базовую корректность данных заказа.
func HandleOrderEvent(ctx context.Context, env events.Envelope) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	if env.EventType == events.TopicOrderCreated {
		log.Printf("skipping event with unexpected type: event_id=%s type=%s order_id=%s",
			env.EventID,
			env.EventType,
			env.OrderID)
		return nil
	}

	var payload OrderCreatedPayload
	err := json.Unmarshal(env.Payload, &payload)
	if err != nil {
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

	for i, item := range payload.Items {
		if strings.TrimSpace(item.SKU) == "" || item.Quantity <= 0 {
			return fmt.Errorf("invalid item at index %d (sku=%q, qty=%d) for order_id=%s",
				i,
				item.SKU,
				item.Quantity,
				env.OrderID)
		}
	}

	log.Printf("parsed order.created: event_id=%s order_id=%s deal_id=%s items_count=%d occurred_at=%s",
		env.EventID,
		env.OrderID,
		payload.DealID,
		len(payload.Items),
		env.OccurredAt.Format(time.RFC3339))

	return nil
}
