package events

import (
	"encoding/json"
	"time"
)

const (
	TopicOrderCreated       = "order.created"
	TopicItemsReserved      = "items.reserved"
	TopicShipmentDispatched = "shipment.dispatched"
	TopicOrderCancelled     = "order.cancelled"
)

type Envelope struct {
	EventID    string          `json:"event_id"`    // Уникальный ID конкретного события (удобно для логов и дедупликации)
	EventType  string          `json:"event_type"`  // Тип события, например "order.created" или "order.cancelled"
	OrderID    string          `json:"order_id"`    // ID заказа — по нему же задаём Key в Kafka, чтобы события одного заказа шли в одну партицию
	OccurredAt time.Time       `json:"occurred_at"` // Время, когда событие реально произошло в системе (в UTC)
	Payload    json.RawMessage `json:"payload"`     // Сырые JSON-байты с данными конкретного события (парсим после проверки EventType)
}
