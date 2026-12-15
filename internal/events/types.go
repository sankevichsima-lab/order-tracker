// Package events defines Kafka topic names and event envelope structures for order lifecycle messaging.
// Пакет events определяет имена топиков Kafka и структуру конверта событий жизненного цикла заказа.
package events

import (
	"encoding/json"
	"time"
)

// Kafka topics used across order and fulfillment services.
// Имена топиков Kafka, используемые сервисами заказов и исполнения.
const (
	TopicOrderCreated       = "order.created"
	TopicItemsReserved      = "items.reserved"
	TopicShipmentDispatched = "shipment.dispatched"
	TopicOrderCancelled     = "order.cancelled"
)

// Envelope wraps event metadata and a deferred JSON payload for Kafka messages.
// Envelope объединяет метаданные события и отложенный JSON-payload для сообщений Kafka.
type Envelope struct {
	// EventID uniquely identifies an event instance for tracing and deduplication. / Уникальный ID события для трассировки и дедупликации.
	EventID string `json:"event_id"`
	// EventType identifies the domain event kind (e.g., order.created). / Тип доменного события (например, order.created).
	EventType string `json:"event_type"`
	// OrderID is used as the Kafka partition key so events for the same order stay ordered. / ID заказа — ключ партиционирования в Kafka для сохранения порядка событий по заказу.
	OrderID string `json:"order_id"`
	// OccurredAt holds the UTC timestamp when the event happened. / Время возникновения события в UTC.
	OccurredAt time.Time `json:"occurred_at"`
	// Payload holds raw JSON decoded after inspecting EventType. / Сырой JSON с данными события, декодируемый после проверки EventType.
	Payload json.RawMessage `json:"payload"`
}
