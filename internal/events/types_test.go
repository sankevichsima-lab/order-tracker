package events

import (
	"bytes"
	"encoding/json"
	"testing"
	"time"
)

// TestTopicConstants проверяет строковые значения констант топиков событий.
func TestTopicConstants(t *testing.T) {
	tests := []struct {
		name string
		got  string
		want string
	}{
		{name: "order created", got: TopicOrderCreated, want: "order.created"},
		{name: "items reserved", got: TopicItemsReserved, want: "items.reserved"},
		{name: "shipment dispatched", got: TopicShipmentDispatched, want: "shipment.dispatched"},
		{name: "order cancelled", got: TopicOrderCancelled, want: "order.cancelled"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if tc.got != tc.want {
				t.Fatalf("got %q, want %q", tc.got, tc.want)
			}
		})
	}
}

// TestEnvelope_JSONMarshalUnmarshal проверяет JSON-сериализацию и десериализацию Envelope,
// включая теги полей и raw payload.
func TestEnvelope_JSONMarshalUnmarshal(t *testing.T) {
	occurredAt := time.Date(2026, time.December, 15, 10, 30, 0, 0, time.UTC)
	payload := json.RawMessage(`{"order_id":"ord-123","amount_cents":4500}`)

	env := Envelope{
		EventID:    "evt-001",
		EventType:  TopicOrderCreated,
		OrderID:    "ord-123",
		OccurredAt: occurredAt,
		Payload:    payload,
	}

	raw, err := json.Marshal(env)
	if err != nil {
		t.Fatalf("json.Marshal failed: %v", err)
	}

	var decoded Envelope
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("json.Unmarshal failed: %v", err)
	}

	if decoded.EventID != env.EventID {
		t.Errorf("EventID = %q, want %q", decoded.EventID, env.EventID)
	}
	if decoded.EventType != env.EventType {
		t.Errorf("EventType = %q, want %q", decoded.EventType, env.EventType)
	}
	if decoded.OrderID != env.OrderID {
		t.Errorf("OrderID = %q, want %q", decoded.OrderID, env.OrderID)
	}
	if !decoded.OccurredAt.Equal(occurredAt) {
		t.Errorf("OccurredAt = %v, want %v", decoded.OccurredAt, occurredAt)
	}
	if !bytes.Equal(bytes.TrimSpace(decoded.Payload), payload) {
		t.Errorf("Payload = %s, want %s", string(decoded.Payload), string(payload))
	}
}
