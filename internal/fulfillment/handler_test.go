package fulfillment

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/sankevichsima-lab/order-tracker/internal/events"
	"github.com/sankevichsima-lab/order-tracker/internal/inventory"
)

// TestOrderEventHandler_HandleContextAndUnknownEvent проверяет обработку отменённого
// контекста и пропуск событий с неизвестным типом.
func TestOrderEventHandler_HandleContextAndUnknownEvent(t *testing.T) {
	h := NewOrderEventHandler(nil, nil, nil, nil)

	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()

	err := h.Handle(canceledCtx, events.Envelope{
		EventID:   "evt-1",
		EventType: events.TopicOrderCreated,
		OrderID:   "ord-1",
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}

	err = h.Handle(context.Background(), events.Envelope{
		EventID:    "evt-2",
		EventType:  "order.unknown",
		OrderID:    "ord-2",
		OccurredAt: time.Now().UTC(),
	})
	if err != nil {
		t.Fatalf("expected nil error for unknown event type, got %v", err)
	}
}

// TestOrderEventHandler_NilFulfillmentRepo проверяет возврат ошибки при отсутствии
// fulfillmentRepo для событий, требующих смены статуса заказа.
func TestOrderEventHandler_NilFulfillmentRepo(t *testing.T) {
	h := NewOrderEventHandler(nil, nil, nil, nil)

	eventTypes := []string{
		events.TopicItemsReserved,
		events.TopicShipmentDispatched,
		events.TopicOrderCancelled,
	}

	for _, eventType := range eventTypes {
		t.Run(eventType, func(t *testing.T) {
			err := h.Handle(context.Background(), events.Envelope{
				EventID:    "evt-nil-repo",
				EventType:  eventType,
				OrderID:    "ord-1",
				OccurredAt: time.Now().UTC(),
			})
			if err == nil {
				t.Fatalf("expected error when fulfillmentRepo is nil for %s, got nil", eventType)
			}
			if !strings.Contains(err.Error(), "fulfillment repository is nil") {
				t.Fatalf("unexpected error message: %v", err)
			}
		})
	}
}

// TestOrderEventHandler_HandleOrderCreatedValidation проверяет валидацию payload
// в handleOrderCreated до обращения к БД (некорректный JSON, пустые позиции,
// невалидный SKU/quantity и переполнение int32).
func TestOrderEventHandler_HandleOrderCreatedValidation(t *testing.T) {
	h := NewOrderEventHandler(nil, nil, nil, nil)

	tests := []struct {
		name        string
		payload     []byte
		wantErrPart string
	}{
		{
			name:        "invalid json payload",
			payload:     []byte(`{invalid-json`),
			wantErrPart: "unmarshal order.created payload",
		},
		{
			name:        "empty items list",
			payload:     []byte(`{"deal_id":"deal-1","items":[]}`),
			wantErrPart: "has no items",
		},
		{
			name:        "empty sku",
			payload:     []byte(`{"items":[{"sku":"   ","quantity":1}]}`),
			wantErrPart: "invalid item at index 0",
		},
		{
			name:        "zero quantity",
			payload:     []byte(`{"items":[{"sku":"SKU-1","quantity":0}]}`),
			wantErrPart: "invalid item at index 0",
		},
		{
			name:        "negative quantity",
			payload:     []byte(`{"items":[{"sku":"SKU-1","quantity":-2}]}`),
			wantErrPart: "invalid item at index 0",
		},
		{
			name: "quantity int32 overflow",
			payload: func() []byte {
				raw, _ := json.Marshal(OrderCreatedPayload{
					Items: []OrderItem{
						{SKU: "SKU-1", Quantity: math.MaxInt32 + 1},
					},
				})
				return raw
			}(),
			wantErrPart: "quantity overflow at index 0",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := h.Handle(context.Background(), events.Envelope{
				EventID:    "evt-val",
				EventType:  events.TopicOrderCreated,
				OrderID:    "ord-val",
				OccurredAt: time.Now().UTC(),
				Payload:    tc.payload,
			})
			if err == nil {
				t.Fatalf("expected error containing %q, got nil", tc.wantErrPart)
			}
			if !strings.Contains(err.Error(), tc.wantErrPart) {
				t.Fatalf("expected error containing %q, got %v", tc.wantErrPart, err)
			}
		})
	}
}

// TestOrderEventHandler_PublishItemsReservedNilProducer проверяет безопасный выход
// при отсутствии producer.
func TestOrderEventHandler_PublishItemsReservedNilProducer(t *testing.T) {
	h := NewOrderEventHandler(nil, nil, nil, nil)

	h.publishItemsReserved(
		context.Background(),
		events.Envelope{
			EventID:    "evt-pub",
			EventType:  events.TopicOrderCreated,
			OrderID:    "ord-pub",
			OccurredAt: time.Now().UTC(),
		},
		"deal-1",
		[]inventory.ReservedItem{{ProductID: "prod-1", Quantity: 1}},
	)
}

// TestOrderEventHandler_PublishItemsReservedWithProducer проверяет, что при заданном
// producer функция формирует конверт и корректно обрабатывает ошибку публикации без паники.
func TestOrderEventHandler_PublishItemsReservedWithProducer(t *testing.T) {
	prod := events.NewProducer([]string{"127.0.0.1:1"})
	defer func() {
		_ = prod.Close()
	}()

	h := NewOrderEventHandler(nil, nil, prod, nil)

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()

	h.publishItemsReserved(
		ctx,
		events.Envelope{
			EventID:    "evt-pub-ok",
			EventType:  events.TopicOrderCreated,
			OrderID:    "ord-pub-ok",
			OccurredAt: time.Date(2026, time.December, 15, 10, 0, 0, 0, time.UTC),
		},
		"deal-42",
		[]inventory.ReservedItem{
			{ProductID: "prod-1", Quantity: 2, PriceCents: 1999},
		},
	)
}
