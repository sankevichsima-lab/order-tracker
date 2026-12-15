package order

import (
	"context"
	"strings"
	"testing"
)

// TestOrderService_CreateAndCancelOrder проверяет валидацию orderID,
// nil-проверки сервиса/событий и прохождение ветки ошибки публикации событий.
func TestOrderService_CreateAndCancelOrder_NilAndValidation(t *testing.T) {
	ctx := context.Background()
	payload := map[string]any{"item": "book", "qty": 1}

	t.Run("CreateOrder validation and nil guards", func(t *testing.T) {
		var nilSvc *OrderService
		if err := nilSvc.CreateOrder(ctx, "ord-1", payload); err == nil || !strings.Contains(err.Error(), "not initialized") {
			t.Fatalf("nil service: expected not initialized error, got %v", err)
		}

		uninitSvc := NewOrderService(nil)
		if err := uninitSvc.CreateOrder(ctx, "ord-1", payload); err == nil || !strings.Contains(err.Error(), "not initialized") {
			t.Fatalf("nil events: expected not initialized error, got %v", err)
		}

		svc := NewOrderService(NewOrderEventService(nil))
		if err := svc.CreateOrder(ctx, "", payload); err == nil || !strings.Contains(err.Error(), "order id must not be empty") {
			t.Fatalf("empty orderID: expected empty order id error, got %v", err)
		}

		if err := svc.CreateOrder(ctx, "ord-1", payload); err == nil || !strings.Contains(err.Error(), "not initialized") {
			t.Fatalf("publish error path: expected error from PublishOrderCreated, got %v", err)
		}
	})

	t.Run("CancelOrder validation and nil guards", func(t *testing.T) {
		var nilSvc *OrderService
		if err := nilSvc.CancelOrder(ctx, "ord-2", payload); err == nil || !strings.Contains(err.Error(), "not initialized") {
			t.Fatalf("nil service: expected not initialized error, got %v", err)
		}

		uninitSvc := NewOrderService(nil)
		if err := uninitSvc.CancelOrder(ctx, "ord-2", payload); err == nil || !strings.Contains(err.Error(), "not initialized") {
			t.Fatalf("nil events: expected not initialized error, got %v", err)
		}

		svc := NewOrderService(NewOrderEventService(nil))
		if err := svc.CancelOrder(ctx, "", payload); err == nil || !strings.Contains(err.Error(), "order id must not be empty") {
			t.Fatalf("empty orderID: expected empty order id error, got %v", err)
		}

		if err := svc.CancelOrder(ctx, "ord-2", payload); err == nil || !strings.Contains(err.Error(), "not initialized") {
			t.Fatalf("publish error path: expected error from PublishOrderCancelled, got %v", err)
		}
	})
}
