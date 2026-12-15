package fulfillment

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/google/uuid"
)

// TestNewRepositoryAndTransitionOrderValidation проверяет создание Repository
// и валидацию входных параметров TransitionOrder до открытия транзакции.
func TestNewRepositoryAndTransitionOrderValidation(t *testing.T) {
	repo := NewRepository(nil)
	if repo == nil {
		t.Fatal("expected non-nil Repository")
	}
	if repo.pool != nil {
		t.Fatal("expected nil pool")
	}

	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()

	changed, err := repo.TransitionOrder(canceledCtx, OrderEventEntry{
		OrderID: uuid.NewString(),
		Status:  StatusReserved,
	})
	if changed {
		t.Fatal("expected changed=false on canceled context")
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}

	tests := []struct {
		name        string
		entry       OrderEventEntry
		wantErrPart string
	}{
		{
			name: "invalid uuid order id",
			entry: OrderEventEntry{
				OrderID: "not-a-uuid",
				Status:  StatusReserved,
			},
			wantErrPart: "parse order_id",
		},
		{
			name: "empty order id",
			entry: OrderEventEntry{
				OrderID: "   ",
				Status:  StatusReserved,
			},
			wantErrPart: "parse order_id",
		},
		{
			name: "empty target status",
			entry: OrderEventEntry{
				OrderID: uuid.NewString(),
				Status:  "   ",
			},
			wantErrPart: "target status is empty",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			gotChanged, err := repo.TransitionOrder(context.Background(), tc.entry)
			if gotChanged {
				t.Fatalf("expected changed=false, got true")
			}
			if err == nil {
				t.Fatalf("expected error containing %q, got nil", tc.wantErrPart)
			}
			if !strings.Contains(err.Error(), tc.wantErrPart) {
				t.Fatalf("expected error containing %q, got %v", tc.wantErrPart, err)
			}
		})
	}
}
