package inventory

import (
	"context"
	"testing"

	inventoryv1 "github.com/sankevichsima-lab/order-tracker/api/proto/inventory/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// TestNewServer проверяет создание gRPC Server и сохранение зависимостей.
func TestNewServer(t *testing.T) {
	repo := NewRepository()
	srv := NewServer(nil, repo)

	if srv == nil {
		t.Fatal("expected non-nil Server")
	}
	if srv.pool != nil {
		t.Fatal("expected nil pool")
	}
	if srv.repo != repo {
		t.Fatal("expected repo to match passed instance")
	}
}

// TestServer_EmptyAndNilRequests проверяет, что CheckAndReserve и ReleaseReservation
// возвращают codes.InvalidArgument при nil-запросе или пустом списке items.
func TestServer_EmptyAndNilRequests(t *testing.T) {
	srv := NewServer(nil, NewRepository())
	ctx := context.Background()

	t.Run("CheckAndReserve nil and empty items", func(t *testing.T) {
		_, err := srv.CheckAndReserve(ctx, nil)
		if status.Code(err) != codes.InvalidArgument {
			t.Fatalf("nil req: got code %v, want %v (err=%v)", status.Code(err), codes.InvalidArgument, err)
		}

		_, err = srv.CheckAndReserve(ctx, &inventoryv1.CheckAndReserveRequest{})
		if status.Code(err) != codes.InvalidArgument {
			t.Fatalf("empty items: got code %v, want %v (err=%v)", status.Code(err), codes.InvalidArgument, err)
		}
	})

	t.Run("ReleaseReservation nil and empty items", func(t *testing.T) {
		_, err := srv.ReleaseReservation(ctx, nil)
		if status.Code(err) != codes.InvalidArgument {
			t.Fatalf("nil req: got code %v, want %v (err=%v)", status.Code(err), codes.InvalidArgument, err)
		}

		_, err = srv.ReleaseReservation(ctx, &inventoryv1.ReleaseReservationRequest{})
		if status.Code(err) != codes.InvalidArgument {
			t.Fatalf("empty items: got code %v, want %v (err=%v)", status.Code(err), codes.InvalidArgument, err)
		}
	})
}
