package inventory

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

type fakeRow struct {
	scanFn func(dest ...any) error
}

func (r fakeRow) Scan(dest ...any) error {
	return r.scanFn(dest...)
}

type fakeTx struct {
	pgx.Tx
	queryRowFn func(ctx context.Context, sql string, args ...any) pgx.Row
	execFn     func(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
}

func (f *fakeTx) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	return f.queryRowFn(ctx, sql, args...)
}

func (f *fakeTx) Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	return f.execFn(ctx, sql, args...)
}

type productState struct {
	id          string
	sku         string
	priceCents  int64
	totalQty    int32
	reservedQty int32
}

// TestRepository_ReservedItems проверяет сортировку позиций, успешное резервирование
// и все ветки ошибок (пустой список, невалидные данные, товар не найден, нехватка остатка, ошибки БД).
func TestRepository_ReservedItems(t *testing.T) {
	repo := NewRepository()
	ctx := context.Background()

	t.Run("success sorts items and reserves stock", func(t *testing.T) {
		products := map[string]*productState{
			"prod-b": {id: "prod-b", priceCents: 2000, totalQty: 10, reservedQty: 3},
			"prod-a": {id: "prod-a", priceCents: 1500, totalQty: 5, reservedQty: 1},
		}
		var queryOrder []string

		tx := &fakeTx{
			queryRowFn: func(ctx context.Context, sql string, args ...any) pgx.Row {
				id := args[0].(string)
				queryOrder = append(queryOrder, id)
				p, ok := products[id]
				if !ok {
					return fakeRow{scanFn: func(dest ...any) error { return pgx.ErrNoRows }}
				}
				return fakeRow{scanFn: func(dest ...any) error {
					*(dest[0].(*int64)) = p.priceCents
					*(dest[1].(*int32)) = p.totalQty
					*(dest[2].(*int32)) = p.reservedQty
					return nil
				}}
			},
			execFn: func(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
				qty := args[0].(int32)
				id := args[1].(string)
				products[id].reservedQty += qty
				return pgconn.NewCommandTag("UPDATE 1"), nil
			},
		}

		// Передаём позиции в обратном порядке (prod-b, затем prod-a), чтобы проверить сортировку.
		res, err := repo.ReservedItems(ctx, tx, []ReserveInput{
			{ProductId: "prod-b", Quantity: 4},
			{ProductId: "prod-a", Quantity: 2},
		})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		if len(queryOrder) != 2 || queryOrder[0] != "prod-a" || queryOrder[1] != "prod-b" {
			t.Fatalf("expected sorted lock order [prod-a prod-b], got %v", queryOrder)
		}
		if len(res) != 2 {
			t.Fatalf("expected 2 reserved items, got %d", len(res))
		}
		if res[0].ProductID != "prod-a" || res[0].Quantity != 2 || res[0].PriceCents != 1500 {
			t.Errorf("unexpected first reserved item: %+v", res[0])
		}
		if products["prod-a"].reservedQty != 3 || products["prod-b"].reservedQty != 7 {
			t.Errorf("unexpected updated reserved quantities: a=%d b=%d",
				products["prod-a"].reservedQty, products["prod-b"].reservedQty)
		}
	})

	t.Run("validation errors", func(t *testing.T) {
		if _, err := repo.ReservedItems(ctx, nil, nil); !errors.Is(err, ErrInvalidQuantity) {
			t.Fatalf("empty slice: expected ErrInvalidQuantity, got %v", err)
		}
		if _, err := repo.ReservedItems(ctx, nil, []ReserveInput{{ProductId: "", Quantity: 1}}); !errors.Is(err, ErrInvalidQuantity) {
			t.Fatalf("empty product_id: expected ErrInvalidQuantity, got %v", err)
		}
		if _, err := repo.ReservedItems(ctx, nil, []ReserveInput{{ProductId: "p-1", Quantity: 0}}); !errors.Is(err, ErrInvalidQuantity) {
			t.Fatalf("zero quantity: expected ErrInvalidQuantity, got %v", err)
		}
	})

	t.Run("product not found and select error", func(t *testing.T) {
		txNotFound := &fakeTx{
			queryRowFn: func(ctx context.Context, sql string, args ...any) pgx.Row {
				return fakeRow{scanFn: func(dest ...any) error { return pgx.ErrNoRows }}
			},
		}
		if _, err := repo.ReservedItems(ctx, txNotFound, []ReserveInput{{ProductId: "missing", Quantity: 1}}); !errors.Is(err, ErrProductNotFound) {
			t.Fatalf("expected ErrProductNotFound, got %v", err)
		}

		errDB := errors.New("db select timeout")
		txSelectErr := &fakeTx{
			queryRowFn: func(ctx context.Context, sql string, args ...any) pgx.Row {
				return fakeRow{scanFn: func(dest ...any) error { return errDB }}
			},
		}
		if _, err := repo.ReservedItems(ctx, txSelectErr, []ReserveInput{{ProductId: "p-1", Quantity: 1}}); !errors.Is(err, errDB) {
			t.Fatalf("expected db error, got %v", err)
		}
	})

	t.Run("insufficient stock and update error", func(t *testing.T) {
		txLowStock := &fakeTx{
			queryRowFn: func(ctx context.Context, sql string, args ...any) pgx.Row {
				return fakeRow{scanFn: func(dest ...any) error {
					*(dest[0].(*int64)) = 100
					*(dest[1].(*int32)) = 5
					*(dest[2].(*int32)) = 4 // свободно только 1
					return nil
				}}
			},
		}
		if _, err := repo.ReservedItems(ctx, txLowStock, []ReserveInput{{ProductId: "p-1", Quantity: 2}}); !errors.Is(err, ErrInsufficientStock) {
			t.Fatalf("expected ErrInsufficientStock, got %v", err)
		}

		errExec := errors.New("db update failed")
		txExecErr := &fakeTx{
			queryRowFn: func(ctx context.Context, sql string, args ...any) pgx.Row {
				return fakeRow{scanFn: func(dest ...any) error {
					*(dest[0].(*int64)) = 100
					*(dest[1].(*int32)) = 10
					*(dest[2].(*int32)) = 0
					return nil
				}}
			},
			execFn: func(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
				return pgconn.CommandTag{}, errExec
			},
		}
		if _, err := repo.ReservedItems(ctx, txExecErr, []ReserveInput{{ProductId: "p-1", Quantity: 2}}); !errors.Is(err, errExec) {
			t.Fatalf("expected exec error, got %v", err)
		}
	})
}

// TestRepository_ReleaseItems проверяет снятие резерва, сортировку и все ветки ошибок.
func TestRepository_ReleaseItems(t *testing.T) {
	repo := NewRepository()
	ctx := context.Background()

	t.Run("success sorts items and releases reserve", func(t *testing.T) {
		reserved := map[string]int32{
			"prod-2": 5,
			"prod-1": 8,
		}
		var order []string

		tx := &fakeTx{
			queryRowFn: func(ctx context.Context, sql string, args ...any) pgx.Row {
				id := args[0].(string)
				order = append(order, id)
				return fakeRow{scanFn: func(dest ...any) error {
					*(dest[0].(*int32)) = reserved[id]
					return nil
				}}
			},
			execFn: func(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
				qty := args[0].(int32)
				id := args[1].(string)
				reserved[id] -= qty
				return pgconn.NewCommandTag("UPDATE 1"), nil
			},
		}

		err := repo.ReleaseItems(ctx, tx, []ReserveInput{
			{ProductId: "prod-2", Quantity: 3},
			{ProductId: "prod-1", Quantity: 5},
		})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if len(order) != 2 || order[0] != "prod-1" || order[1] != "prod-2" {
			t.Fatalf("expected sorted order [prod-1 prod-2], got %v", order)
		}
		if reserved["prod-1"] != 3 || reserved["prod-2"] != 2 {
			t.Fatalf("unexpected remaining reserve: %+v", reserved)
		}
	})

	t.Run("validation and error paths", func(t *testing.T) {
		if err := repo.ReleaseItems(ctx, nil, nil); !errors.Is(err, ErrInvalidQuantity) {
			t.Fatalf("empty slice: expected ErrInvalidQuantity, got %v", err)
		}
		if err := repo.ReleaseItems(ctx, nil, []ReserveInput{{ProductId: "p-1", Quantity: -1}}); !errors.Is(err, ErrInvalidQuantity) {
			t.Fatalf("negative qty: expected ErrInvalidQuantity, got %v", err)
		}

		txNotFound := &fakeTx{
			queryRowFn: func(ctx context.Context, sql string, args ...any) pgx.Row {
				return fakeRow{scanFn: func(dest ...any) error { return pgx.ErrNoRows }}
			},
		}
		if err := repo.ReleaseItems(ctx, txNotFound, []ReserveInput{{ProductId: "missing", Quantity: 1}}); !errors.Is(err, ErrProductNotFound) {
			t.Fatalf("expected ErrProductNotFound, got %v", err)
		}

		errSelect := errors.New("select release error")
		txSelectErr := &fakeTx{
			queryRowFn: func(ctx context.Context, sql string, args ...any) pgx.Row {
				return fakeRow{scanFn: func(dest ...any) error { return errSelect }}
			},
		}
		if err := repo.ReleaseItems(ctx, txSelectErr, []ReserveInput{{ProductId: "p-1", Quantity: 1}}); !errors.Is(err, errSelect) {
			t.Fatalf("expected select error, got %v", err)
		}

		txInsufficient := &fakeTx{
			queryRowFn: func(ctx context.Context, sql string, args ...any) pgx.Row {
				return fakeRow{scanFn: func(dest ...any) error {
					*(dest[0].(*int32)) = 2
					return nil
				}}
			},
		}
		if err := repo.ReleaseItems(ctx, txInsufficient, []ReserveInput{{ProductId: "p-1", Quantity: 5}}); !errors.Is(err, ErrInsufficientReserve) {
			t.Fatalf("expected ErrInsufficientReserve, got %v", err)
		}

		errUpdate := errors.New("update release error")
		txUpdateErr := &fakeTx{
			queryRowFn: func(ctx context.Context, sql string, args ...any) pgx.Row {
				return fakeRow{scanFn: func(dest ...any) error {
					*(dest[0].(*int32)) = 5
					return nil
				}}
			},
			execFn: func(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
				return pgconn.CommandTag{}, errUpdate
			},
		}
		if err := repo.ReleaseItems(ctx, txUpdateErr, []ReserveInput{{ProductId: "p-1", Quantity: 2}}); !errors.Is(err, errUpdate) {
			t.Fatalf("expected update error, got %v", err)
		}
	})
}

// TestRepository_GetProductIDBySKU проверяет поиск product_id по SKU, trim пробелов и ошибки.
func TestRepository_GetProductIDBySKU(t *testing.T) {
	repo := NewRepository()
	ctx := context.Background()

	t.Run("success trims sku", func(t *testing.T) {
		tx := &fakeTx{
			queryRowFn: func(ctx context.Context, sql string, args ...any) pgx.Row {
				if gotSKU := args[0].(string); gotSKU != "SKU-42" {
					return fakeRow{scanFn: func(dest ...any) error {
						return fmt.Errorf("unexpected sku %q", gotSKU)
					}}
				}
				return fakeRow{scanFn: func(dest ...any) error {
					*(dest[0].(*string)) = "uuid-42"
					return nil
				}}
			},
		}

		id, err := repo.GetProductIDBySKU(ctx, tx, "  SKU-42 \n")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if id != "uuid-42" {
			t.Fatalf("got id %q, want %q", id, "uuid-42")
		}
	})

	t.Run("empty sku", func(t *testing.T) {
		_, err := repo.GetProductIDBySKU(ctx, nil, "   ")
		if !errors.Is(err, ErrInvalidQuantity) {
			t.Fatalf("expected ErrInvalidQuantity, got %v", err)
		}
	})

	t.Run("not found and db error", func(t *testing.T) {
		txNotFound := &fakeTx{
			queryRowFn: func(ctx context.Context, sql string, args ...any) pgx.Row {
				return fakeRow{scanFn: func(dest ...any) error { return pgx.ErrNoRows }}
			},
		}
		if _, err := repo.GetProductIDBySKU(ctx, txNotFound, "MISSING"); !errors.Is(err, ErrProductNotFound) {
			t.Fatalf("expected ErrProductNotFound, got %v", err)
		}

		errDB := errors.New("query sku error")
		txErr := &fakeTx{
			queryRowFn: func(ctx context.Context, sql string, args ...any) pgx.Row {
				return fakeRow{scanFn: func(dest ...any) error { return errDB }}
			},
		}
		_, err := repo.GetProductIDBySKU(ctx, txErr, "SKU-1")
		if !errors.Is(err, errDB) || !strings.Contains(err.Error(), "SKU-1") {
			t.Fatalf("expected wrapped errDB, got %v", err)
		}
	})
}
