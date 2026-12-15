package inventory

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"

	"github.com/jackc/pgx/v5"
)

// Domain errors returned by stock repository operations.
// Доменные ошибки, возвращаемые операциями репозитория остатков.
var (
	ErrInvalidQuantity     = errors.New("quantity must be greater than zero")
	ErrProductNotFound     = errors.New("product not found")
	ErrInsufficientStock   = errors.New("insufficient available stock")
	ErrInsufficientReserve = errors.New("insufficient reserved stock")
)

// ReserveInput describes a single product quantity change for reservation or release.
// ReserveInput описывает изменение количества товара при резервировании или снятии резерва.
type ReserveInput struct {
	ProductId string
	Quantity  int32
}

// ReservedItem represents a reserved product line along with its unit price in cents.
// ReservedItem описывает зарезервированную позицию товара вместе с ценой в центах.
type ReservedItem struct {
	ProductID  string
	Quantity   int32
	PriceCents int64
}

// Repository performs transactional stock checks, reservations, and releases on PostgreSQL products.
// Repository выполняет транзакционные проверки, резервирование и снятие резерва по таблице products.
type Repository struct{}

// NewRepository creates a new inventory Repository instance.
// NewRepository создает новый экземпляр репозитория склада Repository.
func NewRepository() *Repository {
	return &Repository{}
}

// ReservedItems validates available stock (total_qty - reserved_qty) and increments reserved_qty within tx.
// ReservedItems проверяет свободный остаток (total_qty - reserved_qty) и увеличивает reserved_qty в транзакции tx.
func (r *Repository) ReservedItems(ctx context.Context, tx pgx.Tx, items []ReserveInput) ([]ReservedItem, error) {
	if len(items) == 0 {
		return nil, fmt.Errorf("items list is empty: %w", ErrInvalidQuantity)
	}

	// Sort a copy by ProductId so concurrent transactions acquire row locks in a consistent order and avoid deadlocks.
	// Сортируем копию по ProductId, чтобы параллельные транзакции брали блокировки в едином порядке без deadlock.
	sorted := make([]ReserveInput, len(items))
	copy(sorted, items)
	sort.Slice(sorted, func(i, j int) bool {
		return sorted[i].ProductId < sorted[j].ProductId
	})

	result := make([]ReservedItem, 0, len(items))

	for _, item := range sorted {
		if item.ProductId == "" || item.Quantity <= 0 {
			return nil, fmt.Errorf("invalid item (product_id=%q, qty=%d): %w", item.ProductId, item.Quantity, ErrInvalidQuantity)
		}

		// Lock the product row for the duration of the transaction so stock levels cannot drift before update.
		// Блокируем строку товара через FOR UPDATE на время транзакции, чтобы остатки не изменились до обновления.
		var (
			priceCents  int64
			totalQty    int32
			reservedQty int32
		)

		err := tx.QueryRow(ctx, `
		SELECT price_cents, total_qty, reserved_qty
		FROM products
		WHERE id = $1
		FOR UPDATE
		`, item.ProductId).Scan(&priceCents, &totalQty, &reservedQty)
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return nil, fmt.Errorf("product %s: %w", item.ProductId, ErrProductNotFound)
			}
			return nil, fmt.Errorf("select product %s for update: %w", item.ProductId, err)
		}

		availableQty := totalQty - reservedQty
		if availableQty < item.Quantity {
			return nil, fmt.Errorf("product %s (available=%d, requested=%d): %w",
				item.ProductId, availableQty, item.Quantity, ErrInsufficientStock)
		}

		_, err = tx.Exec(ctx, `
			UPDATE products
			SET reserved_qty =  reserved_qty + $1, 
				updated_at = now()
			WHERE id = $2
		`, item.Quantity, item.ProductId)
		if err != nil {
			return nil, fmt.Errorf("update reserved_qty for product %s: %w", item.ProductId, err)
		}

		result = append(result, ReservedItem{
			ProductID:  item.ProductId,
			Quantity:   item.Quantity,
			PriceCents: priceCents,
		})
	}
	return result, nil
}

// ReleaseItems decrements reserved_qty for each requested product within tx after verifying reserved stock.
// ReleaseItems уменьшает reserved_qty по каждой позиции в транзакции tx после проверки зарезервированного остатка.
func (r *Repository) ReleaseItems(ctx context.Context, tx pgx.Tx, items []ReserveInput) error {
	if len(items) == 0 {
		return fmt.Errorf("items list is empty: %w", ErrInvalidQuantity)
	}

	// Sort items by ProductId to match reservation lock ordering and prevent deadlocks.
	// Сортируем позиции по ProductId для согласованного порядка блокировок и защиты от deadlock.
	sorted := make([]ReserveInput, len(items))
	copy(sorted, items)
	sort.Slice(sorted, func(i, j int) bool {
		return sorted[i].ProductId < sorted[j].ProductId
	})

	for _, item := range sorted {
		if item.ProductId == "" || item.Quantity <= 0 {
			return fmt.Errorf("invalid item (product_id=%q, qty=%d): %w", item.ProductId, item.Quantity, ErrInvalidQuantity)
		}

		var reservedQty int32
		err := tx.QueryRow(ctx, `
			SELECT reserved_qty
			FROM products
			WHERE id = $1
			FOR UPDATE
		`, item.ProductId).Scan(&reservedQty)
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return fmt.Errorf("product %s: %w", item.ProductId, ErrProductNotFound)
			}
			return fmt.Errorf("select product %s for release: %w", item.ProductId, err)
		}

		if reservedQty < item.Quantity {
			return fmt.Errorf("product %s (reserved=%d, release=%d): %w",
				item.ProductId, reservedQty, item.Quantity, ErrInsufficientReserve)
		}

		_, err = tx.Exec(ctx, `
			UPDATE products
			SET reserved_qty = reserved_qty - $1,
				updated_at = now()
			WHERE id = $2
		`, item.Quantity, item.ProductId)
		if err != nil {
			return fmt.Errorf("release reserved_qty for product %s: %w", item.ProductId, err)
		}
	}
	return nil
}

// GetProductIDBySKU resolves a product UUID string by its unique SKU within transaction tx.
// GetProductIDBySKU находит UUID товара по его уникальному SKU в рамках транзакции tx.
func (r *Repository) GetProductIDBySKU(ctx context.Context, tx pgx.Tx, sku string) (string, error) {
	cleanSKU := strings.TrimSpace(sku)
	if cleanSKU == "" {
		return "", fmt.Errorf("sku is empty: %w", ErrInvalidQuantity)
	}

	var productID string

	err := tx.QueryRow(ctx, `
		SELECT id::text
		FROM products
		WHERE sku=$1
	`, cleanSKU).Scan(&productID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return "", fmt.Errorf("product with sku %q: %w", cleanSKU, ErrProductNotFound)
		}
		return "", fmt.Errorf("select product by sku %q: %w", cleanSKU, err)
	}
	return productID, nil
}
