package inventory

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"

	"github.com/jackc/pgx/v5"
)

var (
	// Передали пустой список позиций, пустой product_id или количество <= 0 (резервировать/снимать можно только > 0 штук).
	ErrInvalidQuantity = errors.New("quantity must be greater than zero")

	// Товар с таким id вообще не найден в таблице products.
	ErrProductNotFound = errors.New("product not found")

	// Свободного остатка (total_qty - reserved_qty) не хватает, чтобы зарезервировать нужное количество.
	ErrInsufficientStock = errors.New("insufficient available stock")

	// В резерве (reserved_qty) меньше штук, чем пытаются снять/вернуть.
	ErrInsufficientReserve = errors.New("insufficient reserved stock")
)

// ReserveInput описывает одну позицию товара для резервирования или снятия резерва.
type ReserveInput struct {
	ProductId string
	Quantity  int32
}

type ReservedItem struct {
	ProductID  string
	Quantity   int32
	PriceCents int64
}

// Repository отвечает за безопасные операции с остатками в таблице products внутри транзакции.
type Repository struct{}

func NewRepository() *Repository {
	return &Repository{}
}

// ReserveItems атомарно проверяет доступный остаток (total_qty - reserved_qty) и увеличивает reserved_qty.
// Работает внутри переданной транзакции tx, чтобы все изменения применились или откатились вместе.
func (r *Repository) ReservedItems(ctx context.Context, tx pgx.Tx, items []ReserveInput) ([]ReservedItem, error) {
	if len(items) == 0 {
		return nil, fmt.Errorf("items list is empty: %w", ErrInvalidQuantity)
	}

	// Копируем и сортируем позиции по ProductID, чтобы все транзакции брали блокировки в едином порядке
	// и не создавали deadlock при параллельных заказах с пересекающимися товарами.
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

		// Блокируем строку товара на время транзакции (FOR UPDATE), чтобы никто другой
		// не изменил total_qty и reserved_qty, пока мы проверяем остаток и делаем UPDATE.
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

		// Свободный остаток — это всего на складе минус уже зарезервированное под другие заказы.
		availableQty := totalQty - reservedQty
		if availableQty < item.Quantity {
			return nil, fmt.Errorf("product %s (available=%d, requested=%d): %w",
				item.ProductId, availableQty, item.Quantity, ErrInsufficientStock)
		}

		// Увеличиваем reserved_qty и обновляем updated_at.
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

// ReleaseItems снимает резерв с товаров (уменьшает reserved_qty, возвращая их в свободный остаток).
func (r *Repository) ReleaseItems(ctx context.Context, tx pgx.Tx, items []ReserveInput) error {
	if len(items) == 0 {
		return fmt.Errorf("items list is empty: %w", ErrInvalidQuantity)
	}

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

// GetProductIDBySKU находит внутренний UUID товара (id) по его уникальному артикулу (sku).
// Работает внутри переданной транзакции tx, чтобы чтение согласовывалось с остальными шагами обработки.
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
