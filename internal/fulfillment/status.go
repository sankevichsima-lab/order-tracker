package fulfillment

import "strings"

const (
	StatusPending    = "PENDING"    // Заказ создан, ожидает резервирования/дальнейших шагов
	StatusReserved   = "RESERVED"   // Товары зарезервированы под заказ
	StatusDispatched = "DISPATCHED" // Заказ передан в доставку / отправлен
	StatusDelivered  = "DELIVERED"  // Заказ успешно доставлен клиенту
	StatusCancelled  = "CANCELLED"  // Заказ отменён
	StatusFailed     = "FAILED"     // Обработка заказа завершилась ошибкой
)

// allowedTransitions описывает карту допустимых переходов:
// внешний ключ — текущий статус (from),
// внутренний map — допустимые следующие статусы (to).
var allowedTransitions = map[string]map[string]bool{
	StatusPending: {
		StatusReserved:  true,
		StatusCancelled: true,
		StatusFailed:    true,
	},
	StatusReserved: {
		StatusDispatched: true,
		StatusCancelled:  true,
		StatusFailed:     true,
	},
	StatusDispatched: {
		StatusDelivered: true,
		StatusFailed:    true,
	},
	StatusDelivered: {
		// Терминальный статус: доставленный заказ дальше не переводим.
	},
	StatusCancelled: {
		// Терминальный статус: отменённый заказ не переоткрываем.
	},
	StatusFailed: {
		// При необходимости повторной обработки можно разрешить StatusPending или StatusReserved,
		// но по умолчанию держим явно заданные правила.
	},
}

// CanTransition проверяет, разрешён ли переход заказа из статуса from в статус to.
// Нормализуем пробелы и регистр, чтобы входные строки работали предсказуемо.
func CanTransition(from, to string) bool {
	fromNorm := strings.ToUpper(strings.TrimSpace(from))
	toNorm := strings.ToUpper(strings.TrimSpace(to))

	nextSet, ok := allowedTransitions[fromNorm]
	if !ok {
		return false
	}
	return nextSet[toNorm]
}
