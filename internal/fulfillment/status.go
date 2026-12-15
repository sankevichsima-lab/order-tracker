package fulfillment

import "strings"

// Order fulfillment lifecycle statuses persisted in PostgreSQL.
// Статусы жизненного цикла исполнения заказа, хранящиеся в PostgreSQL.
const (
	StatusPending    = "PENDING"
	StatusReserved   = "RESERVED"
	StatusDispatched = "DISPATCHED"
	StatusDelivered  = "DELIVERED"
	StatusCancelled  = "CANCELLED"
	StatusFailed     = "FAILED"
)

// allowedTransitions defines valid forward state changes (from -> allowed to).
// Terminal states (DELIVERED, CANCELLED, FAILED) have no outgoing transitions by default.
// allowedTransitions задает разрешенные переходы между статусами (из from в to).
// Терминальные статусы (DELIVERED, CANCELLED, FAILED) по умолчанию не имеют исходящих переходов.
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
	StatusDelivered: {},
	StatusCancelled: {},
	StatusFailed:    {},
}

// CanTransition reports whether a transition from status "from" to "to" is allowed,
// normalizing whitespace and casing on both inputs.
// CanTransition проверяет, разрешен ли переход из статуса from в статус to,
// нормализуя пробелы и регистр обоих значений.
func CanTransition(from, to string) bool {
	fromNorm := strings.ToUpper(strings.TrimSpace(from))
	toNorm := strings.ToUpper(strings.TrimSpace(to))

	nextSet, ok := allowedTransitions[fromNorm]
	if !ok {
		return false
	}
	return nextSet[toNorm]
}
