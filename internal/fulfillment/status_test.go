package fulfillment

import "testing"

// TestCanTransition проверяет все ветки функции CanTransition:
// разрешённые переходы, запрещённые переходы, терминальные статусы,
// неизвестные/пустые значения и нормализацию пробелов/регистра.
func TestCanTransition(t *testing.T) {
	tests := []struct {
		name string
		from string
		to   string
		want bool
	}{
		// Переходы из PENDING
		{
			name: "pending to reserved allowed",
			from: StatusPending,
			to:   StatusReserved,
			want: true,
		},
		{
			name: "pending to cancelled allowed",
			from: StatusPending,
			to:   StatusCancelled,
			want: true,
		},
		{
			name: "pending to failed allowed",
			from: StatusPending,
			to:   StatusFailed,
			want: true,
		},
		{
			name: "pending to dispatched forbidden",
			from: StatusPending,
			to:   StatusDispatched,
			want: false,
		},
		{
			name: "pending to delivered forbidden",
			from: StatusPending,
			to:   StatusDelivered,
			want: false,
		},
		{
			name: "pending to pending forbidden",
			from: StatusPending,
			to:   StatusPending,
			want: false,
		},

		// Переходы из RESERVED
		{
			name: "reserved to dispatched allowed",
			from: StatusReserved,
			to:   StatusDispatched,
			want: true,
		},
		{
			name: "reserved to cancelled allowed",
			from: StatusReserved,
			to:   StatusCancelled,
			want: true,
		},
		{
			name: "reserved to failed allowed",
			from: StatusReserved,
			to:   StatusFailed,
			want: true,
		},
		{
			name: "reserved to pending forbidden",
			from: StatusReserved,
			to:   StatusPending,
			want: false,
		},
		{
			name: "reserved to delivered forbidden",
			from: StatusReserved,
			to:   StatusDelivered,
			want: false,
		},

		// Переходы из DISPATCHED
		{
			name: "dispatched to delivered allowed",
			from: StatusDispatched,
			to:   StatusDelivered,
			want: true,
		},
		{
			name: "dispatched to failed allowed",
			from: StatusDispatched,
			to:   StatusFailed,
			want: true,
		},
		{
			name: "dispatched to reserved forbidden",
			from: StatusDispatched,
			to:   StatusReserved,
			want: false,
		},
		{
			name: "dispatched to cancelled forbidden",
			from: StatusDispatched,
			to:   StatusCancelled,
			want: false,
		},

		// Статусы без исходящих разрешённых переходов
		{
			name: "delivered to dispatched forbidden",
			from: StatusDelivered,
			to:   StatusDispatched,
			want: false,
		},
		{
			name: "cancelled to reserved forbidden",
			from: StatusCancelled,
			to:   StatusReserved,
			want: false,
		},
		{
			name: "failed to pending forbidden",
			from: StatusFailed,
			to:   StatusPending,
			want: false,
		},

		// Нормализация регистра и пробелов
		{
			name: "lowercase and spaces normalized",
			from: "  pending ",
			to:   " reserved\n",
			want: true,
		},

		// Некорректные и неизвестные статусы
		{
			name: "unknown from status",
			from: "NEW",
			to:   StatusReserved,
			want: false,
		},
		{
			name: "empty from status",
			from: "",
			to:   StatusReserved,
			want: false,
		},
		{
			name: "empty to status",
			from: StatusPending,
			to:   "",
			want: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := CanTransition(tc.from, tc.to)
			if got != tc.want {
				t.Errorf("CanTransition(%q, %q) = %v, want %v", tc.from, tc.to, got, tc.want)
			}
		})
	}
}
