package fulfillment

import "testing"

func TestCanTransition(t *testing.T) {
	tests := []struct {
		name string
		from string
		to   string
		want bool
	}{
		{
			name: "pending to reserved is allowed",
			from: StatusPending,
			to:   StatusReserved,
			want: true,
		},
		{
			name: "reserved to dispatched is allowed",
			from: StatusReserved,
			to:   StatusDispatched,
			want: true,
		},
		{
			name: "dispatched to delivered is allowed",
			from: StatusDispatched,
			to:   StatusDelivered,
			want: true,
		},
		{
			name: "pending directly to delivered is forbidden",
			from: StatusPending,
			to:   StatusDelivered,
			want: false,
		},
		{
			name: "delivered to cancelled is forbidden",
			from: StatusDelivered,
			to:   StatusCancelled,
			want: false,
		},
		{
			name: "cancelled to reserved is forbidden",
			from: StatusCancelled,
			to:   StatusReserved,
			want: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := CanTransition(tc.from, tc.to)
			if got != tc.want {
				t.Fatalf("CanTransition(%q, %q) = %v, want %v", tc.from, tc.to, got, tc.want)
			}
		})
	}
}
