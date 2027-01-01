//go:build integration

package node

import (
	"testing"
	"time"
)

func TestClampTimeoutToRemainingNeverExceedsDeadline(t *testing.T) {
	const base = 15 * time.Second

	cases := []struct {
		name        string
		remaining   time.Duration
		hasDeadline bool
		want        time.Duration
	}{
		{
			name:        "no deadline keeps base timeout",
			remaining:   0,
			hasDeadline: false,
			want:        base,
		},
		{
			name:        "ample deadline keeps base timeout",
			remaining:   30 * time.Second,
			hasDeadline: true,
			want:        base,
		},
		{
			name:        "tight deadline over 2s preserves 1s slack",
			remaining:   5 * time.Second,
			hasDeadline: true,
			want:        4 * time.Second,
		},
		{
			name:        "sub-second deadline clamps below remaining",
			remaining:   600 * time.Millisecond,
			hasDeadline: true,
			want:        300 * time.Millisecond,
		},
		{
			name:        "one second deadline clamps below remaining",
			remaining:   time.Second,
			hasDeadline: true,
			want:        500 * time.Millisecond,
		},
		{
			name:        "expired deadline clamps to zero",
			remaining:   -100 * time.Millisecond,
			hasDeadline: true,
			want:        0,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := clampTimeoutToRemaining(base, tc.remaining, tc.hasDeadline)
			if got != tc.want {
				t.Fatalf("clampTimeoutToRemaining(%v, %v, %v) = %v, want %v", base, tc.remaining, tc.hasDeadline, got, tc.want)
			}
			if tc.hasDeadline && tc.remaining > 0 && got > tc.remaining {
				t.Fatalf("clamped timeout %v exceeded remaining deadline %v", got, tc.remaining)
			}
		})
	}
}
