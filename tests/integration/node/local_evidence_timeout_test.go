//go:build integration

package node

import (
	"net/http"
	"strings"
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

func TestWaitForLocalCompletionEventFailsFastOnExpiredBudget(t *testing.T) {
	t.Run("expired deadline makes no request and reports expired budget", func(t *testing.T) {
		timeout := clampTimeoutToRemaining(15*time.Second, -100*time.Millisecond, true)
		calls := 0
		_, err := waitForLocalCompletionEventWithTimeout(timeout, "att-expired", func() (int, []byte) {
			calls++
			return http.StatusOK, []byte(`{"items":[]}`)
		})
		if calls != 0 {
			t.Fatalf("expected 0 requests when test budget is expired, got %d", calls)
		}
		if err == nil {
			t.Fatal("expected error when test budget is expired, got nil")
		}
		if !strings.Contains(err.Error(), "test deadline expired") {
			t.Fatalf("expected expired test deadline error, got: %v", err)
		}
		if strings.Contains(err.Error(), "executor digest missing") {
			t.Fatalf("unexpected missing executor digest error for expired budget: %v", err)
		}
	})

	t.Run("positive budget returns matching completion event", func(t *testing.T) {
		calls := 0
		event, err := waitForLocalCompletionEventWithTimeout(time.Second, "att-ok", func() (int, []byte) {
			calls++
			return http.StatusOK, []byte(`{"items":[{"type":"attempt.completed","data":{"attempt_id":"att-ok","executor_digest":"sha256:abc123"}}]}`)
		})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if calls != 1 {
			t.Fatalf("expected 1 request, got %d", calls)
		}
		if event.Type != "attempt.completed" || event.Data["attempt_id"] != "att-ok" {
			t.Fatalf("unexpected event: %+v", event)
		}
	})
}
