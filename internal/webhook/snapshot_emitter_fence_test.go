package webhook

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

func TestSnapshotEmitterFenceValidatorBlocksStaleSequenceAndRetry(t *testing.T) {
	pin := newFakeSequencePin()
	alloc, err := NewValkeySequenceAllocator(pin, redisstore.Pin{})
	if err != nil {
		t.Fatal(err)
	}

	var httpCalls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		httpCalls.Add(1)
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer srv.Close()

	errStaleFence := errors.New("stale fence")
	var failFence atomic.Bool
	failFence.Store(true)

	emitter, err := NewSnapshotEmitter(SnapshotEmitterConfig{
		Enabled:               true,
		Endpoint:              srv.URL + "/v1/projects/prod/provider-snapshots",
		Provider:              "orchestra",
		ScopeKey:              "prod",
		Secrets:               []string{"whsec_dGVzdC1zZWNyZXQtMzJieXRlcy1mb3Itc25hcHNob3Q="},
		Timeout:               time.Second,
		MaxAttempts:           3,
		RetryPolicy:           RetryPolicy{InitialBackoff: time.Millisecond, MaxBackoff: 5 * time.Millisecond},
		AllowInsecureLoopback: true,
		SequenceAllocator:     alloc,
		FenceValidator: func(_ context.Context) error {
			if failFence.Load() {
				return errStaleFence
			}
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	// Case 1: Stale fence before Push must block both sequence allocation and HTTP call.
	res, err := emitter.Push(context.Background(), map[string]any{"healthy": true})
	if !errors.Is(err, errStaleFence) {
		t.Fatalf("stale Push err = %v; want %v", err, errStaleFence)
	}
	if res.SequenceID != 0 || httpCalls.Load() != 0 {
		t.Fatalf("stale Push leaked sequence=%d httpCalls=%d", res.SequenceID, httpCalls.Load())
	}
	if len(pin.values) != 0 {
		t.Fatalf("stale Push wrote Valkey sequence state: %v", pin.values)
	}

	// Case 2: Fence valid on attempt 1 (returns 503), then lost before retry attempt 2.
	var checks atomic.Int32
	emitter.SetFenceValidator(func(_ context.Context) error {
		// Check 1 = pre-sequence, Check 2 = pre-attempt-1, Check 3 = pre-attempt-2 (stale).
		if checks.Add(1) >= 3 {
			return errStaleFence
		}
		return nil
	})
	res, err = emitter.Push(context.Background(), map[string]any{"healthy": true})
	if !errors.Is(err, errStaleFence) {
		t.Fatalf("mid-retry stale Push err = %v; want %v", err, errStaleFence)
	}
	if got := httpCalls.Load(); got != 1 {
		t.Fatalf("httpCalls = %d; want 1 (retry must be blocked after fence loss)", got)
	}
	if res.SequenceID == 0 {
		t.Fatal("expected first attempt to have allocated a sequence ID")
	}
}
