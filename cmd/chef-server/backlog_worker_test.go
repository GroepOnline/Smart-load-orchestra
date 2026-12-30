package main

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/workerlease"
)

func TestControlBacklogLeaseKeyAndEventDrivenWake(t *testing.T) {
	if !workerlease.ValidKey(workerlease.KeyControlBacklog) {
		t.Fatalf("KeyControlBacklog %q is not a valid workerlease key", workerlease.KeyControlBacklog)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	workers := newBackgroundWorkerGroup(ctx)
	wakeCh := make(chan struct{}, 1)
	var runs atomic.Int64
	notified := make(chan struct{}, 4)

	runLeasedEventWorker(
		workers,
		"test_backlog_worker",
		workerlease.KeyControlBacklog,
		10*time.Second,
		wakeCh,
		time.Second,
		nil,
		nil,
		func(context.Context) {
			runs.Add(1)
			select {
			case notified <- struct{}{}:
			default:
			}
		},
	)

	// Wait for initial pass.
	select {
	case <-notified:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for initial backlog worker pass")
	}

	// Signal wakeCh and verify immediate wake (well before 10s fallback interval).
	wakeCh <- struct{}{}
	select {
	case <-notified:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for event-driven wake pass")
	}
	if got := runs.Load(); got < 2 {
		t.Fatalf("runs=%d, want >= 2 after initial + wake signal", got)
	}

	drainCtx, drainCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer drainCancel()
	if err := workers.Shutdown(drainCtx); err != nil {
		t.Fatalf("workers.Shutdown: %v", err)
	}
}
