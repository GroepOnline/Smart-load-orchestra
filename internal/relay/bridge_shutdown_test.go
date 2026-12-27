package relay

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/webhook"
)

func TestBridgeLoopDrainsOutboxWhileConsumeShardIsBlocked(t *testing.T) {
	now := time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)
	slots := newMemStreamStore()
	outbox := &memOutbox{streams: slots, events: map[int64][]domain.Event{}}
	slots.streams["{ev:0}:stream"] = []redis.XMessage{
		{ID: "1-0", Values: map[string]any{"payload": marshalTestEvent(t, "evt_blocking", "job.slow", 0, now)}},
	}
	dests := &memDestinations{
		dests: []domain.WebhookDestination{{
			Envelope:   domain.Envelope{ID: "sub_slow", SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
			Endpoint:   "https://slow.example/hook",
			SecretRefs: []string{"sec_01"},
			EventTypes: []string{"job.slow"},
		}},
	}

	consumeBlocked := make(chan struct{})
	releaseConsume := make(chan struct{})
	var blockOnce sync.Once
	deliverer := stubDeliverer{fn: func(ctx context.Context, _ string, del webhook.Delivery, _ int) (webhook.Result, error) {
		blockOnce.Do(func() { close(consumeBlocked) })
		select {
		case <-releaseConsume:
		case <-ctx.Done():
			return webhook.Result{}, ctx.Err()
		}
		return webhook.Result{DeliveryID: del.ID, StatusCode: 200, OK: true}, nil
	}}

	cfg := testRelayConfig(t)
	cfg.OutboxPollInterval = 5 * time.Millisecond
	cfg.StreamReadBlock = 5 * time.Millisecond
	cfg.WorkerShutdownTimeout = 2 * time.Second
	cfg.WebhookDeliveryTimeout = 200 * time.Millisecond
	cfg.RetryInitialBackoff = 50 * time.Millisecond
	cfg.RetryMaxBackoff = 100 * time.Millisecond
	cfg.RetryMaxRetryAfter = 200 * time.Millisecond
	w, err := NewWorker(cfg, Dependencies{
		Slots:        slots,
		Outbox:       outbox,
		Destinations: dests,
		Deliverer:    deliverer,
		Logger:       slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatal(err)
	}

	runCtx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- w.Run(runCtx) }()

	select {
	case <-consumeBlocked:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for consumeShard to block on slow delivery")
	}

	// Enqueue new outbox events while consumeShard is still blocked.
	outbox.mu.Lock()
	outbox.events[0] = append(outbox.events[0],
		domain.Event{
			Envelope: domain.Envelope{ID: "evt_new_1", SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
			Type:     "job.other",
			Shard:    0,
			Data:     map[string]any{},
		},
		domain.Event{
			Envelope: domain.Envelope{ID: "evt_new_2", SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
			Type:     "job.other",
			Shard:    0,
			Data:     map[string]any{},
		},
	)
	outbox.mu.Unlock()

	// BridgeShard must drain the new events into the stream without waiting for releaseConsume.
	deadline := time.Now().Add(2 * time.Second)
	for {
		outbox.mu.Lock()
		bridgedCount := len(outbox.bridged)
		outbox.mu.Unlock()
		if bridgedCount >= 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("BridgeShard was stalled by blocked consumeShard; bridged=%d, want 2", bridgedCount)
		}
		time.Sleep(5 * time.Millisecond)
	}

	cancel()
	close(releaseConsume)
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Worker.Run: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for Worker.Run shutdown")
	}
}

func TestWorkerRunStopsDispatchingBatchAndDrainsActiveDeliveriesOnCancel(t *testing.T) {
	now := time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)
	slots := newMemStreamStore()
	outbox := &memOutbox{streams: slots, events: map[int64][]domain.Event{}}

	var msgs []redis.XMessage
	for i := 1; i <= 6; i++ {
		msgs = append(msgs, redis.XMessage{
			ID:     fmt.Sprintf("%d-0", i),
			Values: map[string]any{"payload": marshalTestEvent(t, fmt.Sprintf("evt_drain_%d", i), "job.completed", 0, now)},
		})
	}
	slots.streams["{ev:0}:stream"] = msgs

	dests := &memDestinations{
		dests: []domain.WebhookDestination{{
			Envelope:   domain.Envelope{ID: "sub_drain", SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
			Endpoint:   "https://drain.example/hook",
			SecretRefs: []string{"sec_01"},
			EventTypes: []string{"job.completed"},
		}},
	}

	var startedCount atomic.Int32
	twoStarted := make(chan struct{})
	release := make(chan struct{})
	var (
		deliveredMu sync.Mutex
		delivered   []string
	)
	deliverer := stubDeliverer{fn: func(ctx context.Context, _ string, del webhook.Delivery, _ int) (webhook.Result, error) {
		if startedCount.Add(1) == 2 {
			close(twoStarted)
		}
		select {
		case <-release:
		case <-ctx.Done():
			return webhook.Result{}, ctx.Err()
		}
		deliveredMu.Lock()
		delivered = append(delivered, del.ID)
		deliveredMu.Unlock()
		return webhook.Result{DeliveryID: del.ID, StatusCode: 200, OK: true}, nil
	}}

	cfg := testRelayConfig(t)
	cfg.MaxConcurrentDeliveries = 4
	cfg.MaxConcurrentDeliveriesPerDestination = 2
	cfg.MaxConcurrentShardMessages = 2
	cfg.WebhookDeliveryTimeout = 200 * time.Millisecond
	cfg.RetryInitialBackoff = 50 * time.Millisecond
	cfg.RetryMaxBackoff = 100 * time.Millisecond
	cfg.RetryMaxRetryAfter = 200 * time.Millisecond
	cfg.WorkerShutdownTimeout = 2 * time.Second
	w, err := NewWorker(cfg, Dependencies{
		Slots:        slots,
		Outbox:       outbox,
		Destinations: dests,
		Deliverer:    deliverer,
		Logger:       slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatal(err)
	}

	runCtx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- w.Run(runCtx) }()

	select {
	case <-twoStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for 2 active batch deliveries to start")
	}

	cancel()
	// Give cancellation a moment to propagate; Run must wait for active deliveries.
	select {
	case err := <-done:
		t.Fatalf("Worker.Run returned before active deliveries drained: %v", err)
	case <-time.After(25 * time.Millisecond):
	}
	close(release)

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Worker.Run: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for Worker.Run to drain")
	}

	deliveredMu.Lock()
	gotDelivered := len(delivered)
	deliveredMu.Unlock()
	if gotDelivered != 2 {
		t.Fatalf("delivered=%d, want exactly 2 active deliveries drained", gotDelivered)
	}
	slots.mu.Lock()
	gotAcked := len(slots.acked["{ev:0}:stream"])
	slots.mu.Unlock()
	if gotAcked != 2 {
		t.Fatalf("acked=%d, want exactly 2 acked messages", gotAcked)
	}
}
