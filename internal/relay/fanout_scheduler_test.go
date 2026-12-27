package relay

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/webhook"
)

func TestDeliverFanOutBoundsGoroutinesUnder1024Destinations(t *testing.T) {
	now := time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)
	const (
		totalDestinations = 1024
		deliveryLimit     = 16
	)
	slots := newMemStreamStore()
	outbox := &memOutbox{streams: slots, events: map[int64][]domain.Event{}}
	destinations := make([]domain.WebhookDestination, 0, totalDestinations)
	for i := range totalDestinations {
		destinations = append(destinations, domain.WebhookDestination{
			Envelope:   domain.Envelope{ID: fmt.Sprintf("sub_%04d", i), SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
			Endpoint:   fmt.Sprintf("https://dest-%04d.example/hook", i),
			SecretRefs: []string{"sec_01"},
			EventTypes: []string{"job.fanout"},
		})
	}
	dests := &memDestinations{dests: destinations}
	slots.streams["{ev:0}:stream"] = []redis.XMessage{
		{ID: "1-0", Values: map[string]any{"payload": marshalTestEvent(t, "evt_fanout_1024", "job.fanout", 0, now)}},
	}

	var (
		active atomic.Int32
		peak   atomic.Int32
		total  atomic.Int32
		inWait sync.Once
	)
	capReached := make(chan struct{})
	deliverer := stubDeliverer{fn: func(ctx context.Context, _ string, _ webhook.Delivery, _ int) (webhook.Result, error) {
		total.Add(1)
		cur := active.Add(1)
		for {
			prev := peak.Load()
			if cur <= prev || peak.CompareAndSwap(prev, cur) {
				break
			}
		}
		if cur == deliveryLimit {
			inWait.Do(func() { close(capReached) })
		}
		<-ctx.Done()
		active.Add(-1)
		return webhook.Result{}, ctx.Err()
	}}

	cfg := testRelayConfig(t)
	cfg.MaxConcurrentDeliveries = deliveryLimit
	cfg.MaxConcurrentDeliveriesPerDestination = 2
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

	baselineGoroutines := runtime.NumGoroutine()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		_, consumeErr := w.ConsumeShard(ctx, 0)
		done <- consumeErr
	}()

	select {
	case <-capReached:
	case <-time.After(5 * time.Second):
		cancel()
		t.Fatal("timed out waiting for active deliveries to reach global delivery cap")
	}

	// Give the fan-out loop a brief moment to settle in its wait select so any
	// unbounded goroutine spawning would show up immediately.
	time.Sleep(15 * time.Millisecond)
	deltaGoroutines := runtime.NumGoroutine() - baselineGoroutines
	activeNow := active.Load()
	if activeNow != deliveryLimit {
		cancel()
		t.Fatalf("active sends=%d, want %d", activeNow, deliveryLimit)
	}
	// Caller goroutine + 16 admitted delivery goroutines (+ small slack for runtime/test noise).
	const maxAllowedDelta = deliveryLimit + 16
	if deltaGoroutines > maxAllowedDelta {
		cancel()
		t.Fatalf("goroutine delta=%d exceeds bounded cap %d for %d destinations", deltaGoroutines, maxAllowedDelta, totalDestinations)
	}

	cancel()
	select {
	case err = <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("ConsumeShard err=%v, want context.Canceled", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for canceled fan-out to drain active sends")
	}

	if gotActive := active.Load(); gotActive != 0 {
		t.Fatalf("active sends after drain=%d, want 0", gotActive)
	}
	if gotPeak := peak.Load(); gotPeak != deliveryLimit {
		t.Fatalf("peak active sends=%d, want %d", gotPeak, deliveryLimit)
	}
	if gotTotal := total.Load(); gotTotal != deliveryLimit {
		t.Fatalf("total started sends=%d, want %d (un-admitted sends must not launch)", gotTotal, deliveryLimit)
	}

	// Stream entry must NOT be XAck'd because fan-out was canceled before completion.
	slots.mu.Lock()
	acked := append([]string(nil), slots.acked["{ev:0}:stream"]...)
	slots.mu.Unlock()
	if len(acked) != 0 {
		t.Fatalf("canceled incomplete fan-out was unexpectedly acked: %v", acked)
	}

	w.scheduler.mu.Lock()
	remaining := len(w.scheduler.destActive)
	activeGlobal := w.scheduler.activeGlobal
	w.scheduler.mu.Unlock()
	if remaining != 0 || activeGlobal != 0 {
		t.Fatalf("scheduler leaked state after cancellation: destActive=%d activeGlobal=%d", remaining, activeGlobal)
	}
}

func TestDeliverFanOutSkipsSaturatedDestinationAndAdmitsHealthySibling(t *testing.T) {
	now := time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)
	slots := newMemStreamStore()
	outbox := &memOutbox{streams: slots, events: map[int64][]domain.Event{}}
	dests := &memDestinations{
		dests: []domain.WebhookDestination{
			{
				Envelope:   domain.Envelope{ID: "sub_saturated", SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
				Endpoint:   "https://saturated.example/hook",
				SecretRefs: []string{"sec_01"},
				EventTypes: []string{"job.hold", "job.mixed"},
			},
			{
				Envelope:   domain.Envelope{ID: "sub_healthy", SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
				Endpoint:   "https://healthy.example/hook",
				SecretRefs: []string{"sec_01"},
				EventTypes: []string{"job.mixed"},
			},
		},
	}
	// Saturate sub_saturated (perDestLimit=1) first with evt_hold, then consume
	// evt_mixed which fans out to [sub_saturated, sub_healthy] in that order.
	// The scheduler must skip sub_saturated without holding a global slot and
	// immediately admit sub_healthy.
	slots.streams["{ev:0}:stream"] = []redis.XMessage{
		{ID: "1-0", Values: map[string]any{"payload": marshalTestEvent(t, "evt_hold", "job.hold", 0, now)}},
	}

	holdStarted := make(chan struct{})
	releaseHold := make(chan struct{})
	healthyDone := make(chan struct{})
	var holdOnce sync.Once
	var saturatedPeak atomic.Int32
	var saturatedActive atomic.Int32

	deliverer := stubDeliverer{fn: func(ctx context.Context, subID string, del webhook.Delivery, _ int) (webhook.Result, error) {
		if subID == "sub_saturated" {
			cur := saturatedActive.Add(1)
			for {
				prev := saturatedPeak.Load()
				if cur <= prev || saturatedPeak.CompareAndSwap(prev, cur) {
					break
				}
			}
			if del.ID == "evt_hold" {
				holdOnce.Do(func() { close(holdStarted) })
				select {
				case <-releaseHold:
				case <-ctx.Done():
					saturatedActive.Add(-1)
					return webhook.Result{}, ctx.Err()
				}
			}
			saturatedActive.Add(-1)
			return webhook.Result{DeliveryID: del.ID, StatusCode: 200, OK: true}, nil
		}
		close(healthyDone)
		return webhook.Result{DeliveryID: del.ID, StatusCode: 200, OK: true}, nil
	}}

	cfg := testRelayConfig(t)
	cfg.MaxConcurrentDeliveries = 2
	cfg.MaxConcurrentDeliveriesPerDestination = 1
	cfg.MaxConcurrentShardMessages = 2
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

	holdDone := make(chan error, 1)
	go func() {
		_, consumeErr := w.ConsumeShard(context.Background(), 0)
		holdDone <- consumeErr
	}()

	select {
	case <-holdStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for evt_hold to saturate sub_saturated")
	}

	slots.mu.Lock()
	slots.streams["{ev:0}:stream"] = []redis.XMessage{
		{ID: "2-0", Values: map[string]any{"payload": marshalTestEvent(t, "evt_mixed", "job.mixed", 0, now)}},
	}
	slots.mu.Unlock()

	mixedDone := make(chan error, 1)
	go func() {
		_, consumeErr := w.ConsumeShard(context.Background(), 0)
		mixedDone <- consumeErr
	}()

	select {
	case <-healthyDone:
	case <-time.After(5 * time.Second):
		close(releaseHold)
		t.Fatal("healthy sibling destination was blocked behind saturated destination in same fan-out")
	}

	// While evt_mixed is still waiting for sub_saturated, it must NOT hold a global slot
	// or XAck message 2-0 prematurely.
	time.Sleep(10 * time.Millisecond)
	w.scheduler.mu.Lock()
	activeGlobal := w.scheduler.activeGlobal
	w.scheduler.mu.Unlock()
	if activeGlobal != 1 {
		close(releaseHold)
		t.Fatalf("activeGlobal=%d while only evt_hold is running, want 1 (no global slot held waiting for destination)", activeGlobal)
	}
	slots.mu.Lock()
	ackedMid := append([]string(nil), slots.acked["{ev:0}:stream"]...)
	slots.mu.Unlock()
	if len(ackedMid) != 0 {
		close(releaseHold)
		t.Fatalf("messages acked before fan-out completed: %v", ackedMid)
	}

	close(releaseHold)
	if err := <-holdDone; err != nil {
		t.Fatalf("ConsumeShard hold: %v", err)
	}
	if err := <-mixedDone; err != nil {
		t.Fatalf("ConsumeShard mixed: %v", err)
	}
	if peak := saturatedPeak.Load(); peak != 1 {
		t.Fatalf("sub_saturated peak concurrency=%d, want 1", peak)
	}

	slots.mu.Lock()
	ackedFinal := append([]string(nil), slots.acked["{ev:0}:stream"]...)
	slots.mu.Unlock()
	if !slices.Contains(ackedFinal, "1-0") || !slices.Contains(ackedFinal, "2-0") {
		t.Fatalf("expected both messages acked after full fan-out completion, got %v", ackedFinal)
	}

	w.scheduler.mu.Lock()
	remaining := len(w.scheduler.destActive)
	activeGlobal = w.scheduler.activeGlobal
	w.scheduler.mu.Unlock()
	if remaining != 0 || activeGlobal != 0 {
		t.Fatalf("scheduler leaked state: destActive=%d activeGlobal=%d", remaining, activeGlobal)
	}
}

func TestDeliverFanOutXAckOnlyOnCompleteFanOutOrDurableDLQ(t *testing.T) {
	now := time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)
	slots := newMemStreamStore()
	outbox := &memOutbox{streams: slots, events: map[int64][]domain.Event{}}
	dests := &memDestinations{
		dests: []domain.WebhookDestination{
			{
				Envelope:   domain.Envelope{ID: "sub_ok", SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
				Endpoint:   "https://ok.example/hook",
				SecretRefs: []string{"sec_01"},
				EventTypes: []string{"job.dlq"},
			},
			{
				Envelope:   domain.Envelope{ID: "sub_dlq", SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
				Endpoint:   "https://dlq.example/hook",
				SecretRefs: []string{"sec_01"},
				EventTypes: []string{"job.dlq"},
			},
		},
	}

	var failDLQWrite atomic.Bool
	failDLQWrite.Store(true)
	errDLQ := errors.New("valkey dlq write failed")
	deliverer := stubDeliverer{fn: func(_ context.Context, subID string, del webhook.Delivery, _ int) (webhook.Result, error) {
		if subID == "sub_dlq" {
			if failDLQWrite.Load() {
				return webhook.Result{DeliveryID: del.ID, StatusCode: 503, Retryable: true}, errDLQ
			}
			return webhook.Result{DeliveryID: del.ID, StatusCode: 503, Retryable: true}, nil
		}
		return webhook.Result{DeliveryID: del.ID, StatusCode: 200, OK: true}, nil
	}}

	cfg := testRelayConfig(t)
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

	// Case 1: DLQ persistence fails -> must NOT XAck.
	slots.streams["{ev:0}:stream"] = []redis.XMessage{
		{ID: "1-0", Values: map[string]any{"payload": marshalTestEvent(t, "evt_dlq_fail", "job.dlq", 0, now)}},
	}
	if _, err := w.ConsumeShard(context.Background(), 0); !errors.Is(err, errDLQ) {
		t.Fatalf("ConsumeShard err=%v, want %v", err, errDLQ)
	}
	slots.mu.Lock()
	ackedAfterFail := append([]string(nil), slots.acked["{ev:0}:stream"]...)
	slots.mu.Unlock()
	if len(ackedAfterFail) != 0 {
		t.Fatalf("stream entry acked despite DLQ write failure: %v", ackedAfterFail)
	}

	// Case 2: DLQ persistence succeeds (errDLQ == nil) -> must XAck.
	failDLQWrite.Store(false)
	slots.streams["{ev:0}:stream"] = []redis.XMessage{
		{ID: "2-0", Values: map[string]any{"payload": marshalTestEvent(t, "evt_dlq_ok", "job.dlq", 0, now)}},
	}
	consumed, err := w.ConsumeShard(context.Background(), 0)
	if err != nil {
		t.Fatalf("ConsumeShard durable DLQ: %v", err)
	}
	if consumed != 1 {
		t.Fatalf("consumed=%d, want 1", consumed)
	}
	slots.mu.Lock()
	ackedAfterDLQ := append([]string(nil), slots.acked["{ev:0}:stream"]...)
	slots.mu.Unlock()
	if !slices.Contains(ackedAfterDLQ, "2-0") {
		t.Fatalf("stream entry not acked after durable DLQ write: %v", ackedAfterDLQ)
	}
}
