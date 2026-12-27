package relay

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/webhook"
)

func marshalTestEvent(t *testing.T, id, eventType string, shard int64, now time.Time) string {
	t.Helper()
	raw, err := json.Marshal(domain.Event{
		Envelope: domain.Envelope{
			ID:            id,
			SchemaVersion: domain.SchemaV1,
			Revision:      1,
			CreatedAt:     now,
			UpdatedAt:     now,
		},
		Type:  eventType,
		Shard: shard,
		Data:  map[string]any{},
	})
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}

func TestConfigValidationBatchAndPerDestinationConcurrency(t *testing.T) {
	validFC, err := LoadFileConfig("../../configs/relay.json")
	if err != nil {
		t.Fatalf("LoadFileConfig: %v", err)
	}
	for name, mutate := range map[string]func(*FileConfig){
		"per_dest_zero":     func(c *FileConfig) { c.MaxConcurrentDeliveriesPerDestination = 0 },
		"per_dest_negative": func(c *FileConfig) { c.MaxConcurrentDeliveriesPerDestination = -1 },
		"per_dest_gt_global": func(c *FileConfig) {
			c.MaxConcurrentDeliveriesPerDestination = c.MaxConcurrentDeliveries + 1
		},
		"shard_msgs_zero":     func(c *FileConfig) { c.MaxConcurrentShardMessages = 0 },
		"shard_msgs_negative": func(c *FileConfig) { c.MaxConcurrentShardMessages = -1 },
	} {
		t.Run("file_"+name, func(t *testing.T) {
			fc := validFC
			mutate(&fc)
			if err := fc.Validate(); err == nil {
				t.Fatalf("file config mutation %s unexpectedly validated", name)
			}
		})
	}

	validCfg := testRelayConfig(t)
	for name, mutate := range map[string]func(*Config){
		"per_dest_zero":     func(c *Config) { c.MaxConcurrentDeliveriesPerDestination = 0 },
		"per_dest_negative": func(c *Config) { c.MaxConcurrentDeliveriesPerDestination = -1 },
		"per_dest_gt_global": func(c *Config) {
			c.MaxConcurrentDeliveriesPerDestination = c.MaxConcurrentDeliveries + 1
		},
		"shard_msgs_zero":     func(c *Config) { c.MaxConcurrentShardMessages = 0 },
		"shard_msgs_negative": func(c *Config) { c.MaxConcurrentShardMessages = -1 },
	} {
		t.Run("runtime_"+name, func(t *testing.T) {
			cfg := validCfg
			mutate(&cfg)
			if err := cfg.Validate(); err == nil {
				t.Fatalf("runtime config mutation %s unexpectedly validated", name)
			}
		})
	}
}

func TestBatchIsolationHealthyMessagesAckWhileSlowRetriesBlock(t *testing.T) {
	now := time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)
	slots := newMemStreamStore()
	outbox := &memOutbox{streams: slots, events: map[int64][]domain.Event{}}

	dests := &memDestinations{
		dests: []domain.WebhookDestination{
			{
				Envelope:   domain.Envelope{ID: "sub_slow", SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
				Endpoint:   "https://slow.example/hook",
				SecretRefs: []string{"sec_01"},
				EventTypes: []string{"job.slow"},
			},
			{
				Envelope:   domain.Envelope{ID: "sub_healthy", SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
				Endpoint:   "https://healthy.example/hook",
				SecretRefs: []string{"sec_01"},
				EventTypes: []string{"job.healthy"},
			},
		},
	}

	// Place slow messages FIRST in the batch so serial execution would block all healthy entries.
	msgs := []redis.XMessage{
		{ID: "1-0", Values: map[string]any{"payload": marshalTestEvent(t, "evt_slow_1", "job.slow", 0, now)}},
		{ID: "2-0", Values: map[string]any{"payload": marshalTestEvent(t, "evt_slow_2", "job.slow", 0, now)}},
		{ID: "3-0", Values: map[string]any{"payload": marshalTestEvent(t, "evt_fast_1", "job.healthy", 0, now)}},
		{ID: "4-0", Values: map[string]any{"payload": marshalTestEvent(t, "evt_fast_2", "job.healthy", 0, now)}},
		{ID: "5-0", Values: map[string]any{"payload": marshalTestEvent(t, "evt_fast_3", "job.healthy", 0, now)}},
	}
	slots.streams["{ev:0}:stream"] = msgs

	slowRelease := make(chan struct{})
	var slowStarted atomic.Int32
	allSlowStarted := make(chan struct{})
	var healthyDone atomic.Int32
	allHealthyDone := make(chan struct{})

	deliverer := stubDeliverer{fn: func(ctx context.Context, subID string, del webhook.Delivery, _ int) (webhook.Result, error) {
		if subID == "sub_slow" {
			if slowStarted.Add(1) == 2 {
				close(allSlowStarted)
			}
			select {
			case <-slowRelease:
			case <-ctx.Done():
				return webhook.Result{}, ctx.Err()
			}
			return webhook.Result{DeliveryID: del.ID, StatusCode: 200, OK: true}, nil
		}
		if healthyDone.Add(1) == 3 {
			close(allHealthyDone)
		}
		return webhook.Result{DeliveryID: del.ID, StatusCode: 200, OK: true}, nil
	}}

	cfg := testRelayConfig(t)
	cfg.MaxConcurrentDeliveries = 8
	cfg.MaxConcurrentDeliveriesPerDestination = 2
	cfg.MaxConcurrentShardMessages = 5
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

	done := make(chan error, 1)
	var consumed int
	go func() {
		var consumeErr error
		consumed, consumeErr = w.ConsumeShard(context.Background(), 0)
		done <- consumeErr
	}()

	select {
	case <-allSlowStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for slow deliveries to start")
	}

	select {
	case <-allHealthyDone:
	case <-time.After(5 * time.Second):
		t.Fatal("healthy deliveries were head-of-line blocked by slow messages")
	}

	// Poll briefly for healthy XAck writes while slow deliveries remain blocked.
	deadline := time.Now().Add(2 * time.Second)
	for {
		slots.mu.Lock()
		acked := append([]string(nil), slots.acked["{ev:0}:stream"]...)
		slots.mu.Unlock()
		if slices.Contains(acked, "3-0") && slices.Contains(acked, "4-0") && slices.Contains(acked, "5-0") {
			if slices.Contains(acked, "1-0") || slices.Contains(acked, "2-0") {
				t.Fatalf("slow messages were acked prematurely: %v", acked)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("healthy messages were not acked while slow messages blocked; acked=%v", acked)
		}
		time.Sleep(5 * time.Millisecond)
	}

	close(slowRelease)
	if err := <-done; err != nil {
		t.Fatalf("ConsumeShard: %v", err)
	}
	if consumed != 5 {
		t.Fatalf("consumed=%d, want 5", consumed)
	}
}

func TestPerDestinationCapPreventsStarvationOfGlobalSlots(t *testing.T) {
	now := time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)
	slots := newMemStreamStore()
	outbox := &memOutbox{streams: slots, events: map[int64][]domain.Event{}}

	dests := &memDestinations{
		dests: []domain.WebhookDestination{
			{
				Envelope:   domain.Envelope{ID: "sub_stalled", SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
				Endpoint:   "https://stalled.example/hook",
				SecretRefs: []string{"sec_01"},
				EventTypes: []string{"job.stalled"},
			},
			{
				Envelope:   domain.Envelope{ID: "sub_healthy", SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
				Endpoint:   "https://healthy.example/hook",
				SecretRefs: []string{"sec_01"},
				EventTypes: []string{"job.healthy"},
			},
		},
	}

	// Queue 6 stalled messages ahead of 2 healthy messages.
	// Global cap=4, per-destination cap=2, shard concurrency=8:
	// sub_stalled may hold at most 2 global slots, leaving 2 slots for sub_healthy.
	var msgs []redis.XMessage
	for i := 1; i <= 6; i++ {
		msgs = append(msgs, redis.XMessage{
			ID:     fmt.Sprintf("%d-0", i),
			Values: map[string]any{"payload": marshalTestEvent(t, fmt.Sprintf("evt_stalled_%d", i), "job.stalled", 0, now)},
		})
	}
	for i := 7; i <= 8; i++ {
		msgs = append(msgs, redis.XMessage{
			ID:     fmt.Sprintf("%d-0", i),
			Values: map[string]any{"payload": marshalTestEvent(t, fmt.Sprintf("evt_healthy_%d", i), "job.healthy", 0, now)},
		})
	}
	slots.streams["{ev:0}:stream"] = msgs

	stalledRelease := make(chan struct{})
	var (
		stalledActive atomic.Int32
		stalledPeak   atomic.Int32
		healthyDone   atomic.Int32
	)
	twoStalledActive := make(chan struct{})
	allHealthyDone := make(chan struct{})
	var stalledOnce sync.Once

	deliverer := stubDeliverer{fn: func(ctx context.Context, subID string, del webhook.Delivery, _ int) (webhook.Result, error) {
		if subID == "sub_stalled" {
			cur := stalledActive.Add(1)
			for {
				prev := stalledPeak.Load()
				if cur <= prev || stalledPeak.CompareAndSwap(prev, cur) {
					break
				}
			}
			if cur == 2 {
				stalledOnce.Do(func() { close(twoStalledActive) })
			}
			select {
			case <-stalledRelease:
			case <-ctx.Done():
				stalledActive.Add(-1)
				return webhook.Result{}, ctx.Err()
			}
			stalledActive.Add(-1)
			return webhook.Result{DeliveryID: del.ID, StatusCode: 200, OK: true}, nil
		}
		if healthyDone.Add(1) == 2 {
			close(allHealthyDone)
		}
		return webhook.Result{DeliveryID: del.ID, StatusCode: 200, OK: true}, nil
	}}

	cfg := testRelayConfig(t)
	cfg.MaxConcurrentDeliveries = 4
	cfg.MaxConcurrentDeliveriesPerDestination = 2
	cfg.MaxConcurrentShardMessages = 8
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

	done := make(chan error, 1)
	go func() {
		_, err := w.ConsumeShard(context.Background(), 0)
		done <- err
	}()

	select {
	case <-twoStalledActive:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for 2 stalled deliveries to become active")
	}

	select {
	case <-allHealthyDone:
	case <-time.After(5 * time.Second):
		t.Fatal("healthy deliveries were starved by stalled destination")
	}

	close(stalledRelease)
	if err := <-done; err != nil {
		t.Fatalf("ConsumeShard: %v", err)
	}
	if peak := stalledPeak.Load(); peak > 2 {
		t.Fatalf("stalled destination peak concurrency=%d, want <= 2", peak)
	}
	// Verify scheduler cleaned up all active global and per-destination entries after deliveries finished.
	w.scheduler.mu.Lock()
	remaining := len(w.scheduler.destActive)
	activeGlobal := w.scheduler.activeGlobal
	w.scheduler.mu.Unlock()
	if remaining != 0 || activeGlobal != 0 {
		t.Fatalf("scheduler leaked state: destActive=%d activeGlobal=%d", remaining, activeGlobal)
	}
}

func TestReclaimShardConcurrentBatchIsolation(t *testing.T) {
	now := time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)
	slots := newMemStreamStore()
	outbox := &memOutbox{streams: slots, events: map[int64][]domain.Event{}}
	dests := &memDestinations{
		dests: []domain.WebhookDestination{
			{
				Envelope:   domain.Envelope{ID: "sub_slow", SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
				Endpoint:   "https://slow.example/hook",
				SecretRefs: []string{"sec_01"},
				EventTypes: []string{"job.slow"},
			},
			{
				Envelope:   domain.Envelope{ID: "sub_healthy", SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
				Endpoint:   "https://healthy.example/hook",
				SecretRefs: []string{"sec_01"},
				EventTypes: []string{"job.healthy"},
			},
		},
	}
	slots.pending["{ev:0}:stream"] = []redis.XMessage{
		{ID: "1-0", Values: map[string]any{"payload": marshalTestEvent(t, "evt_reclaim_slow", "job.slow", 0, now)}},
		{ID: "2-0", Values: map[string]any{"payload": marshalTestEvent(t, "evt_reclaim_fast", "job.healthy", 0, now)}},
	}

	slowStarted := make(chan struct{})
	slowRelease := make(chan struct{})
	fastDone := make(chan struct{})
	deliverer := stubDeliverer{fn: func(ctx context.Context, subID string, del webhook.Delivery, _ int) (webhook.Result, error) {
		if subID == "sub_slow" {
			close(slowStarted)
			select {
			case <-slowRelease:
			case <-ctx.Done():
				return webhook.Result{}, ctx.Err()
			}
			return webhook.Result{DeliveryID: del.ID, StatusCode: 200, OK: true}, nil
		}
		close(fastDone)
		return webhook.Result{DeliveryID: del.ID, StatusCode: 200, OK: true}, nil
	}}

	cfg := testRelayConfig(t)
	cfg.MaxConcurrentShardMessages = 4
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

	done := make(chan error, 1)
	var reclaimed int
	go func() {
		var reclaimErr error
		reclaimed, reclaimErr = w.ReclaimShard(context.Background(), 0)
		done <- reclaimErr
	}()

	select {
	case <-slowStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for slow reclaim delivery to start")
	}
	select {
	case <-fastDone:
	case <-time.After(5 * time.Second):
		t.Fatal("healthy reclaimed entry was head-of-line blocked by slow entry")
	}

	deadline := time.Now().Add(2 * time.Second)
	for {
		slots.mu.Lock()
		acked := append([]string(nil), slots.acked["{ev:0}:stream"]...)
		slots.mu.Unlock()
		if slices.Contains(acked, "2-0") {
			if slices.Contains(acked, "1-0") {
				t.Fatalf("slow reclaimed message was acked prematurely: %v", acked)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("healthy reclaimed message was not acked while slow entry blocked; acked=%v", acked)
		}
		time.Sleep(5 * time.Millisecond)
	}

	close(slowRelease)
	if err := <-done; err != nil {
		t.Fatalf("ReclaimShard: %v", err)
	}
	if reclaimed != 2 {
		t.Fatalf("reclaimed=%d, want 2", reclaimed)
	}
}
