package relay

import (
	"context"
	"encoding/json"
	"errors"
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

type countingDestinations struct {
	mu      sync.Mutex
	dests   []domain.WebhookDestination
	scans   atomic.Int64
	scanFn  func(ctx context.Context) error
	started chan struct{}
	release chan struct{}
}

func (d *countingDestinations) Scan(ctx context.Context, kind domain.EntityKind, cursor string, _ int) ([]json.RawMessage, string, error) {
	if kind != domain.KindWebhookDestination || cursor != "" {
		return nil, "", nil
	}
	d.scans.Add(1)
	if d.started != nil {
		select {
		case d.started <- struct{}{}:
		default:
		}
	}
	if d.release != nil {
		select {
		case <-d.release:
		case <-ctx.Done():
			return nil, "", ctx.Err()
		}
	}
	if d.scanFn != nil {
		if err := d.scanFn(ctx); err != nil {
			return nil, "", err
		}
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	out := make([]json.RawMessage, 0, len(d.dests))
	for _, dest := range d.dests {
		raw, err := json.Marshal(dest)
		if err != nil {
			return nil, "", err
		}
		out = append(out, raw)
	}
	return out, "", nil
}

func TestConfigValidationNewClassCFieldsAndRetryBudget(t *testing.T) {
	validFC, err := LoadFileConfig("../../configs/relay.json")
	if err != nil {
		t.Fatalf("LoadFileConfig: %v", err)
	}
	for name, mutate := range map[string]func(*FileConfig){
		"retry_initial_zero":       func(c *FileConfig) { c.RetryInitialBackoffMS = 0 },
		"retry_max_zero":           func(c *FileConfig) { c.RetryMaxBackoffMS = 0 },
		"retry_max_lt_initial":     func(c *FileConfig) { c.RetryInitialBackoffMS = 500; c.RetryMaxBackoffMS = 200 },
		"retry_after_zero":         func(c *FileConfig) { c.RetryMaxRetryAfterMS = 0 },
		"dest_cache_ttl_zero":      func(c *FileConfig) { c.DestinationCacheTTLMS = 0 },
		"max_concurrent_zero":      func(c *FileConfig) { c.MaxConcurrentDeliveries = 0 },
		"stream_max_len_zero":      func(c *FileConfig) { c.StreamMaxLen = 0 },
		"budget_equals_shutdown":   func(c *FileConfig) { c.WorkerShutdownTimeoutMS = 10000 },
		"budget_equals_claim_idle": func(c *FileConfig) { c.StreamClaimMinIdleMS = 10000 },
	} {
		t.Run("file_"+name, func(t *testing.T) {
			fc := validFC
			mutate(&fc)
			if err := fc.Validate(); err == nil {
				t.Fatalf("file config mutation %s unexpectedly validated", name)
			}
		})
	}
	t.Run("file_budget_above_threshold", func(t *testing.T) {
		fc := validFC
		fc.WorkerShutdownTimeoutMS = 10001
		fc.StreamClaimMinIdleMS = 10001
		if err := fc.Validate(); err != nil {
			t.Fatalf("file config just above 10000ms budget rejected: %v", err)
		}
	})

	validCfg := testRelayConfig(t)
	for name, mutate := range map[string]func(*Config){
		"retry_initial_zero": func(c *Config) { c.RetryInitialBackoff = 0 },
		"retry_max_zero":     func(c *Config) { c.RetryMaxBackoff = 0 },
		"retry_max_lt_initial": func(c *Config) {
			c.RetryInitialBackoff = 500 * time.Millisecond
			c.RetryMaxBackoff = 200 * time.Millisecond
		},
		"retry_after_zero":         func(c *Config) { c.RetryMaxRetryAfter = 0 },
		"dest_cache_ttl_zero":      func(c *Config) { c.DestinationCacheTTL = 0 },
		"max_concurrent_zero":      func(c *Config) { c.MaxConcurrentDeliveries = 0 },
		"stream_max_len_zero":      func(c *Config) { c.StreamMaxLen = 0 },
		"budget_equals_shutdown":   func(c *Config) { c.WorkerShutdownTimeout = 10 * time.Second },
		"budget_equals_claim_idle": func(c *Config) { c.StreamClaimMinIdle = 10 * time.Second },
	} {
		t.Run("runtime_"+name, func(t *testing.T) {
			cfg := validCfg
			mutate(&cfg)
			if err := cfg.Validate(); err == nil {
				t.Fatalf("runtime config mutation %s unexpectedly validated", name)
			}
		})
	}
	t.Run("runtime_budget_above_threshold", func(t *testing.T) {
		cfg := validCfg
		cfg.WorkerShutdownTimeout = 10001 * time.Millisecond
		cfg.StreamClaimMinIdle = 10001 * time.Millisecond
		if err := cfg.Validate(); err != nil {
			t.Fatalf("runtime config just above 10000ms budget rejected: %v", err)
		}
	})
}

func TestDestinationCacheHitDeduplicationAndTTLExpiry(t *testing.T) {
	now := time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)
	var clockMu sync.Mutex
	curNow := now
	clock := func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return curNow
	}

	dests := &countingDestinations{
		dests: []domain.WebhookDestination{{
			Envelope:   domain.Envelope{ID: "sub_01ARZ3NDEKTSV4RRFFQ69G5FA1", SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
			Endpoint:   "https://cached.example/hook",
			SecretRefs: []string{"sec_01ARZ3NDEKTSV4RRFFQ69G5FA1"},
			EventTypes: []string{"job.completed"},
		}},
		started: make(chan struct{}, 1),
		release: make(chan struct{}),
	}

	cache := newDestinationCache(5*time.Second, 5*time.Second, func(ctx context.Context) ([]domain.WebhookDestination, error) {
		raws, _, err := dests.Scan(ctx, domain.KindWebhookDestination, "", 100)
		if err != nil {
			return nil, err
		}
		out := make([]domain.WebhookDestination, 0, len(raws))
		for _, raw := range raws {
			var d domain.WebhookDestination
			if err := json.Unmarshal(raw, &d); err != nil {
				return nil, err
			}
			out = append(out, d)
		}
		return out, nil
	}, clock)

	// 16 concurrent callers (one per shard) must deduplicate to a single Valkey scan.
	const shards = 16
	var waitersAttached atomic.Int32
	allWaitersAttached := make(chan struct{})
	cache.onWaiterAttached = func() {
		if waitersAttached.Add(1) == shards-1 {
			close(allWaitersAttached)
		}
	}

	var wg sync.WaitGroup
	errs := make(chan error, shards)
	for range shards {
		wg.Add(1)
		go func() {
			defer wg.Done()
			got, err := cache.Get(context.Background())
			if err != nil {
				errs <- err
				return
			}
			if len(got) != 1 || got[0].ID != "sub_01ARZ3NDEKTSV4RRFFQ69G5FA1" {
				errs <- fmt.Errorf("unexpected destinations: %+v", got)
			}
		}()
	}
	select {
	case <-dests.started:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for leader scan to start")
	}
	select {
	case <-allWaitersAttached:
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for %d waiters to attach (got %d)", shards-1, waitersAttached.Load())
	}
	close(dests.release)
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	if got := dests.scans.Load(); got != 1 {
		t.Fatalf("concurrent cold scans=%d, want 1", got)
	}

	// Subsequent calls within TTL hit cache without scanning.
	for range 5 {
		got, err := cache.Get(context.Background())
		if err != nil || len(got) != 1 {
			t.Fatalf("cache hit err=%v got=%+v", err, got)
		}
	}
	if got := dests.scans.Load(); got != 1 {
		t.Fatalf("scans within TTL=%d, want 1", got)
	}

	// Advance clock past TTL; next call refreshes once.
	clockMu.Lock()
	curNow = curNow.Add(6 * time.Second)
	clockMu.Unlock()

	if _, err := cache.Get(context.Background()); err != nil {
		t.Fatalf("refresh after TTL: %v", err)
	}
	if got := dests.scans.Load(); got != 2 {
		t.Fatalf("scans after TTL expiry=%d, want 2", got)
	}
}

func TestWorkerConcurrentFanOutSlowSubscriberDoesNotStallFastSubscriber(t *testing.T) {
	now := time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)
	slots := newMemStreamStore()
	outbox := &memOutbox{streams: slots, events: map[int64][]domain.Event{}}
	rawEv, err := json.Marshal(domain.Event{
		Envelope: domain.Envelope{ID: "evt_01ARZ3NDEKTSV4RRFFQ69G5FF1", SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		Type:     "job.completed",
		Shard:    0,
		Data:     map[string]any{},
	})
	if err != nil {
		t.Fatal(err)
	}
	slots.streams["{ev:0}:stream"] = []redis.XMessage{
		{ID: "1-0", Values: map[string]any{"payload": string(rawEv)}},
	}

	dests := &countingDestinations{
		dests: []domain.WebhookDestination{
			{
				Envelope:   domain.Envelope{ID: "sub_01ARZ3NDEKTSV4RRFFQ69G5FF1", SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
				Endpoint:   "https://slow.example/hook",
				SecretRefs: []string{"sec_01ARZ3NDEKTSV4RRFFQ69G5FA1"},
				EventTypes: []string{"job.completed"},
			},
			{
				Envelope:   domain.Envelope{ID: "sub_01ARZ3NDEKTSV4RRFFQ69G5FF2", SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
				Endpoint:   "https://fast.example/hook",
				SecretRefs: []string{"sec_01ARZ3NDEKTSV4RRFFQ69G5FA1"},
				EventTypes: []string{"job.completed"},
			},
		},
	}

	slowStarted := make(chan struct{})
	slowRelease := make(chan struct{})
	fastDone := make(chan struct{})
	deliverer := stubDeliverer{fn: func(ctx context.Context, subID string, del webhook.Delivery, _ int) (webhook.Result, error) {
		if subID == "sub_01ARZ3NDEKTSV4RRFFQ69G5FF1" {
			close(slowStarted)
			select {
			case <-slowRelease:
			case <-ctx.Done():
				return webhook.Result{DeliveryID: del.ID, Err: ctx.Err()}, ctx.Err()
			}
			return webhook.Result{DeliveryID: del.ID, StatusCode: 200, OK: true}, nil
		}
		close(fastDone)
		return webhook.Result{DeliveryID: del.ID, StatusCode: 200, OK: true}, nil
	}}

	cfg := testRelayConfig(t)
	cfg.MaxConcurrentDeliveries = 4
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

	// Prove slow subscriber is actively in-flight before asserting fast subscriber completes.
	select {
	case <-slowStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for slow subscriber delivery to start")
	}

	// Fast subscriber must complete while slow subscriber is still blocked.
	select {
	case <-fastDone:
	case <-time.After(5 * time.Second):
		t.Fatal("fast subscriber was head-of-line blocked by slow subscriber")
	}

	// Stream entry must NOT be acked before slow subscriber finishes.
	slots.mu.Lock()
	ackedEarly := len(slots.acked["{ev:0}:stream"])
	slots.mu.Unlock()
	if ackedEarly != 0 {
		t.Fatalf("XAck called before all matching destinations completed: %d", ackedEarly)
	}

	close(slowRelease)
	if err := <-done; err != nil {
		t.Fatalf("ConsumeShard: %v", err)
	}
	slots.mu.Lock()
	acked := len(slots.acked["{ev:0}:stream"])
	slots.mu.Unlock()
	if acked != 1 {
		t.Fatalf("acked=%d, want 1 after all destinations complete", acked)
	}
}

func TestWorkerFanOutBoundsConcurrencyAndSkipsXAckOnDLQError(t *testing.T) {
	now := time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)
	slots := newMemStreamStore()
	outbox := &memOutbox{streams: slots, events: map[int64][]domain.Event{}}
	rawEv, err := json.Marshal(domain.Event{
		Envelope: domain.Envelope{ID: "evt_01ARZ3NDEKTSV4RRFFQ69G5FF2", SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		Type:     "job.completed",
		Shard:    0,
		Data:     map[string]any{},
	})
	if err != nil {
		t.Fatal(err)
	}
	slots.streams["{ev:0}:stream"] = []redis.XMessage{
		{ID: "2-0", Values: map[string]any{"payload": string(rawEv)}},
	}

	var destList []domain.WebhookDestination
	for i := 0; i < 6; i++ {
		destList = append(destList, domain.WebhookDestination{
			Envelope:   domain.Envelope{ID: fmt.Sprintf("sub_01ARZ3NDEKTSV4RRFFQ69G5FG%d", i), SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
			Endpoint:   fmt.Sprintf("https://sub-%d.example/hook", i),
			SecretRefs: []string{"sec_01ARZ3NDEKTSV4RRFFQ69G5FA1"},
			EventTypes: []string{"job.completed"},
		})
	}
	dests := &countingDestinations{dests: destList}

	var active atomic.Int32
	var peak atomic.Int32
	deliverer := stubDeliverer{fn: func(_ context.Context, subID string, del webhook.Delivery, _ int) (webhook.Result, error) {
		cur := active.Add(1)
		for {
			prev := peak.Load()
			if cur <= prev || peak.CompareAndSwap(prev, cur) {
				break
			}
		}
		time.Sleep(10 * time.Millisecond)
		active.Add(-1)
		if subID == destList[3].ID {
			return webhook.Result{DeliveryID: del.ID, StatusCode: 503, Retryable: true, Err: errors.New("503")}, errors.New("dlq write failed")
		}
		return webhook.Result{DeliveryID: del.ID, StatusCode: 200, OK: true}, nil
	}}

	cfg := testRelayConfig(t)
	cfg.MaxConcurrentDeliveries = 2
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

	if _, err := w.ConsumeShard(context.Background(), 0); err == nil {
		t.Fatal("expected ConsumeShard to fail when one destination has a DLQ write error")
	}
	if gotPeak := peak.Load(); gotPeak > 2 {
		t.Fatalf("peak concurrent deliveries=%d, want <= 2", gotPeak)
	}
	slots.mu.Lock()
	acked := len(slots.acked["{ev:0}:stream"])
	slots.mu.Unlock()
	if acked != 0 {
		t.Fatalf("XAck must not be called when any destination fails DLQ write, got %d acks", acked)
	}
}
