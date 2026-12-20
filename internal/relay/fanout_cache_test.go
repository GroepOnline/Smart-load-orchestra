package relay

import (
	"context"
	"encoding/json"
	"errors"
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
		"retry_initial_zero":        func(c *FileConfig) { c.RetryInitialBackoffMS = 0 },
		"retry_max_zero":            func(c *FileConfig) { c.RetryMaxBackoffMS = 0 },
		"retry_max_lt_initial":      func(c *FileConfig) { c.RetryInitialBackoffMS = 500; c.RetryMaxBackoffMS = 200 },
		"retry_after_zero":          func(c *FileConfig) { c.RetryMaxRetryAfterMS = 0 },
		"dest_cache_ttl_zero":       func(c *FileConfig) { c.DestinationCacheTTLMS = 0 },
		"max_concurrent_zero":       func(c *FileConfig) { c.MaxConcurrentDeliveries = 0 },
		"stream_max_len_zero":       func(c *FileConfig) { c.StreamMaxLen = 0 },
		"budget_exceeds_shutdown":   func(c *FileConfig) { c.WorkerShutdownTimeoutMS = 5000 },
		"budget_exceeds_claim_idle": func(c *FileConfig) { c.StreamClaimMinIdleMS = 6000 },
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
		"retry_initial_zero": func(c *Config) { c.RetryInitialBackoff = 0 },
		"retry_max_zero":     func(c *Config) { c.RetryMaxBackoff = 0 },
		"retry_max_lt_initial": func(c *Config) {
			c.RetryInitialBackoff = 500 * time.Millisecond
			c.RetryMaxBackoff = 200 * time.Millisecond
		},
		"retry_after_zero":          func(c *Config) { c.RetryMaxRetryAfter = 0 },
		"dest_cache_ttl_zero":       func(c *Config) { c.DestinationCacheTTL = 0 },
		"max_concurrent_zero":       func(c *Config) { c.MaxConcurrentDeliveries = 0 },
		"stream_max_len_zero":       func(c *Config) { c.StreamMaxLen = 0 },
		"budget_exceeds_shutdown":   func(c *Config) { c.WorkerShutdownTimeout = 5 * time.Second },
		"budget_exceeds_claim_idle": func(c *Config) { c.StreamClaimMinIdle = 6 * time.Second },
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

	cache := newDestinationCache(5*time.Second, func(ctx context.Context) ([]domain.WebhookDestination, error) {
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
	<-dests.started
	time.Sleep(15 * time.Millisecond)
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

	slowRelease := make(chan struct{})
	fastDone := make(chan struct{})
	deliverer := stubDeliverer{fn: func(ctx context.Context, subID string, del webhook.Delivery, _ int) (webhook.Result, error) {
		if subID == "sub_01ARZ3NDEKTSV4RRFFQ69G5FF1" {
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

	// Fast subscriber must complete while slow subscriber is still blocked.
	select {
	case <-fastDone:
	case <-time.After(500 * time.Millisecond):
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

func BenchmarkDestinationResolution(b *testing.B) {
	now := time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)
	var destList []domain.WebhookDestination
	for i := 0; i < 20; i++ {
		destList = append(destList, domain.WebhookDestination{
			Envelope:   domain.Envelope{ID: fmt.Sprintf("sub_%02d", i), SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
			Endpoint:   fmt.Sprintf("https://dest-%d.example/hook", i),
			SecretRefs: []string{"sec_01"},
			EventTypes: []string{"job.completed"},
		})
	}
	ctx := context.Background()

	b.Run("UncachedScanPerMessage", func(b *testing.B) {
		store := &countingDestinations{dests: destList}
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			raws, _, err := store.Scan(ctx, domain.KindWebhookDestination, "", 100)
			if err != nil {
				b.Fatal(err)
			}
			for _, raw := range raws {
				var d domain.WebhookDestination
				if err := json.Unmarshal(raw, &d); err != nil {
					b.Fatal(err)
				}
			}
		}
		b.ReportMetric(float64(store.scans.Load())/float64(b.N), "scans/op")
	})

	b.Run("CachedTTL", func(b *testing.B) {
		store := &countingDestinations{dests: destList}
		cache := newDestinationCache(5*time.Second, func(ctx context.Context) ([]domain.WebhookDestination, error) {
			raws, _, err := store.Scan(ctx, domain.KindWebhookDestination, "", 100)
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
		}, nil)
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if _, err := cache.Get(ctx); err != nil {
				b.Fatal(err)
			}
		}
		b.ReportMetric(float64(store.scans.Load())/float64(b.N), "scans/op")
	})
}

func BenchmarkFanOutWithSlowSubscriber(b *testing.B) {
	now := time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)
	ev := domain.Event{
		Envelope: domain.Envelope{ID: "evt_bench_1", SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		Type:     "job.completed",
		Shard:    0,
		Data:     map[string]any{},
	}
	rawEv, err := json.Marshal(ev)
	if err != nil {
		b.Fatal(err)
	}
	dests := []domain.WebhookDestination{
		{Envelope: domain.Envelope{ID: "sub_slow"}, Endpoint: "https://slow.example/hook", EventTypes: []string{"job.completed"}},
		{Envelope: domain.Envelope{ID: "sub_fast_1"}, Endpoint: "https://fast1.example/hook", EventTypes: []string{"job.completed"}},
		{Envelope: domain.Envelope{ID: "sub_fast_2"}, Endpoint: "https://fast2.example/hook", EventTypes: []string{"job.completed"}},
		{Envelope: domain.Envelope{ID: "sub_fast_3"}, Endpoint: "https://fast3.example/hook", EventTypes: []string{"job.completed"}},
	}
	const slowDelay = 5 * time.Millisecond
	deliver := func(subID string) {
		if subID == "sub_slow" {
			time.Sleep(slowDelay)
		}
	}

	b.Run("Sequential", func(b *testing.B) {
		var fastLatencyTotal time.Duration
		for i := 0; i < b.N; i++ {
			start := time.Now()
			for _, d := range dests {
				if !slices.Contains(d.EventTypes, ev.Type) {
					continue
				}
				deliver(d.ID)
				if d.ID == "sub_fast_1" {
					fastLatencyTotal += time.Since(start)
				}
			}
		}
		b.ReportMetric(float64(fastLatencyTotal.Microseconds())/float64(b.N), "fast_us/op")
	})

	b.Run("BoundedConcurrent", func(b *testing.B) {
		var fastLatencyTotal atomic.Int64
		var iterStart atomic.Int64
		slots := newMemStreamStore()
		outbox := &memOutbox{streams: slots, events: map[int64][]domain.Event{}}
		fc, err := LoadFileConfig("../../configs/relay.json")
		if err != nil {
			b.Fatal(err)
		}
		cfg, err := fc.RuntimeConfig("relay-bench")
		if err != nil {
			b.Fatal(err)
		}
		cfg.Shards = []int{0}
		w, err := NewWorker(cfg, Dependencies{
			Slots:        slots,
			Outbox:       outbox,
			Destinations: &countingDestinations{dests: dests},
			Deliverer: stubDeliverer{fn: func(_ context.Context, subID string, del webhook.Delivery, _ int) (webhook.Result, error) {
				deliver(subID)
				if subID == "sub_fast_1" {
					fastLatencyTotal.Add(time.Since(time.Unix(0, iterStart.Load())).Microseconds())
				}
				return webhook.Result{DeliveryID: del.ID, StatusCode: 200, OK: true}, nil
			}},
			Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		})
		if err != nil {
			b.Fatal(err)
		}
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			iterStart.Store(time.Now().UnixNano())
			if err := w.deliverFanOut(context.Background(), ev, string(rawEv), dests); err != nil {
				b.Fatal(err)
			}
		}
		b.ReportMetric(float64(fastLatencyTotal.Load())/float64(b.N), "fast_us/op")
	})
}
