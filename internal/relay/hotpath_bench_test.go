package relay

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/webhook"
)

func buildBenchDestinations(count int, now time.Time) []domain.WebhookDestination {
	dests := make([]domain.WebhookDestination, 0, count)
	for i := range count {
		var types []string
		switch {
		case i == 0:
			types = []string{"*"}
		case i%16 == 1:
			types = []string{"spoor.*"}
		case i%16 == 2:
			types = []string{"device.new", "spoor.device.updated"}
		case i%16 == 3:
			types = []string{"job.completed", "job.failed"}
		default:
			types = []string{fmt.Sprintf("service%d.event.%d", i%8, i)}
		}
		dests = append(dests, domain.WebhookDestination{
			ID:            fmt.Sprintf("sub_%03d", i),
			SchemaVersion: domain.SchemaV1,
			Revision:      1,
			CreatedAt:     now,
			UpdatedAt:     now,
			Endpoint:      fmt.Sprintf("https://dest-%03d.example/hook", i),
			SecretRefs:    []string{"sec_01"},
			EventTypes:    types,
		})
	}
	return dests
}

func BenchmarkDestinationCacheGetReadOnly(b *testing.B) {
	now := time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)
	dests := buildBenchDestinations(64, now)
	cache := newDestinationCache(time.Hour, 5*time.Second, func(_ context.Context) ([]domain.WebhookDestination, error) {
		return dests, nil
	}, func() time.Time { return now })
	ctx := context.Background()
	if _, err := cache.getReadOnly(ctx); err != nil {
		b.Fatal(err)
	}

	b.Run("Serial", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			got, err := cache.getReadOnly(ctx)
			if err != nil || len(got) != len(dests) {
				b.Fatalf("unexpected result: len=%d err=%v", len(got), err)
			}
		}
	})

	b.Run("Parallel", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				got, err := cache.getReadOnly(ctx)
				if err != nil || len(got) != len(dests) {
					b.Fatalf("unexpected result: len=%d err=%v", len(got), err)
				}
			}
		})
	})
}

func BenchmarkMatchingDestinations(b *testing.B) {
	now := time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)
	dests := buildBenchDestinations(64, now)

	cases := []struct {
		name string
		ev   domain.Event
	}{
		{
			name: "SpoorWildcardAndRaw",
			ev: domain.Event{
				ID:   "evt_1",
				Type: "spoor.device.new",
				Data: map[string]any{"source": "spoor", "type": "device.new"},
			},
		},
		{
			name: "ExactJobCompleted",
			ev: domain.Event{
				ID:   "evt_2",
				Type: "job.completed",
				Data: map[string]any{"job_id": "job_123"},
			},
		},
		{
			name: "MissExceptGlobal",
			ev: domain.Event{
				ID:   "evt_3",
				Type: "unmatched.event",
				Data: map[string]any{},
			},
		},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				matched := matchingDestinations(dests, tc.ev)
				if len(matched) == 0 {
					b.Fatal("expected at least global wildcard match")
				}
			}
		})
	}

	idx := buildDestinationIndex(dests)
	for _, tc := range cases {
		_, rawType := eventMatchMetadata(tc.ev.Type, tc.ev.Data)
		b.Run("Indexed_"+tc.name, func(b *testing.B) {
			var buf [16]int
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				matched := idx.matchIndicesParts(buf[:0], tc.ev.Type, rawType)
				if len(matched) == 0 {
					b.Fatal("expected at least global wildcard match")
				}
			}
		})
	}
}

func BenchmarkDeliveryScheduler(b *testing.B) {
	ctx := context.Background()

	b.Run("AcquireRelease_Serial", func(b *testing.B) {
		sched := newDeliveryScheduler(64, 16)
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			if err := sched.acquire(ctx, "sub_001"); err != nil {
				b.Fatal(err)
			}
			sched.release("sub_001")
		}
	})

	b.Run("AcquireRelease_Parallel", func(b *testing.B) {
		sched := newDeliveryScheduler(128, 64)
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				if err := sched.acquire(ctx, "sub_001"); err != nil {
					b.Fatal(err)
				}
				sched.release("sub_001")
			}
		})
	})

	b.Run("TryReserveReady_16", func(b *testing.B) {
		now := time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)
		base := buildBenchDestinations(16, now)
		sched := newDeliveryScheduler(64, 8)
		baseIndices := make([]int, len(base))
		for i := range base {
			baseIndices[i] = i
		}
		pending := make([]int, len(base))
		admitted := make([]int, 0, len(base))
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			copy(pending, baseIndices)
			got, rem, _ := sched.tryReserveReadyIndices(admitted, pending, base)
			if len(got) != len(base) || len(rem) != 0 {
				b.Fatalf("got=%d rem=%d", len(got), len(rem))
			}
			for _, idx := range got {
				sched.release(base[idx].ID)
			}
		}
	})
}

func newBenchWorker(b *testing.B, dests []domain.WebhookDestination, shardConc, globalConc, perDestConc int) (*Worker, *memStreamStore) {
	b.Helper()
	fc, err := LoadFileConfig("../../configs/relay.json")
	if err != nil {
		b.Fatal(err)
	}
	cfg, err := fc.RuntimeConfig("relay-hotpath-bench")
	if err != nil {
		b.Fatal(err)
	}
	cfg.Shards = []int{0}
	cfg.MaxConcurrentShardMessages = shardConc
	cfg.MaxConcurrentDeliveries = globalConc
	cfg.MaxConcurrentDeliveriesPerDestination = perDestConc
	cfg.DestinationCacheTTL = time.Hour

	slots := newMemStreamStore()
	outbox := &memOutbox{streams: slots, events: map[int64][]domain.Event{}}
	w, err := NewWorker(cfg, Dependencies{
		Slots:        slots,
		Outbox:       outbox,
		Destinations: &memDestinations{dests: dests},
		Deliverer: stubDeliverer{fn: func(_ context.Context, _ string, del webhook.Delivery, _ int) (webhook.Result, error) {
			return webhook.Result{DeliveryID: del.ID, StatusCode: 200, OK: true}, nil
		}},
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		b.Fatal(err)
	}
	return w, slots
}

func BenchmarkDeliverFanOutFast(b *testing.B) {
	now := time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)
	dests := buildBenchDestinations(64, now)
	ctx := context.Background()

	cases := []struct {
		name string
		ev   domain.Event
	}{
		{
			name: "Match1_GlobalOnly",
			ev: domain.Event{
				ID: "evt_1", SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now,
				Type: "unmatched.event", Shard: 0, Data: map[string]any{},
			},
		},
		{
			name: "Match5_ExactAndGlobal",
			ev: domain.Event{
				ID: "evt_5", SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now,
				Type: "job.completed", Shard: 0, Data: map[string]any{"job_id": "job_123"},
			},
		},
		{
			name: "Match9_SpoorWildcardAndRaw",
			ev: domain.Event{
				ID: "evt_9", SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now,
				Type: "spoor.device.new", Shard: 0, Data: map[string]any{"source": "spoor", "type": "device.new"},
			},
		},
	}

	snap := &destinationSnapshot{
		entries: dests,
		index:   buildDestinationIndex(dests),
	}
	for _, tc := range cases {
		raw, err := json.Marshal(tc.ev)
		if err != nil {
			b.Fatal(err)
		}
		_, rawType := eventMatchMetadata(tc.ev.Type, tc.ev.Data)
		w, _ := newBenchWorker(b, dests, 8, 64, 16)
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				if err := w.deliverFanOutSnapshot(ctx, tc.ev.ID, tc.ev.Type, rawType, raw, snap); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkProcessMessage(b *testing.B) {
	now := time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)
	dests := buildBenchDestinations(64, now)
	w, slots := newBenchWorker(b, dests, 8, 64, 16)
	ctx := context.Background()
	raw, err := json.Marshal(domain.Event{
		ID: "evt_proc_1", SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now,
		Type: "spoor.device.new", Shard: 0, Data: map[string]any{"source": "spoor", "type": "device.new"},
	})
	if err != nil {
		b.Fatal(err)
	}
	msg := redis.XMessage{
		ID:     "1-0",
		Values: map[string]any{"payload": string(raw)},
	}
	client, err := slots.Cmdable(ctx, "{ev:0}:stream")
	if err != nil {
		b.Fatal(err)
	}
	// Warm destination cache.
	if err := w.processMessage(ctx, client, "{ev:0}:stream", msg); err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		slots.mu.Lock()
		slots.acked["{ev:0}:stream"] = slots.acked["{ev:0}:stream"][:0]
		slots.mu.Unlock()
		if err := w.processMessage(ctx, client, "{ev:0}:stream", msg); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkProcessBatchFast(b *testing.B) {
	now := time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)
	dests := buildBenchDestinations(64, now)
	msgs := make([]redis.XMessage, 32)
	for i := range msgs {
		evType := "job.completed"
		if i%4 == 0 {
			evType = "spoor.device.new"
		}
		raw, err := json.Marshal(domain.Event{
			ID: fmt.Sprintf("evt_b_%02d", i), SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now,
			Type: evType, Shard: 0, Data: map[string]any{"type": "device.new"},
		})
		if err != nil {
			b.Fatal(err)
		}
		msgs[i] = redis.XMessage{
			ID:     fmt.Sprintf("%d-0", i+1),
			Values: map[string]any{"payload": string(raw)},
		}
	}
	ctx := context.Background()

	for _, conc := range []int{1, 8} {
		b.Run(fmt.Sprintf("Conc_%d", conc), func(b *testing.B) {
			w, slots := newBenchWorker(b, dests, conc, 64, 16)
			client, err := slots.Cmdable(ctx, "{ev:0}:stream")
			if err != nil {
				b.Fatal(err)
			}
			// Warm cache.
			if _, _, err := w.processBatch(ctx, ctx, client, "{ev:0}:stream", msgs[:1]); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				slots.mu.Lock()
				slots.acked["{ev:0}:stream"] = slots.acked["{ev:0}:stream"][:0]
				slots.mu.Unlock()
				n, _, err := w.processBatch(ctx, ctx, client, "{ev:0}:stream", msgs)
				if err != nil || n != len(msgs) {
					b.Fatalf("n=%d err=%v", n, err)
				}
			}
		})
	}
}

func BenchmarkMetricsRecordDelivery(b *testing.B) {
	subs := make([]string, 32)
	for i := range subs {
		subs[i] = fmt.Sprintf("sub_%03d", i)
	}

	b.Run("Serial", func(b *testing.B) {
		m := NewMetrics()
		for _, s := range subs {
			m.RecordDelivery(s, OutcomeOK)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := range b.N {
			m.RecordDelivery(subs[i%len(subs)], OutcomeOK)
		}
	})

	b.Run("Parallel", func(b *testing.B) {
		m := NewMetrics()
		for _, s := range subs {
			m.RecordDelivery(s, OutcomeOK)
		}
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			i := 0
			for pb.Next() {
				m.RecordDelivery(subs[i%len(subs)], OutcomeOK)
				i++
			}
		})
	})
}

func BenchmarkMetricsWritePrometheus(b *testing.B) {
	m := NewMetrics()
	lags := make(map[int]int64, 16)
	for i := range 16 {
		lags[i] = int64(i * 10)
	}
	depths := make(map[string]int64, 32)
	for i := range 32 {
		sub := fmt.Sprintf("sub_%03d", i)
		depths[sub] = int64(i)
		m.RecordDelivery(sub, OutcomeOK)
		m.RecordDelivery(sub, OutcomeRetryableDLQ)
	}
	lagFn := func(_ context.Context) (map[int]int64, error) { return lags, nil }
	dlqFn := func(_ context.Context) (map[string]int64, error) { return depths, nil }
	ctx := context.Background()
	var out strings.Builder

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		out.Reset()
		m.WritePrometheus(ctx, &out, lagFn, dlqFn)
	}
}
