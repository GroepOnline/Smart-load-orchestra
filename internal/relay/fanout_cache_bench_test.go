package relay

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/webhook"
)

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
		cache := newDestinationCache(5*time.Second, 5*time.Second, func(ctx context.Context) ([]domain.WebhookDestination, error) {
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
