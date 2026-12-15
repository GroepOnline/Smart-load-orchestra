package relay

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/webhook"
)

type countingDestinationStore struct {
	raws  []json.RawMessage
	scans atomic.Int64
}

func (s *countingDestinationStore) Scan(_ context.Context, _ domain.EntityKind, _ string, _ int) ([]json.RawMessage, string, error) {
	s.scans.Add(1)
	return s.raws, "", nil
}

func BenchmarkRelayConsume32Messages(b *testing.B) {
	const (
		batchSize        = 32
		destinationCount = 20
	)
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	rawDests := make([]json.RawMessage, 0, destinationCount)
	for i := 0; i < destinationCount; i++ {
		raw, err := json.Marshal(domain.WebhookDestination{
			Envelope: domain.Envelope{
				ID:            fmt.Sprintf("sub_01ARZ3NDEKTSV4RRFFQ69G%04d", i),
				SchemaVersion: domain.SchemaV1,
				Revision:      1,
				CreatedAt:     now,
				UpdatedAt:     now,
			},
			Endpoint:   fmt.Sprintf("https://dest-%d.example/hook", i),
			SecretRefs: []string{"sec_01ARZ3NDEKTSV4RRFFQ69G5FA1"},
			EventTypes: []string{"job.completed"},
		})
		if err != nil {
			b.Fatal(err)
		}
		rawDests = append(rawDests, raw)
	}
	rawEv, err := json.Marshal(domain.Event{
		Envelope: domain.Envelope{ID: "evt_01ARZ3NDEKTSV4RRFFQ69G5FA1", SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		Type:     "job.completed",
		Shard:    0,
		Data:     map[string]any{"job_id": "job_bench"},
	})
	if err != nil {
		b.Fatal(err)
	}
	msgs := make([]redis.XMessage, batchSize)
	for i := range msgs {
		msgs[i] = redis.XMessage{
			ID:     fmt.Sprintf("1700000000000-%d", i+1),
			Values: map[string]any{"payload": string(rawEv)},
		}
	}

	fc, err := LoadFileConfig("../../configs/relay.json")
	if err != nil {
		b.Fatal(err)
	}
	cfg, err := fc.RuntimeConfig("relay-bench-1")
	if err != nil {
		b.Fatal(err)
	}
	cfg.Shards = []int{0}

	slots := newMemStreamStore()
	destStore := &countingDestinationStore{raws: rawDests}
	w, err := NewWorker(cfg, Dependencies{
		Slots:        slots,
		Outbox:       &memOutbox{streams: slots, events: map[int64][]domain.Event{}},
		Destinations: destStore,
		Deliverer: stubDeliverer{fn: func(_ context.Context, _ string, del webhook.Delivery, _ int) (webhook.Result, error) {
			return webhook.Result{DeliveryID: del.ID, StatusCode: 200, OK: true}, nil
		}},
		Clock:  newFakeClock(now),
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		b.Fatal(err)
	}
	ctx := context.Background()
	if err := w.EnsureGroups(ctx); err != nil {
		b.Fatal(err)
	}

	// Warm up one batch so steady-state cache behavior is measured cleanly.
	slots.streams["{ev:0}:stream"] = append([]redis.XMessage(nil), msgs...)
	if n, err := w.ConsumeShard(ctx, 0); err != nil || n != batchSize {
		b.Fatalf("warmup ConsumeShard n=%d err=%v", n, err)
	}

	destStore.scans.Store(0)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		slots.mu.Lock()
		slots.streams["{ev:0}:stream"] = append([]redis.XMessage(nil), msgs...)
		slots.pending["{ev:0}:stream"] = nil
		slots.acked["{ev:0}:stream"] = nil
		slots.mu.Unlock()

		n, err := w.ConsumeShard(ctx, 0)
		if err != nil || n != batchSize {
			b.Fatalf("ConsumeShard n=%d err=%v", n, err)
		}
	}
	b.StopTimer()
	b.ReportMetric(float64(destStore.scans.Load())/float64(b.N), "dest_scans/batch")
}
