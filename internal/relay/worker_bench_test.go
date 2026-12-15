package relay

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/webhook"
)

type benchDestinations struct {
	dests    []json.RawMessage
	rev      atomic.Int64
	scanRPCs atomic.Int64
	revRPCs  atomic.Int64
}

func (d *benchDestinations) Scan(_ context.Context, _ domain.EntityKind, cursor string, limit int) ([]json.RawMessage, string, error) {
	// Emulate ZRangeArgs + per-item HMGet or pipelined HMGet count via scan calls.
	d.scanRPCs.Add(1)
	start := 0
	if cursor != "" {
		for i, raw := range d.dests {
			var env struct {
				ID string `json:"id"`
			}
			_ = json.Unmarshal(raw, &env)
			if env.ID > cursor {
				start = i
				break
			}
		}
	}
	end := min(start+limit, len(d.dests))
	next := ""
	if end < len(d.dests) {
		var env struct {
			ID string `json:"id"`
		}
		_ = json.Unmarshal(d.dests[end-1], &env)
		next = env.ID
	}
	return d.dests[start:end], next, nil
}

func (d *benchDestinations) KindRevision(_ context.Context, _ domain.EntityKind) (int64, error) {
	d.revRPCs.Add(1)
	return d.rev.Load(), nil
}

func BenchmarkConsumeShard32MessageBatch(b *testing.B) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	const destCount = 100
	dests := &benchDestinations{dests: make([]json.RawMessage, 0, destCount)}
	dests.rev.Store(1)
	for i := range destCount {
		raw, err := json.Marshal(domain.WebhookDestination{
			Envelope:   domain.Envelope{ID: fmt.Sprintf("sub_%026d", i), SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
			Endpoint:   fmt.Sprintf("https://hooks.example/%d", i),
			SecretRefs: []string{"sec_01ARZ3NDEKTSV4RRFFQ69G5FA1"},
			EventTypes: []string{"job.failed"},
		})
		if err != nil {
			b.Fatal(err)
		}
		dests.dests = append(dests.dests, raw)
	}

	rawEv, err := json.Marshal(domain.Event{
		Envelope: domain.Envelope{ID: "evt_01ARZ3NDEKTSV4RRFFQ69G5FB1", SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		Type:     "job.completed", // non-matching so benchmark isolates destination lookup overhead
		Shard:    0,
		Data:     map[string]any{},
	})
	if err != nil {
		b.Fatal(err)
	}

	const batchSize = 32
	batchMsgs := make([]redis.XMessage, batchSize)
	for i := range batchSize {
		batchMsgs[i] = redis.XMessage{
			ID:     "1700000000000-" + strconv.Itoa(i+1),
			Values: map[string]any{"payload": string(rawEv)},
		}
	}

	streams := newMemStreamStore()
	streamKey, err := redisstore.OutboxStreamKey(0)
	if err != nil {
		b.Fatal(err)
	}

	fc, err := LoadFileConfig("../../configs/relay.json")
	if err != nil {
		b.Fatalf("LoadFileConfig: %v", err)
	}
	cfg, err := fc.RuntimeConfig("bench-consumer")
	if err != nil {
		b.Fatalf("RuntimeConfig: %v", err)
	}
	cfg.Shards = []int{0}
	cfg.StreamReadBatchSize = batchSize
	cfg.DestinationScanPageLimit = 100
	w, err := NewWorker(cfg, Dependencies{
		Slots:        streams,
		Outbox:       &memOutbox{streams: streams, events: map[int64][]domain.Event{}},
		Destinations: dests,
		Deliverer: stubDeliverer{fn: func(_ context.Context, _ string, del webhook.Delivery, _ int) (webhook.Result, error) {
			return webhook.Result{DeliveryID: del.ID, StatusCode: 200, OK: true}, nil
		}},
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		b.Fatal(err)
	}
	ctx := context.Background()
	if err := w.EnsureGroups(ctx); err != nil {
		b.Fatal(err)
	}

	// Warm up one batch so steady-state cache behavior is measured.
	streams.mu.Lock()
	streams.streams[streamKey] = append([]redis.XMessage(nil), batchMsgs...)
	streams.mu.Unlock()
	if _, err := w.ConsumeShard(ctx, 0); err != nil {
		b.Fatal(err)
	}

	dests.scanRPCs.Store(0)
	dests.revRPCs.Store(0)
	b.ResetTimer()
	for range b.N {
		streams.mu.Lock()
		streams.streams[streamKey] = append([]redis.XMessage(nil), batchMsgs...)
		streams.pending[streamKey] = nil
		streams.acked[streamKey] = nil
		streams.mu.Unlock()

		n, err := w.ConsumeShard(ctx, 0)
		if err != nil || n != batchSize {
			b.Fatalf("n=%d err=%v", n, err)
		}
	}
	b.StopTimer()
	b.ReportMetric(float64(dests.scanRPCs.Load())/float64(b.N), "scan_calls/batch")
	b.ReportMetric(float64(dests.revRPCs.Load())/float64(b.N), "rev_hgets/batch")
}
