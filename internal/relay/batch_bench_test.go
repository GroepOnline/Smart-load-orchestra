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

func buildMixedBatchMessages(b *testing.B, count, slowEvery int) []redis.XMessage {
	b.Helper()
	now := time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)
	msgs := make([]redis.XMessage, 0, count)
	for i := range count {
		evType := "job.healthy"
		if i%slowEvery == 0 {
			evType = "job.slow"
		}
		raw, err := json.Marshal(domain.Event{
			Envelope: domain.Envelope{
				ID:            fmt.Sprintf("evt_bench_%02d", i),
				SchemaVersion: domain.SchemaV1,
				Revision:      1,
				CreatedAt:     now,
				UpdatedAt:     now,
			},
			Type:  evType,
			Shard: 0,
			Data:  map[string]any{},
		})
		if err != nil {
			b.Fatal(err)
		}
		msgs = append(msgs, redis.XMessage{
			ID:     fmt.Sprintf("%d-0", i+1),
			Values: map[string]any{"payload": string(raw)},
		})
	}
	return msgs
}

// BenchmarkMixedBatchConsume compares serial batch processing (1 message at a
// time) against bounded concurrent batch processing with per-destination caps
// on a 32-message batch containing slow and healthy destinations.
func BenchmarkMixedBatchConsume(b *testing.B) {
	const (
		batchSize    = 32
		slowEvery    = 8 // 4 slow messages, 28 healthy messages
		slowDelay    = 4 * time.Millisecond
		healthyDelay = 200 * time.Microsecond
	)
	now := time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)
	baseMsgs := buildMixedBatchMessages(b, batchSize, slowEvery)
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

	runBench := func(b *testing.B, shardConc, perDestConc int) {
		fc, err := LoadFileConfig("../../configs/relay.json")
		if err != nil {
			b.Fatal(err)
		}
		cfg, err := fc.RuntimeConfig("relay-bench")
		if err != nil {
			b.Fatal(err)
		}
		cfg.Shards = []int{0}
		cfg.MaxConcurrentShardMessages = shardConc
		cfg.MaxConcurrentDeliveriesPerDestination = perDestConc

		var healthyMaxLatencyUS atomic.Int64
		var batchStartNS atomic.Int64
		slots := newMemStreamStore()
		outbox := &memOutbox{streams: slots, events: map[int64][]domain.Event{}}
		w, err := NewWorker(cfg, Dependencies{
			Slots:        slots,
			Outbox:       outbox,
			Destinations: dests,
			Deliverer: stubDeliverer{fn: func(_ context.Context, subID string, del webhook.Delivery, _ int) (webhook.Result, error) {
				if subID == "sub_slow" {
					time.Sleep(slowDelay)
				} else {
					time.Sleep(healthyDelay)
					elapsedUS := time.Since(time.Unix(0, batchStartNS.Load())).Microseconds()
					for {
						prev := healthyMaxLatencyUS.Load()
						if elapsedUS <= prev || healthyMaxLatencyUS.CompareAndSwap(prev, elapsedUS) {
							break
						}
					}
				}
				return webhook.Result{DeliveryID: del.ID, StatusCode: 200, OK: true}, nil
			}},
			Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		})
		if err != nil {
			b.Fatal(err)
		}

		ctx := context.Background()
		var totalHealthyMaxUS int64
		b.ResetTimer()
		for range b.N {
			slots.mu.Lock()
			slots.streams["{ev:0}:stream"] = append([]redis.XMessage(nil), baseMsgs...)
			slots.acked["{ev:0}:stream"] = slots.acked["{ev:0}:stream"][:0]
			slots.mu.Unlock()
			healthyMaxLatencyUS.Store(0)
			batchStartNS.Store(time.Now().UnixNano())
			if _, err := w.ConsumeShard(ctx, 0); err != nil {
				b.Fatal(err)
			}
			totalHealthyMaxUS += healthyMaxLatencyUS.Load()
		}
		b.ReportMetric(float64(totalHealthyMaxUS)/float64(b.N), "healthy_tail_us/op")
	}

	b.Run("SerialBatch_1", func(b *testing.B) {
		runBench(b, 1, 1)
	})
	b.Run("ConcurrentBatch_8_PerDest_2", func(b *testing.B) {
		runBench(b, 8, 2)
	})
}
