package relay

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/valkeyboot"
	"github.com/GroepOnline/Smart-load-orchestra/internal/webhook"
)

func TestMatchingDestinationsWildcardAndRawTypeParity(t *testing.T) {
	destinations := []domain.WebhookDestination{
		{Envelope: domain.Envelope{ID: "sub_canonical"}, EventTypes: []string{"spoor.device.new"}},
		{Envelope: domain.Envelope{ID: "sub_raw"}, EventTypes: []string{"device.new"}},
		{Envelope: domain.Envelope{ID: "sub_source_wildcard"}, EventTypes: []string{"spoor.*"}},
		{Envelope: domain.Envelope{ID: "sub_global_wildcard"}, EventTypes: []string{"*"}},
		{Envelope: domain.Envelope{ID: "sub_other"}, EventTypes: []string{"job.completed", "job.*"}},
	}

	spoorEv := domain.Event{
		Type: "spoor.device.new",
		Data: map[string]any{
			"source": "spoor",
			"type":   "device.new",
		},
	}
	matched := matchingDestinations(destinations, spoorEv)
	gotIDs := make(map[string]bool, len(matched))
	for _, d := range matched {
		gotIDs[d.ID] = true
	}
	for _, want := range []string{"sub_canonical", "sub_raw", "sub_source_wildcard", "sub_global_wildcard"} {
		if !gotIDs[want] {
			t.Fatalf("expected destination %q to match spoor event, matched=%v", want, gotIDs)
		}
	}
	if gotIDs["sub_other"] {
		t.Fatalf("unexpected match for sub_other: %v", gotIDs)
	}

	jobEv := domain.Event{
		Type: "job.completed",
		Data: map[string]any{"job_id": "job_123"},
	}
	jobMatched := matchingDestinations(destinations, jobEv)
	jobIDs := make(map[string]bool, len(jobMatched))
	for _, d := range jobMatched {
		jobIDs[d.ID] = true
	}
	if !jobIDs["sub_other"] || !jobIDs["sub_global_wildcard"] || len(jobIDs) != 2 {
		t.Fatalf("unexpected matches for job.completed: %v", jobIDs)
	}
}

type ingestBridgeOutbox struct {
	mu      sync.Mutex
	pending map[int64][]domain.Event
	streams *memStreamStore
}

func (o *ingestBridgeOutbox) Append(_ context.Context, event domain.Event) error {
	if err := event.Validate(); err != nil {
		return err
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	o.pending[event.Shard] = append(o.pending[event.Shard], event)
	return nil
}

func (o *ingestBridgeOutbox) Pending(_ context.Context, shard int64, _ string, limit int) ([]domain.Event, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	evs := o.pending[shard]
	if len(evs) > limit {
		evs = evs[:limit]
	}
	out := make([]domain.Event, len(evs))
	copy(out, evs)
	return out, nil
}

func (o *ingestBridgeOutbox) Ack(_ context.Context, _ []string) error { return nil }

func (o *ingestBridgeOutbox) BridgeToStream(_ context.Context, shard int, events []domain.Event, _ int64) (int64, error) {
	streamKey, err := redisstore.OutboxStreamKey(shard)
	if err != nil {
		return 0, err
	}
	o.mu.Lock()
	delete(o.pending, int64(shard))
	o.mu.Unlock()

	o.streams.mu.Lock()
	defer o.streams.mu.Unlock()
	for _, ev := range events {
		raw, err := json.Marshal(ev)
		if err != nil {
			return 0, err
		}
		o.streams.nextID++
		o.streams.streams[streamKey] = append(o.streams.streams[streamKey], redis.XMessage{
			ID:     "1-0",
			Values: map[string]any{"event_id": ev.ID, "type": ev.Type, "payload": string(raw)},
		})
	}
	return int64(len(events)), nil
}

type staticDestStore struct {
	dests []domain.WebhookDestination
}

func (s staticDestStore) Scan(_ context.Context, _ domain.EntityKind, _ string, _ int) ([]json.RawMessage, string, error) {
	out := make([]json.RawMessage, 0, len(s.dests))
	for _, d := range s.dests {
		raw, err := json.Marshal(d)
		if err != nil {
			return nil, "", err
		}
		out = append(out, raw)
	}
	return out, "", nil
}

type recordingDeliverer struct {
	mu     sync.Mutex
	subIDs []string
	events []string
}

func (r *recordingDeliverer) DeliverWithRetries(_ context.Context, subID string, del webhook.Delivery, _ int) (webhook.Result, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.subIDs = append(r.subIDs, subID)
	r.events = append(r.events, del.EventType)
	return webhook.Result{DeliveryID: del.ID, OK: true, StatusCode: http.StatusOK}, nil
}

func TestWorkerDeliversIngestedSpoorEventToWildcardAndExactDestinations(t *testing.T) {
	fixedNow := time.Date(2026, 12, 29, 10, 0, 0, 0, time.UTC)
	streams := newMemStreamStore()
	outbox := &ingestBridgeOutbox{
		pending: make(map[int64][]domain.Event),
		streams: streams,
	}

	ingestHandler, err := webhook.NewIngestHandler(webhook.IngestConfig{
		Outbox:          outbox,
		EventShardCount: 4,
		BearerTokens:    []string{"spoor-token"},
		MaxBodyBytes:    16 * 1024,
		Now:             func() time.Time { return fixedNow },
	})
	if err != nil {
		t.Fatalf("NewIngestHandler: %v", err)
	}

	body := []byte(`{"schema_version":"1","source":"spoor","type":"device.new","subject":"aa:bb:cc:dd:ee:01"}`)
	req := httptest.NewRequest(http.MethodPost, "/v1/telemetry/events/ingest", bytes.NewReader(body))
	req.Header.Set("Authorization", "Bearer spoor-token")
	req.Header.Set(webhook.HeaderSpoorEventVersion, "1")
	rec := httptest.NewRecorder()
	ingestHandler.ServeHTTP(rec, req)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("ingest status = %d, want 202; body=%s", rec.Code, rec.Body.String())
	}
	var ingested webhook.IngestResult
	if err := json.Unmarshal(rec.Body.Bytes(), &ingested); err != nil {
		t.Fatalf("unmarshal ingest result: %v", err)
	}

	deliverer := &recordingDeliverer{}
	cfg := Config{
		EventShardCount:                       4,
		StreamGroup:                           "chef-relay",
		ConsumerName:                          "relay-test-1",
		OutboxPollInterval:                    10 * time.Millisecond,
		OutboxBatchSize:                       16,
		StreamReadBlock:                       10 * time.Millisecond,
		StreamReadBatchSize:                   16,
		StreamClaimMinIdle:                    10 * time.Second,
		StreamClaimInterval:                   time.Second,
		StreamClaimBatchSize:                  16,
		MaxDeliveryAttempts:                   3,
		WebhookDeliveryTimeout:                time.Second,
		RetryInitialBackoff:                   100 * time.Millisecond,
		RetryMaxBackoff:                       500 * time.Millisecond,
		RetryMaxRetryAfter:                    time.Second,
		DestinationScanPageLimit:              100,
		DestinationCacheTTL:                   time.Second,
		MaxConcurrentDeliveries:               4,
		MaxConcurrentDeliveriesPerDestination: 2,
		MaxConcurrentShardMessages:            4,
		StreamMaxLen:                          100,
		SecretMaxBytes:                        1024,
		WebhookSecretBinding:                  "webhook",
		HTTPReadHeaderTimeout:                 time.Second,
		HTTPShutdownTimeout:                   time.Second,
		WorkerShutdownTimeout:                 10 * time.Second,
		WritePin:                              redisstore.Pin{Local: 1, Timeout: time.Second},
		ValkeyCluster: valkeyboot.ClusterRetryConfig{
			StateReloadInterval: 5 * time.Second,
			MaxRedirects:        3,
			MinRetryBackoff:     10 * time.Millisecond,
			MaxRetryBackoff:     250 * time.Millisecond,
		},
	}
	worker, err := NewWorker(cfg, Dependencies{
		Slots:  streams,
		Outbox: outbox,
		Destinations: staticDestStore{dests: []domain.WebhookDestination{
			{Envelope: domain.Envelope{ID: "sub_exact"}, Endpoint: "https://a.example/hook", EventTypes: []string{"spoor.device.new"}},
			{Envelope: domain.Envelope{ID: "sub_raw"}, Endpoint: "https://b.example/hook", EventTypes: []string{"device.new"}},
			{Envelope: domain.Envelope{ID: "sub_source"}, Endpoint: "https://c.example/hook", EventTypes: []string{"spoor.*"}},
			{Envelope: domain.Envelope{ID: "sub_all"}, Endpoint: "https://d.example/hook", EventTypes: []string{"*"}},
			{Envelope: domain.Envelope{ID: "sub_ignored"}, Endpoint: "https://e.example/hook", EventTypes: []string{"job.completed"}},
		}},
		Deliverer: deliverer,
	})
	if err != nil {
		t.Fatalf("NewWorker: %v", err)
	}

	ctx := context.Background()
	shard := int(ingested.Shard)
	bridged, err := worker.BridgeShard(ctx, shard)
	if err != nil || bridged != 1 {
		t.Fatalf("BridgeShard(%d) = (%d, %v), want (1, nil)", shard, bridged, err)
	}
	consumed, err := worker.ConsumeShard(ctx, shard)
	if err != nil || consumed != 1 {
		t.Fatalf("ConsumeShard(%d) = (%d, %v), want (1, nil)", shard, consumed, err)
	}

	deliverer.mu.Lock()
	gotSubs := make(map[string]bool, len(deliverer.subIDs))
	for _, id := range deliverer.subIDs {
		gotSubs[id] = true
	}
	deliverer.mu.Unlock()

	for _, want := range []string{"sub_exact", "sub_raw", "sub_source", "sub_all"} {
		if !gotSubs[want] {
			t.Fatalf("expected delivery to %q, got %v", want, gotSubs)
		}
	}
	if gotSubs["sub_ignored"] {
		t.Fatalf("unexpected delivery to sub_ignored: %v", gotSubs)
	}
}
