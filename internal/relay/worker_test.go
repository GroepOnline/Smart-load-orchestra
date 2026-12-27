package relay

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/valkeyboot"
	"github.com/GroepOnline/Smart-load-orchestra/internal/webhook"
)

type memStreamStore struct {
	redisstore.SlotClientProvider
	mu       sync.Mutex
	groups   map[string]map[string]bool
	streams  map[string][]redis.XMessage
	pending  map[string][]redis.XMessage
	acked    map[string][]string
	dlqDepth map[string]int64
	nextID   int
}

func newMemStreamStore() *memStreamStore {
	return &memStreamStore{
		groups:   make(map[string]map[string]bool),
		streams:  make(map[string][]redis.XMessage),
		pending:  make(map[string][]redis.XMessage),
		acked:    make(map[string][]string),
		dlqDepth: make(map[string]int64),
	}
}

type memStreamCmdable struct {
	redis.Cmdable
	store *memStreamStore
}

func (s *memStreamStore) Cmdable(_ context.Context, _ string) (redis.Cmdable, error) {
	return &memStreamCmdable{store: s}, nil
}

type staticCmdableProvider struct {
	redisstore.SlotClientProvider
	cmd redis.Cmdable
}

func (p staticCmdableProvider) Cmdable(_ context.Context, _ string) (redis.Cmdable, error) {
	return p.cmd, nil
}

type reclaimCursorCmdable struct {
	redis.Cmdable
	mu      sync.Mutex
	starts  []string
	pending []redis.XMessage
}

func (c *reclaimCursorCmdable) XAutoClaim(_ context.Context, a *redis.XAutoClaimArgs) *redis.XAutoClaimCmd {
	cmd := redis.NewXAutoClaimCmd(context.Background())
	c.mu.Lock()
	defer c.mu.Unlock()
	c.starts = append(c.starts, a.Start)
	count := int(a.Count)
	if count < 1 {
		count = 1
	}
	n := min(count, len(c.pending))
	msgs := append([]redis.XMessage(nil), c.pending[:n]...)
	c.pending = c.pending[n:]
	next := "0-0"
	if len(c.pending) > 0 && len(msgs) > 0 {
		next = msgs[len(msgs)-1].ID
	}
	cmd.SetVal(msgs, next)
	return cmd
}

func (c *memStreamCmdable) XGroupCreateMkStream(_ context.Context, stream, group, _ string) *redis.StatusCmd {
	cmd := redis.NewStatusCmd(context.Background())
	c.store.mu.Lock()
	defer c.store.mu.Unlock()
	if c.store.groups[stream] == nil {
		c.store.groups[stream] = make(map[string]bool)
	}
	if c.store.groups[stream][group] {
		cmd.SetErr(errors.New("BUSYGROUP Consumer Group name already exists"))
		return cmd
	}
	c.store.groups[stream][group] = true
	cmd.SetVal("OK")
	return cmd
}

func (c *memStreamCmdable) XReadGroup(_ context.Context, a *redis.XReadGroupArgs) *redis.XStreamSliceCmd {
	cmd := redis.NewXStreamSliceCmd(context.Background())
	c.store.mu.Lock()
	defer c.store.mu.Unlock()
	stream := a.Streams[0]
	msgs := c.store.streams[stream]
	if len(msgs) == 0 {
		cmd.SetErr(redis.Nil)
		return cmd
	}
	c.store.streams[stream] = nil
	c.store.pending[stream] = append(c.store.pending[stream], msgs...)
	cmd.SetVal([]redis.XStream{{Stream: stream, Messages: msgs}})
	return cmd
}

func (c *memStreamCmdable) XAutoClaim(_ context.Context, a *redis.XAutoClaimArgs) *redis.XAutoClaimCmd {
	cmd := redis.NewXAutoClaimCmd(context.Background())
	c.store.mu.Lock()
	defer c.store.mu.Unlock()
	msgs := c.store.pending[a.Stream]
	if len(msgs) == 0 {
		cmd.SetVal(nil, "0-0")
		return cmd
	}
	c.store.pending[a.Stream] = nil
	cmd.SetVal(msgs, "0-0")
	return cmd
}

func (c *memStreamCmdable) XAck(_ context.Context, stream, _ string, ids ...string) *redis.IntCmd {
	cmd := redis.NewIntCmd(context.Background())
	c.store.mu.Lock()
	defer c.store.mu.Unlock()
	c.store.acked[stream] = append(c.store.acked[stream], ids...)
	cmd.SetVal(int64(len(ids)))
	return cmd
}

func (c *memStreamCmdable) XInfoGroups(ctx context.Context, stream string) *redis.XInfoGroupsCmd {
	cmd := redis.NewXInfoGroupsCmd(ctx, stream)
	c.store.mu.Lock()
	defer c.store.mu.Unlock()
	out := make([]redis.XInfoGroup, 0, len(c.store.groups[stream]))
	for name := range c.store.groups[stream] {
		out = append(out, redis.XInfoGroup{
			Name:    name,
			Pending: int64(len(c.store.pending[stream])),
			Lag:     int64(len(c.store.streams[stream])),
		})
	}
	cmd.SetVal(out)
	return cmd
}

func (c *memStreamCmdable) HLen(_ context.Context, key string) *redis.IntCmd {
	cmd := redis.NewIntCmd(context.Background())
	c.store.mu.Lock()
	defer c.store.mu.Unlock()
	cmd.SetVal(c.store.dlqDepth[key])
	return cmd
}

type memOutbox struct {
	mu      sync.Mutex
	streams *memStreamStore
	events  map[int64][]domain.Event
	bridged []string
}

func (o *memOutbox) Pending(_ context.Context, shard int64, _ string, limit int) ([]domain.Event, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	evs := o.events[shard]
	if len(evs) > limit {
		evs = evs[:limit]
	}
	return append([]domain.Event(nil), evs...), nil
}

func (o *memOutbox) BridgeToStream(_ context.Context, shard int, events []domain.Event, streamMaxLen int64) (int64, error) {
	if streamMaxLen < 1 {
		return 0, redisstore.ErrBadInput
	}
	if o.streams == nil {
		return 0, errors.New("memOutbox has no stream store")
	}
	streamKey, err := redisstore.OutboxStreamKey(shard)
	if err != nil {
		return 0, err
	}
	bridged := make([]domain.Event, 0, len(events))
	for _, event := range events {
		if event.Shard == int64(shard) {
			bridged = append(bridged, event)
		}
	}
	o.mu.Lock()
	for _, event := range bridged {
		o.bridged = append(o.bridged, event.ID)
		evs := o.events[int64(shard)]
		for i, candidate := range evs {
			if candidate.ID == event.ID {
				o.events[int64(shard)] = append(evs[:i], evs[i+1:]...)
				break
			}
		}
	}
	o.mu.Unlock()

	o.streams.mu.Lock()
	defer o.streams.mu.Unlock()
	for _, event := range bridged {
		raw, err := json.Marshal(event)
		if err != nil {
			return 0, err
		}
		o.streams.nextID++
		id := "1700000000000-" + strconv.Itoa(o.streams.nextID)
		o.streams.streams[streamKey] = append(o.streams.streams[streamKey], redis.XMessage{ID: id, Values: map[string]any{
			"event_id":   event.ID,
			"event_type": event.Type,
			"payload":    string(raw),
		}})
	}
	return int64(len(bridged)), nil
}

type memDestinations struct {
	dests []domain.WebhookDestination
}

func (d *memDestinations) Scan(_ context.Context, _ domain.EntityKind, _ string, _ int) ([]json.RawMessage, string, error) {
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

type stubDeliverer struct {
	fn func(ctx context.Context, subID string, del webhook.Delivery, maxAttempts int) (webhook.Result, error)
}

func (d stubDeliverer) DeliverWithRetries(ctx context.Context, subID string, del webhook.Delivery, maxAttempts int) (webhook.Result, error) {
	return d.fn(ctx, subID, del, maxAttempts)
}

func testRelayConfig(t *testing.T) Config {
	t.Helper()
	fc, err := LoadFileConfig("../../configs/relay.json")
	if err != nil {
		t.Fatalf("LoadFileConfig: %v", err)
	}
	cfg, err := fc.RuntimeConfig("relay-test-1")
	if err != nil {
		t.Fatalf("RuntimeConfig: %v", err)
	}
	cfg.Shards = []int{0}
	cfg.OutboxPollInterval = 5 * time.Millisecond
	cfg.StreamReadBlock = 5 * time.Millisecond
	cfg.StreamClaimInterval = 10 * time.Millisecond
	return cfg
}

func TestLoadFileConfigValidation(t *testing.T) {
	cfg := testRelayConfig(t)
	if err := cfg.Validate(); err != nil {
		t.Fatalf("valid config failed: %v", err)
	}
	dir := t.TempDir()
	badUnknown := filepath.Join(dir, "unknown.json")
	if err := os.WriteFile(badUnknown, []byte(`{"schema_version":1,"unknown":true}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadFileConfig(badUnknown); err == nil {
		t.Fatal("expected unknown field error")
	}
	badSchema := FileConfig{SchemaVersion: 2}
	if err := badSchema.Validate(); err == nil {
		t.Fatal("expected schema_version error")
	}
	validFC, err := LoadFileConfig("../../configs/relay.json")
	if err != nil {
		t.Fatal(err)
	}
	for name, mutate := range map[string]func(*FileConfig){
		"shards":          func(c *FileConfig) { c.EventShardCount = 0 },
		"group":           func(c *FileConfig) { c.StreamGroup = "" },
		"outbox":          func(c *FileConfig) { c.OutboxPollIntervalMS = 0 },
		"stream_read":     func(c *FileConfig) { c.StreamReadBlockMS = 0 },
		"stream_claim":    func(c *FileConfig) { c.StreamClaimMinIdleMS = 0 },
		"delivery":        func(c *FileConfig) { c.MaxDeliveryAttempts = 0 },
		"http_timeouts":   func(c *FileConfig) { c.HTTPReadHeaderTimeoutMS = 0 },
		"worker_shutdown": func(c *FileConfig) { c.WorkerShutdownTimeoutMS = 0 },
		"secret":          func(c *FileConfig) { c.SecretMaxBytes = 0 },
		"waitaof":         func(c *FileConfig) { c.WaitAOF.Local = 0 },
	} {
		fc := validFC
		mutate(&fc)
		if err := fc.Validate(); err == nil {
			t.Fatalf("mutation %s unexpectedly validated", name)
		}
	}
	if _, err := validFC.RuntimeConfig(""); err == nil {
		t.Fatal("expected error for empty consumer name")
	}
	for name, mutate := range map[string]func(*Config){
		"shards":            func(c *Config) { c.EventShardCount = 0 },
		"consumer":          func(c *Config) { c.ConsumerName = "" },
		"outbox":            func(c *Config) { c.OutboxBatchSize = 0 },
		"stream_read":       func(c *Config) { c.StreamReadBatchSize = 0 },
		"stream_claim":      func(c *Config) { c.StreamClaimBatchSize = 0 },
		"delivery":          func(c *Config) { c.MaxDeliveryAttempts = 0 },
		"delivery_timeout":  func(c *Config) { c.WebhookDeliveryTimeout = 0 },
		"http_read_header":  func(c *Config) { c.HTTPReadHeaderTimeout = 0 },
		"http_shutdown":     func(c *Config) { c.HTTPShutdownTimeout = 0 },
		"worker_shutdown":   func(c *Config) { c.WorkerShutdownTimeout = 0 },
		"secret_max_bytes":  func(c *Config) { c.SecretMaxBytes = 0 },
		"secret_binding":    func(c *Config) { c.WebhookSecretBinding = "   " },
		"write_pin_zero":    func(c *Config) { c.WritePin = redisstore.Pin{} },
		"write_pin_invalid": func(c *Config) { c.WritePin = redisstore.Pin{Local: 2, Timeout: time.Second} },
		"valkey_cluster_zero": func(c *Config) {
			c.ValkeyCluster = valkeyboot.ClusterRetryConfig{}
		},
		"valkey_cluster_reload_zero": func(c *Config) {
			c.ValkeyCluster.StateReloadInterval = 0
		},
		"valkey_cluster_redirects_zero": func(c *Config) {
			c.ValkeyCluster.MaxRedirects = 0
		},
		"valkey_cluster_redirects_disabled": func(c *Config) {
			c.ValkeyCluster.MaxRedirects = -1
		},
		"valkey_cluster_min_backoff_zero": func(c *Config) {
			c.ValkeyCluster.MinRetryBackoff = 0
		},
		"valkey_cluster_min_backoff_disabled": func(c *Config) {
			c.ValkeyCluster.MinRetryBackoff = -1
		},
		"valkey_cluster_max_backoff_zero": func(c *Config) {
			c.ValkeyCluster.MaxRetryBackoff = 0
		},
		"valkey_cluster_max_backoff_disabled": func(c *Config) {
			c.ValkeyCluster.MaxRetryBackoff = -1
		},
		"valkey_cluster_backoff_order": func(c *Config) {
			c.ValkeyCluster.MinRetryBackoff = 500 * time.Millisecond
			c.ValkeyCluster.MaxRetryBackoff = 100 * time.Millisecond
		},
		"shard_bounds": func(c *Config) { c.Shards = []int{99} },
	} {
		c := cfg
		mutate(&c)
		if err := c.Validate(); err == nil {
			t.Fatalf("runtime config mutation %s unexpectedly validated", name)
		}
	}
	if _, err := NewWorker(cfg, Dependencies{}); err == nil {
		t.Fatal("expected error for empty dependencies")
	}
}

func TestWorkerEdgeCasesMalformedPermanentAndDLQError(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	slots := newMemStreamStore()
	outbox := &memOutbox{streams: slots, events: map[int64][]domain.Event{}}
	dests := &memDestinations{
		dests: []domain.WebhookDestination{
			{
				Envelope:   domain.Envelope{ID: "sub_01ARZ3NDEKTSV4RRFFQ69G5FA3", SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
				Endpoint:   "https://perm.example/hook",
				SecretRefs: []string{"sec_01ARZ3NDEKTSV4RRFFQ69G5FA1"},
				EventTypes: []string{"job.failed"},
			},
		},
	}
	var dlqFail bool
	deliverer := stubDeliverer{fn: func(_ context.Context, _ string, del webhook.Delivery, _ int) (webhook.Result, error) {
		if dlqFail {
			return webhook.Result{DeliveryID: del.ID, StatusCode: 503, Retryable: true, Err: errors.New("503")}, errors.New("dlq write failed")
		}
		return webhook.Result{DeliveryID: del.ID, StatusCode: 404, Retryable: false, Err: errors.New("404")}, nil
	}}
	cfg := testRelayConfig(t)
	cfg.Shards = nil // exercise default shard expansion
	cfg.EventShardCount = 1
	w, err := NewWorker(cfg, Dependencies{
		Slots:        slots,
		Outbox:       outbox,
		Destinations: dests,
		Deliverer:    deliverer,
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := w.EnsureGroups(ctx); err != nil {
		t.Fatal(err)
	}

	// Malformed messages (missing payload & bad JSON) are acked and dropped.
	slots.streams["{ev:0}:stream"] = []redis.XMessage{
		{ID: "1-0", Values: map[string]any{}},
		{ID: "2-0", Values: map[string]any{"payload": "{not-json"}},
	}
	n, err := w.ConsumeShard(ctx, 0)
	if err != nil || n != 2 {
		t.Fatalf("malformed consume n=%d err=%v", n, err)
	}

	// Permanent 404 records permanent_error and acks.
	rawEv, _ := json.Marshal(domain.Event{
		Envelope: domain.Envelope{ID: "evt_01ARZ3NDEKTSV4RRFFQ69G5FA2", SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		Type:     "job.failed",
		Shard:    0,
		Data:     map[string]any{},
	})
	slots.streams["{ev:0}:stream"] = []redis.XMessage{{ID: "3-0", Values: map[string]any{"payload": string(rawEv)}}}
	n, err = w.ConsumeShard(ctx, 0)
	if err != nil || n != 1 {
		t.Fatalf("permanent error consume n=%d err=%v", n, err)
	}

	// DLQ write failure returns error and does NOT ack the stream message.
	dlqFail = true
	ackedBefore := len(slots.acked["{ev:0}:stream"])
	slots.streams["{ev:0}:stream"] = []redis.XMessage{{ID: "4-0", Values: map[string]any{"payload": string(rawEv)}}}
	if _, err := w.ConsumeShard(ctx, 0); err == nil {
		t.Fatal("expected error when DLQ persistence fails")
	}
	if len(slots.acked["{ev:0}:stream"]) != ackedBefore {
		t.Fatal("stream message must not be acked when DLQ write fails")
	}
	if w.Metrics() == nil {
		t.Fatal("Metrics() returned nil")
	}
}

func TestWorkerBridgeConsumeReclaimAndMetrics(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	slots := newMemStreamStore()
	outbox := &memOutbox{
		streams: slots,
		events: map[int64][]domain.Event{
			0: {{
				Envelope: domain.Envelope{ID: "evt_01ARZ3NDEKTSV4RRFFQ69G5FA1", SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
				Type:     "job.completed",
				Shard:    0,
				Data:     map[string]any{"job_id": "job_1"},
			}},
		},
	}
	dests := &memDestinations{
		dests: []domain.WebhookDestination{
			{
				Envelope:   domain.Envelope{ID: "sub_01ARZ3NDEKTSV4RRFFQ69G5FA1", SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
				Endpoint:   "https://healthy.example/hook",
				SecretRefs: []string{"sec_01ARZ3NDEKTSV4RRFFQ69G5FA1"},
				EventTypes: []string{"job.completed"},
			},
			{
				Envelope:   domain.Envelope{ID: "sub_01ARZ3NDEKTSV4RRFFQ69G5FA2", SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
				Endpoint:   "https://failing.example/hook",
				SecretRefs: []string{"sec_01ARZ3NDEKTSV4RRFFQ69G5FA1"},
				EventTypes: []string{"job.completed"},
			},
		},
	}
	var (
		deliveredMu sync.Mutex
		delivered   []string
	)
	deliverer := stubDeliverer{fn: func(_ context.Context, subID string, del webhook.Delivery, _ int) (webhook.Result, error) {
		deliveredMu.Lock()
		delivered = append(delivered, subID+":"+del.ID)
		deliveredMu.Unlock()
		if subID == "sub_01ARZ3NDEKTSV4RRFFQ69G5FA2" {
			slots.mu.Lock()
			slots.dlqDepth["{dlq:"+subID+"}"] = 1
			slots.mu.Unlock()
			return webhook.Result{DeliveryID: del.ID, StatusCode: 503, Retryable: true, Err: errors.New("503")}, nil
		}
		return webhook.Result{DeliveryID: del.ID, StatusCode: 200, OK: true}, nil
	}}

	w, err := NewWorker(testRelayConfig(t), Dependencies{
		Slots:        slots,
		Outbox:       outbox,
		Destinations: dests,
		Deliverer:    deliverer,
		Logger:       slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := w.EnsureGroups(ctx); err != nil {
		t.Fatal(err)
	}
	// Second EnsureGroups tolerates BUSYGROUP.
	if err := w.EnsureGroups(ctx); err != nil {
		t.Fatalf("second EnsureGroups: %v", err)
	}
	bridged, err := w.BridgeShard(ctx, 0)
	if err != nil || bridged != 1 {
		t.Fatalf("bridged=%d err=%v", bridged, err)
	}
	if len(outbox.bridged) != 1 || outbox.bridged[0] != "evt_01ARZ3NDEKTSV4RRFFQ69G5FA1" {
		t.Fatalf("outbox.bridged=%v", outbox.bridged)
	}
	consumed, err := w.ConsumeShard(ctx, 0)
	if err != nil || consumed != 1 {
		t.Fatalf("consumed=%d err=%v", consumed, err)
	}
	if len(delivered) != 2 {
		t.Fatalf("delivered=%v, want 2", delivered)
	}
	if len(slots.acked["{ev:0}:stream"]) != 1 {
		t.Fatalf("stream acked=%v", slots.acked["{ev:0}:stream"])
	}

	// ReclaimShard processes any pending messages.
	reclaimed, err := w.ReclaimShard(ctx, 0)
	if err != nil || reclaimed != 1 {
		t.Fatalf("reclaimed=%d err=%v", reclaimed, err)
	}

	var buf strings.Builder
	w.WriteMetrics(ctx, &buf)
	out := buf.String()
	for _, want := range []string{
		`chef_relay_stream_lag{shard="0"}`,
		`chef_relay_deliveries_total{outcome="ok",subscription="sub_01ARZ3NDEKTSV4RRFFQ69G5FA1"}`,
		`chef_relay_deliveries_total{outcome="retryable_dlq",subscription="sub_01ARZ3NDEKTSV4RRFFQ69G5FA2"}`,
		`chef_relay_dlq_depth{subscription="sub_01ARZ3NDEKTSV4RRFFQ69G5FA2"} 1`,
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("metrics missing %q:\n%s", want, out)
		}
	}

	// Run starts and stops cleanly on context cancel.
	runCtx, cancel := context.WithTimeout(ctx, 30*time.Millisecond)
	defer cancel()
	if err := w.Run(runCtx); err != nil {
		t.Fatalf("Run: %v", err)
	}
}

func TestReclaimShardAdvancesAutoClaimCursor(t *testing.T) {
	base := newMemStreamStore()
	cmdable := &reclaimCursorCmdable{
		Cmdable: &memStreamCmdable{store: base},
		pending: []redis.XMessage{
			{ID: "1-0", Values: map[string]any{}},
			{ID: "2-0", Values: map[string]any{}},
			{ID: "3-0", Values: map[string]any{}},
		},
	}
	cfg := testRelayConfig(t)
	cfg.StreamClaimBatchSize = 2
	w, err := NewWorker(cfg, Dependencies{
		Slots:        staticCmdableProvider{cmd: cmdable},
		Outbox:       &memOutbox{events: map[int64][]domain.Event{}},
		Destinations: &memDestinations{},
		Deliverer: stubDeliverer{fn: func(_ context.Context, _ string, del webhook.Delivery, _ int) (webhook.Result, error) {
			return webhook.Result{DeliveryID: del.ID, OK: true}, nil
		}},
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	first, err := w.ReclaimShard(ctx, 0)
	if err != nil || first != 2 {
		t.Fatalf("first=%d err=%v", first, err)
	}
	second, err := w.ReclaimShard(ctx, 0)
	if err != nil || second != 1 {
		t.Fatalf("second=%d err=%v", second, err)
	}
	wantStarts := []string{"0-0", "2-0"}
	if len(cmdable.starts) != len(wantStarts) {
		t.Fatalf("starts=%v, want %v", cmdable.starts, wantStarts)
	}
	for i, want := range wantStarts {
		if cmdable.starts[i] != want {
			t.Fatalf("starts=%v, want %v", cmdable.starts, wantStarts)
		}
	}
}

func TestReclaimShardAdvancesCursorOnProcessingError(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	rawEv, err := json.Marshal(domain.Event{
		Envelope: domain.Envelope{ID: "evt_01ARZ3NDEKTSV4RRFFQ69G5FE1", SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		Type:     "job.failed",
		Shard:    0,
		Data:     map[string]any{},
	})
	if err != nil {
		t.Fatal(err)
	}
	base := newMemStreamStore()
	cmdable := &reclaimCursorCmdable{
		Cmdable: &memStreamCmdable{store: base},
		pending: []redis.XMessage{
			{ID: "1-0", Values: map[string]any{"payload": string(rawEv)}},
			{ID: "2-0", Values: map[string]any{"payload": string(rawEv)}},
			{ID: "3-0", Values: map[string]any{"payload": string(rawEv)}},
		},
	}
	dests := &memDestinations{
		dests: []domain.WebhookDestination{
			{
				Envelope:   domain.Envelope{ID: "sub_01ARZ3NDEKTSV4RRFFQ69G5FE1", SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
				Endpoint:   "https://failing.example/hook",
				SecretRefs: []string{"sec_01ARZ3NDEKTSV4RRFFQ69G5FA1"},
				EventTypes: []string{"job.failed"},
			},
		},
	}
	var failFirst atomic.Bool
	failFirst.Store(true)
	deliverer := stubDeliverer{fn: func(_ context.Context, _ string, del webhook.Delivery, _ int) (webhook.Result, error) {
		if failFirst.CompareAndSwap(true, false) {
			return webhook.Result{DeliveryID: del.ID, StatusCode: 503, Retryable: true, Err: errors.New("503")}, errors.New("dlq write failed")
		}
		return webhook.Result{DeliveryID: del.ID, StatusCode: 200, OK: true}, nil
	}}
	cfg := testRelayConfig(t)
	cfg.StreamClaimBatchSize = 2
	w, err := NewWorker(cfg, Dependencies{
		Slots:        staticCmdableProvider{cmd: cmdable},
		Outbox:       &memOutbox{events: map[int64][]domain.Event{}},
		Destinations: dests,
		Deliverer:    deliverer,
		Logger:       slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if _, err := w.ReclaimShard(ctx, 0); err == nil {
		t.Fatal("expected ReclaimShard error when processing fails")
	}
	// Because processing failed, the next reclaim must advance to the returned
	// cursor ("2-0") so later pending entries on the shard are not head-of-line
	// blocked by the failing entry.
	if _, err := w.ReclaimShard(ctx, 0); err != nil {
		t.Fatalf("second ReclaimShard: %v", err)
	}
	wantStarts := []string{"0-0", "2-0"}
	if len(cmdable.starts) != len(wantStarts) {
		t.Fatalf("starts=%v, want %v", cmdable.starts, wantStarts)
	}
	for i, want := range wantStarts {
		if cmdable.starts[i] != want {
			t.Fatalf("starts=%v, want %v", cmdable.starts, wantStarts)
		}
	}
}

type failingXInfoGroupsCmdable struct {
	redis.Cmdable
	err error
}

func (c failingXInfoGroupsCmdable) XInfoGroups(ctx context.Context, stream string) *redis.XInfoGroupsCmd {
	cmd := redis.NewXInfoGroupsCmd(ctx, stream)
	cmd.SetErr(c.err)
	return cmd
}

type failingHLenCmdable struct {
	redis.Cmdable
	err error
}

func (c failingHLenCmdable) HLen(context.Context, string) *redis.IntCmd {
	cmd := redis.NewIntCmd(context.Background())
	cmd.SetErr(c.err)
	return cmd
}

func TestStreamLagScrapeErrorIsExplicit(t *testing.T) {
	cause := errors.New("xinfo groups unavailable")
	w, err := NewWorker(testRelayConfig(t), Dependencies{
		Slots:        staticCmdableProvider{cmd: failingXInfoGroupsCmdable{Cmdable: &memStreamCmdable{store: newMemStreamStore()}, err: cause}},
		Outbox:       &memOutbox{events: map[int64][]domain.Event{}},
		Destinations: &memDestinations{},
		Deliverer: stubDeliverer{fn: func(_ context.Context, _ string, del webhook.Delivery, _ int) (webhook.Result, error) {
			return webhook.Result{DeliveryID: del.ID, OK: true}, nil
		}},
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	lags, scrapeErr := w.StreamLag(ctx)
	if !errors.Is(scrapeErr, cause) {
		t.Fatalf("StreamLag err=%v, want cause %v", scrapeErr, cause)
	}
	if len(lags) != 0 {
		t.Fatalf("lags=%v, want failed shard omitted", lags)
	}
	var buf strings.Builder
	w.WriteMetrics(ctx, &buf)
	out := buf.String()
	if !strings.Contains(out, `chef_relay_scrape_error{scope="stream_lag"} 1`) {
		t.Fatalf("metrics missing stream scrape sentinel:\n%s", out)
	}
	if strings.Contains(out, `chef_relay_stream_lag{shard="0"} 0`) {
		t.Fatalf("metrics emitted false zero lag:\n%s", out)
	}
}

func TestDLQDepthScrapeErrorIsExplicit(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	cause := errors.New("hlen unavailable")
	dests := &memDestinations{dests: []domain.WebhookDestination{{
		Envelope:   domain.Envelope{ID: "sub_01ARZ3NDEKTSV4RRFFQ69G5FE2", SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		Endpoint:   "https://dlq.example/hook",
		SecretRefs: []string{"sec_01ARZ3NDEKTSV4RRFFQ69G5FA1"},
		EventTypes: []string{"job.failed"},
	}}}
	w, err := NewWorker(testRelayConfig(t), Dependencies{
		Slots:        staticCmdableProvider{cmd: failingHLenCmdable{Cmdable: &memStreamCmdable{store: newMemStreamStore()}, err: cause}},
		Outbox:       &memOutbox{events: map[int64][]domain.Event{}},
		Destinations: dests,
		Deliverer: stubDeliverer{fn: func(_ context.Context, _ string, del webhook.Delivery, _ int) (webhook.Result, error) {
			return webhook.Result{DeliveryID: del.ID, OK: true}, nil
		}},
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	depths, scrapeErr := w.DLQDepths(ctx)
	if !errors.Is(scrapeErr, cause) {
		t.Fatalf("DLQDepths err=%v, want cause %v", scrapeErr, cause)
	}
	if len(depths) != 0 {
		t.Fatalf("depths=%v, want failed subscription omitted", depths)
	}
	var buf strings.Builder
	w.WriteMetrics(ctx, &buf)
	out := buf.String()
	if !strings.Contains(out, `chef_relay_scrape_error{scope="dlq_depth"} 1`) {
		t.Fatalf("metrics missing DLQ scrape sentinel:\n%s", out)
	}
	if strings.Contains(out, `chef_relay_dlq_depth{subscription="sub_01ARZ3NDEKTSV4RRFFQ69G5FE2"} 0`) {
		t.Fatalf("metrics emitted false zero DLQ depth:\n%s", out)
	}
}

func TestWorkerRunDrainsInFlightDeliveryAndAcksOnCancel(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	slots := newMemStreamStore()
	outbox := &memOutbox{streams: slots, events: map[int64][]domain.Event{}}
	rawEv1, err := json.Marshal(domain.Event{
		Envelope: domain.Envelope{ID: "evt_01ARZ3NDEKTSV4RRFFQ69G5FD1", SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		Type:     "job.completed",
		Shard:    0,
		Data:     map[string]any{},
	})
	if err != nil {
		t.Fatal(err)
	}
	rawEv2, err := json.Marshal(domain.Event{
		Envelope: domain.Envelope{ID: "evt_01ARZ3NDEKTSV4RRFFQ69G5FD2", SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		Type:     "job.completed",
		Shard:    0,
		Data:     map[string]any{},
	})
	if err != nil {
		t.Fatal(err)
	}
	slots.streams["{ev:0}:stream"] = []redis.XMessage{
		{ID: "10-0", Values: map[string]any{"payload": string(rawEv1)}},
		{ID: "11-0", Values: map[string]any{"payload": string(rawEv2)}},
	}
	dests := &memDestinations{dests: []domain.WebhookDestination{{
		Envelope:   domain.Envelope{ID: "sub_01ARZ3NDEKTSV4RRFFQ69G5FD1", SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		Endpoint:   "https://drain.example/hook",
		SecretRefs: []string{"sec_01ARZ3NDEKTSV4RRFFQ69G5FA1"},
		EventTypes: []string{"job.completed"},
	}}}

	started := make(chan struct{})
	release := make(chan struct{})
	var delivered []string
	var deliveredMu sync.Mutex
	deliverer := stubDeliverer{fn: func(ctx context.Context, _ string, del webhook.Delivery, _ int) (webhook.Result, error) {
		close(started)
		select {
		case <-release:
		case <-ctx.Done():
			return webhook.Result{}, ctx.Err()
		}
		if err := ctx.Err(); err != nil {
			return webhook.Result{}, err
		}
		deliveredMu.Lock()
		delivered = append(delivered, del.ID)
		deliveredMu.Unlock()
		return webhook.Result{DeliveryID: del.ID, StatusCode: 200, OK: true}, nil
	}}

	cfg := testRelayConfig(t)
	cfg.MaxConcurrentShardMessages = 1
	cfg.WebhookDeliveryTimeout = 200 * time.Millisecond
	cfg.RetryInitialBackoff = 50 * time.Millisecond
	cfg.RetryMaxBackoff = 100 * time.Millisecond
	cfg.RetryMaxRetryAfter = 200 * time.Millisecond
	cfg.WorkerShutdownTimeout = 2 * time.Second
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

	runCtx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- w.Run(runCtx) }()

	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for delivery to start")
	}
	cancel()
	// Give cancellation a moment to propagate; the drain context must stay alive.
	select {
	case err := <-done:
		t.Fatalf("Worker.Run returned prematurely before in-flight delivery finished: %v", err)
	case <-time.After(25 * time.Millisecond):
	}
	close(release)

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Worker.Run returned error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for Worker.Run to stop")
	}
	deliveredMu.Lock()
	gotDelivered := append([]string(nil), delivered...)
	deliveredMu.Unlock()
	if len(gotDelivered) != 1 || gotDelivered[0] != "evt_01ARZ3NDEKTSV4RRFFQ69G5FD1" {
		t.Fatalf("delivered=%v, want only the in-flight event", gotDelivered)
	}
	slots.mu.Lock()
	acked := append([]string(nil), slots.acked["{ev:0}:stream"]...)
	slots.mu.Unlock()
	if len(acked) != 1 || acked[0] != "10-0" {
		t.Fatalf("acked=%v, want [10-0]", acked)
	}
}

func TestWorkerRunBoundsHungDeliveryByDrainBudget(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	slots := newMemStreamStore()
	outbox := &memOutbox{streams: slots, events: map[int64][]domain.Event{}}
	rawEv, err := json.Marshal(domain.Event{
		Envelope: domain.Envelope{ID: "evt_01ARZ3NDEKTSV4RRFFQ69G5FD3", SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		Type:     "job.completed",
		Shard:    0,
		Data:     map[string]any{},
	})
	if err != nil {
		t.Fatal(err)
	}
	slots.streams["{ev:0}:stream"] = []redis.XMessage{
		{ID: "20-0", Values: map[string]any{"payload": string(rawEv)}},
	}
	dests := &memDestinations{dests: []domain.WebhookDestination{{
		Envelope:   domain.Envelope{ID: "sub_01ARZ3NDEKTSV4RRFFQ69G5FD3", SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		Endpoint:   "https://hung.example/hook",
		SecretRefs: []string{"sec_01ARZ3NDEKTSV4RRFFQ69G5FA1"},
		EventTypes: []string{"job.completed"},
	}}}

	started := make(chan struct{})
	deliverer := stubDeliverer{fn: func(ctx context.Context, _ string, _ webhook.Delivery, _ int) (webhook.Result, error) {
		close(started)
		<-ctx.Done()
		return webhook.Result{}, ctx.Err()
	}}

	cfg := testRelayConfig(t)
	cfg.WebhookDeliveryTimeout = 10 * time.Millisecond
	cfg.RetryInitialBackoff = 2 * time.Millisecond
	cfg.RetryMaxBackoff = 5 * time.Millisecond
	cfg.RetryMaxRetryAfter = 5 * time.Millisecond
	cfg.WorkerShutdownTimeout = 40 * time.Millisecond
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

	runCtx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- w.Run(runCtx) }()

	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for hung delivery to start")
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Worker.Run returned error: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Worker.Run did not respect WorkerShutdownTimeout")
	}
	slots.mu.Lock()
	acked := len(slots.acked["{ev:0}:stream"])
	slots.mu.Unlock()
	if acked != 0 {
		t.Fatalf("hung delivery must not be acked, got %d acks", acked)
	}
}

type syncBuffer struct {
	mu  sync.Mutex
	buf strings.Builder
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func TestWorkerRunLogsDrainErrorWhenPollCanceled(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	slots := newMemStreamStore()
	outbox := &memOutbox{streams: slots, events: map[int64][]domain.Event{}}
	rawEv, err := json.Marshal(domain.Event{
		Envelope: domain.Envelope{ID: "evt_01ARZ3NDEKTSV4RRFFQ69G5FD4", SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		Type:     "job.completed",
		Shard:    0,
		Data:     map[string]any{},
	})
	if err != nil {
		t.Fatal(err)
	}
	slots.streams["{ev:0}:stream"] = []redis.XMessage{
		{ID: "30-0", Values: map[string]any{"payload": string(rawEv)}},
	}
	dests := &memDestinations{dests: []domain.WebhookDestination{{
		Envelope:   domain.Envelope{ID: "sub_01ARZ3NDEKTSV4RRFFQ69G5FD4", SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		Endpoint:   "https://drain-err.example/hook",
		SecretRefs: []string{"sec_01ARZ3NDEKTSV4RRFFQ69G5FA1"},
		EventTypes: []string{"job.completed"},
	}}}

	started := make(chan struct{})
	release := make(chan struct{})
	deliverer := stubDeliverer{fn: func(ctx context.Context, _ string, del webhook.Delivery, _ int) (webhook.Result, error) {
		close(started)
		select {
		case <-release:
			return webhook.Result{DeliveryID: del.ID, StatusCode: 503, Retryable: true}, errors.New("dlq persist failed during drain")
		case <-ctx.Done():
			return webhook.Result{}, ctx.Err()
		}
	}}

	var logs syncBuffer
	cfg := testRelayConfig(t)
	cfg.WebhookDeliveryTimeout = 200 * time.Millisecond
	cfg.RetryInitialBackoff = 50 * time.Millisecond
	cfg.RetryMaxBackoff = 100 * time.Millisecond
	cfg.RetryMaxRetryAfter = 200 * time.Millisecond
	cfg.WorkerShutdownTimeout = 2 * time.Second
	w, err := NewWorker(cfg, Dependencies{
		Slots:        slots,
		Outbox:       outbox,
		Destinations: dests,
		Deliverer:    deliverer,
		Logger:       slog.New(slog.NewTextHandler(&logs, nil)),
	})
	if err != nil {
		t.Fatal(err)
	}

	runCtx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- w.Run(runCtx) }()

	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for delivery to start")
	}
	cancel()
	close(release)

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Worker.Run returned error: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for Worker.Run to stop")
	}

	gotLogs := logs.String()
	if !strings.Contains(gotLogs, "relay shard consume error") || !strings.Contains(gotLogs, "dlq persist failed during drain") {
		t.Fatalf("expected drain error to be logged after poll cancel, got logs:\n%s", gotLogs)
	}
}

type noGroupRecoveryCmdable struct {
	redis.Cmdable
	mu                sync.Mutex
	readErrs          []error
	claimErrs         []error
	createErr         error
	createErrByStream map[string]error
	readCalls         int
	claimCalls        int
	claimStarts       []string
	createCalls       int
	createStartIDs    []string
	createdStreams    []string
}

func (c *noGroupRecoveryCmdable) XGroupCreateMkStream(ctx context.Context, stream, group, start string) *redis.StatusCmd {
	c.mu.Lock()
	c.createCalls++
	c.createStartIDs = append(c.createStartIDs, start)
	c.createdStreams = append(c.createdStreams, stream)
	err := c.createErr
	if streamErr, ok := c.createErrByStream[stream]; ok {
		err = streamErr
	}
	c.mu.Unlock()
	if err != nil {
		cmd := redis.NewStatusCmd(ctx)
		cmd.SetErr(err)
		return cmd
	}
	return c.Cmdable.XGroupCreateMkStream(ctx, stream, group, start)
}

func (c *noGroupRecoveryCmdable) XReadGroup(ctx context.Context, a *redis.XReadGroupArgs) *redis.XStreamSliceCmd {
	c.mu.Lock()
	c.readCalls++
	var err error
	if len(c.readErrs) > 0 {
		err = c.readErrs[0]
		c.readErrs = c.readErrs[1:]
	}
	c.mu.Unlock()
	if err != nil {
		cmd := redis.NewXStreamSliceCmd(ctx)
		cmd.SetErr(err)
		return cmd
	}
	return c.Cmdable.XReadGroup(ctx, a)
}

func (c *noGroupRecoveryCmdable) XAutoClaim(ctx context.Context, a *redis.XAutoClaimArgs) *redis.XAutoClaimCmd {
	c.mu.Lock()
	c.claimCalls++
	c.claimStarts = append(c.claimStarts, a.Start)
	var err error
	if len(c.claimErrs) > 0 {
		err = c.claimErrs[0]
		c.claimErrs = c.claimErrs[1:]
	}
	c.mu.Unlock()
	if err != nil {
		cmd := redis.NewXAutoClaimCmd(ctx)
		cmd.SetErr(err)
		return cmd
	}
	return c.Cmdable.XAutoClaim(ctx, a)
}

func newTestNoGroupWorker(t *testing.T, cmd redis.Cmdable, logs *syncBuffer) *Worker {
	t.Helper()
	w, err := NewWorker(testRelayConfig(t), Dependencies{
		Slots:        staticCmdableProvider{cmd: cmd},
		Outbox:       &memOutbox{events: map[int64][]domain.Event{}},
		Destinations: &memDestinations{},
		Deliverer: stubDeliverer{fn: func(_ context.Context, _ string, del webhook.Delivery, _ int) (webhook.Result, error) {
			return webhook.Result{DeliveryID: del.ID, StatusCode: 200, OK: true}, nil
		}},
		Logger: slog.New(slog.NewTextHandler(logs, nil)),
	})
	if err != nil {
		t.Fatal(err)
	}
	return w
}

func TestEnsureGroupsContinuesAfterShardError(t *testing.T) {
	store := newMemStreamStore()
	errShard0 := errors.New("READONLY shard 0")
	errShard2 := errors.New("CLUSTERDOWN shard 2")
	cmd := &noGroupRecoveryCmdable{
		Cmdable: &memStreamCmdable{store: store},
		createErrByStream: map[string]error{
			"{ev:0}:stream": errShard0,
			"{ev:2}:stream": errShard2,
		},
	}
	cfg := testRelayConfig(t)
	cfg.Shards = []int{0, 1, 2}
	var logs syncBuffer
	w, err := NewWorker(cfg, Dependencies{
		Slots:        staticCmdableProvider{cmd: cmd},
		Outbox:       &memOutbox{events: map[int64][]domain.Event{}},
		Destinations: &memDestinations{},
		Deliverer: stubDeliverer{fn: func(_ context.Context, _ string, del webhook.Delivery, _ int) (webhook.Result, error) {
			return webhook.Result{DeliveryID: del.ID, StatusCode: 200, OK: true}, nil
		}},
		Logger: slog.New(slog.NewTextHandler(&logs, nil)),
	})
	if err != nil {
		t.Fatal(err)
	}

	err = w.EnsureGroups(context.Background())
	if err == nil || !errors.Is(err, errShard0) || !errors.Is(err, errShard2) {
		t.Fatalf("EnsureGroups err=%v, want joined errors containing shard 0 and shard 2", err)
	}
	wantStreams := []string{"{ev:0}:stream", "{ev:1}:stream", "{ev:2}:stream"}
	if len(cmd.createdStreams) != len(wantStreams) {
		t.Fatalf("createdStreams=%v, want %v", cmd.createdStreams, wantStreams)
	}
	for i, want := range wantStreams {
		if cmd.createdStreams[i] != want {
			t.Fatalf("createdStreams[%d]=%q, want %q", i, cmd.createdStreams[i], want)
		}
	}
	if !store.groups["{ev:1}:stream"][cfg.StreamGroup] {
		t.Fatalf("expected shard 1 consumer group to be created despite shard 0 error")
	}
}

func TestConsumeShardRecoversMissingGroupAndResetsReclaimCursor(t *testing.T) {
	errNoGroup := errors.New("NOGROUP No such key '{ev:0}:stream' or consumer group 'relay' in XREADGROUP")

	t.Run("recreates group and retries once", func(t *testing.T) {
		store := newMemStreamStore()
		store.streams["{ev:0}:stream"] = []redis.XMessage{{ID: "1-0", Values: map[string]any{}}}
		cmd := &noGroupRecoveryCmdable{
			Cmdable:  &memStreamCmdable{store: store},
			readErrs: []error{errNoGroup},
		}
		var logs syncBuffer
		w := newTestNoGroupWorker(t, cmd, &logs)
		w.setReclaimCursor(0, "9-0")

		n, err := w.ConsumeShard(context.Background(), 0)
		if err != nil || n != 1 {
			t.Fatalf("ConsumeShard n=%d err=%v, want 1 nil", n, err)
		}
		if cmd.createCalls != 1 || cmd.readCalls != 2 {
			t.Fatalf("createCalls=%d readCalls=%d, want 1 and 2", cmd.createCalls, cmd.readCalls)
		}
		if len(cmd.createStartIDs) != 1 || cmd.createStartIDs[0] != "0" {
			t.Fatalf("createStartIDs=%v, want [0]", cmd.createStartIDs)
		}
		if got := w.reclaimStarts[0]; got != "0-0" {
			t.Fatalf("reclaimStarts[0]=%q, want 0-0", got)
		}
		if !strings.Contains(logs.String(), "relay recreating missing stream consumer group") {
			t.Fatalf("expected warning log, got:\n%s", logs.String())
		}
	})

	t.Run("tolerates BUSYGROUP during concurrent recreation and handles redis.Nil on retry", func(t *testing.T) {
		store := newMemStreamStore()
		cmd := &noGroupRecoveryCmdable{
			Cmdable:   &memStreamCmdable{store: store},
			readErrs:  []error{errNoGroup},
			createErr: errors.New("BUSYGROUP Consumer Group name already exists"),
		}
		var logs syncBuffer
		w := newTestNoGroupWorker(t, cmd, &logs)

		n, err := w.ConsumeShard(context.Background(), 0)
		if err != nil || n != 0 {
			t.Fatalf("ConsumeShard n=%d err=%v, want 0 nil", n, err)
		}
		if cmd.createCalls != 1 || cmd.readCalls != 2 {
			t.Fatalf("createCalls=%d readCalls=%d, want 1 and 2", cmd.createCalls, cmd.readCalls)
		}
	})

	t.Run("bounds recovery to one retry on persistent NOGROUP", func(t *testing.T) {
		store := newMemStreamStore()
		cmd := &noGroupRecoveryCmdable{
			Cmdable:  &memStreamCmdable{store: store},
			readErrs: []error{errNoGroup, errNoGroup},
		}
		var logs syncBuffer
		w := newTestNoGroupWorker(t, cmd, &logs)

		n, err := w.ConsumeShard(context.Background(), 0)
		if err == nil || !errors.Is(err, errNoGroup) || n != 0 {
			t.Fatalf("ConsumeShard n=%d err=%v, want 0 and wrapped NOGROUP", n, err)
		}
		if cmd.createCalls != 1 || cmd.readCalls != 2 {
			t.Fatalf("createCalls=%d readCalls=%d, want 1 and 2", cmd.createCalls, cmd.readCalls)
		}
	})

	t.Run("propagates recreation failure without retrying XReadGroup", func(t *testing.T) {
		store := newMemStreamStore()
		errCreate := errors.New("READONLY You can't write against a read only replica")
		cmd := &noGroupRecoveryCmdable{
			Cmdable:   &memStreamCmdable{store: store},
			readErrs:  []error{errNoGroup},
			createErr: errCreate,
		}
		var logs syncBuffer
		w := newTestNoGroupWorker(t, cmd, &logs)
		w.setReclaimCursor(0, "8-0")

		n, err := w.ConsumeShard(context.Background(), 0)
		if err == nil || !errors.Is(err, errCreate) || !errors.Is(err, errNoGroup) || n != 0 {
			t.Fatalf("ConsumeShard n=%d err=%v, want 0 and wrapped errCreate+errNoGroup", n, err)
		}
		if cmd.createCalls != 1 || cmd.readCalls != 1 {
			t.Fatalf("createCalls=%d readCalls=%d, want 1 and 1", cmd.createCalls, cmd.readCalls)
		}
		if got := w.reclaimStarts[0]; got != "8-0" {
			t.Fatalf("reclaimStarts[0]=%q, want 8-0 unchanged on failed recreation", got)
		}
	})
}

func TestReclaimShardRecoversMissingGroupAndResetsCursor(t *testing.T) {
	errNoGroup := errors.New("NOGROUP No such consumer group 'relay' for key name '{ev:0}:stream'")

	t.Run("recreates group resets cursor and returns zero", func(t *testing.T) {
		store := newMemStreamStore()
		cmd := &noGroupRecoveryCmdable{
			Cmdable:   &memStreamCmdable{store: store},
			claimErrs: []error{errNoGroup},
		}
		var logs syncBuffer
		w := newTestNoGroupWorker(t, cmd, &logs)
		w.setReclaimCursor(0, "5-0")

		n, err := w.ReclaimShard(context.Background(), 0)
		if err != nil || n != 0 {
			t.Fatalf("ReclaimShard n=%d err=%v, want 0 nil", n, err)
		}
		if cmd.createCalls != 1 || cmd.claimCalls != 1 {
			t.Fatalf("createCalls=%d claimCalls=%d, want 1 and 1", cmd.createCalls, cmd.claimCalls)
		}
		if !strings.Contains(logs.String(), "relay recreating missing stream consumer group") {
			t.Fatalf("expected warning log, got:\n%s", logs.String())
		}
		if _, err := w.ReclaimShard(context.Background(), 0); err != nil {
			t.Fatalf("second ReclaimShard: %v", err)
		}
		if len(cmd.claimStarts) != 2 || cmd.claimStarts[0] != "5-0" || cmd.claimStarts[1] != "0-0" {
			t.Fatalf("claimStarts=%v, want [5-0 0-0]", cmd.claimStarts)
		}
	})

	t.Run("tolerates BUSYGROUP during concurrent recreation", func(t *testing.T) {
		store := newMemStreamStore()
		cmd := &noGroupRecoveryCmdable{
			Cmdable:   &memStreamCmdable{store: store},
			claimErrs: []error{errNoGroup},
			createErr: errors.New("BUSYGROUP Consumer Group name already exists"),
		}
		var logs syncBuffer
		w := newTestNoGroupWorker(t, cmd, &logs)
		w.setReclaimCursor(0, "7-0")

		n, err := w.ReclaimShard(context.Background(), 0)
		if err != nil || n != 0 {
			t.Fatalf("ReclaimShard n=%d err=%v, want 0 nil", n, err)
		}
		if got := w.reclaimStarts[0]; got != "0-0" {
			t.Fatalf("reclaimStarts[0]=%q, want 0-0", got)
		}
	})

	t.Run("propagates recreation failure", func(t *testing.T) {
		store := newMemStreamStore()
		errCreate := errors.New("READONLY You can't write against a read only replica")
		cmd := &noGroupRecoveryCmdable{
			Cmdable:   &memStreamCmdable{store: store},
			claimErrs: []error{errNoGroup},
			createErr: errCreate,
		}
		var logs syncBuffer
		w := newTestNoGroupWorker(t, cmd, &logs)
		w.setReclaimCursor(0, "6-0")

		n, err := w.ReclaimShard(context.Background(), 0)
		if err == nil || !errors.Is(err, errCreate) || !errors.Is(err, errNoGroup) || n != 0 {
			t.Fatalf("ReclaimShard n=%d err=%v, want 0 and wrapped errCreate+errNoGroup", n, err)
		}
		if got := w.reclaimStarts[0]; got != "6-0" {
			t.Fatalf("reclaimStarts[0]=%q, want 6-0 unchanged on failed recreation", got)
		}
	})
}
