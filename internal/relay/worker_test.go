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
	"github.com/GroepOnline/Smart-load-orchestra/internal/webhook"
)

type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func newFakeClock(start time.Time) *fakeClock {
	return &fakeClock{now: start}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

type memStreamStore struct {
	redisstore.SlotClientProvider
	mu            sync.Mutex
	cmdable       *memStreamCmdable
	groups        map[string]map[string]bool
	streams       map[string][]redis.XMessage
	pending       map[string][]redis.XMessage
	acked         map[string][]string
	dlqDepth      map[string]int64
	dlqErr        map[string]error
	pipelineExecs atomic.Int64
	nextID        int
}

func newMemStreamStore() *memStreamStore {
	s := &memStreamStore{
		groups:   make(map[string]map[string]bool),
		streams:  make(map[string][]redis.XMessage),
		pending:  make(map[string][]redis.XMessage),
		acked:    make(map[string][]string),
		dlqDepth: make(map[string]int64),
		dlqErr:   make(map[string]error),
	}
	s.cmdable = &memStreamCmdable{store: s}
	return s
}

type memStreamCmdable struct {
	redis.Cmdable
	store *memStreamStore
}

func (s *memStreamStore) Cmdable(_ context.Context, _ string) (redis.Cmdable, error) {
	return s.cmdable, nil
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
	if err, ok := c.store.dlqErr[key]; ok {
		cmd.SetErr(err)
		return cmd
	}
	cmd.SetVal(c.store.dlqDepth[key])
	return cmd
}

type memQueuedHLen struct {
	key string
	cmd *redis.IntCmd
}

type memStreamPipeliner struct {
	redis.Pipeliner
	store  *memStreamStore
	queued []memQueuedHLen
}

func (c *memStreamCmdable) Pipeline() redis.Pipeliner {
	return &memStreamPipeliner{store: c.store}
}

func (p *memStreamPipeliner) HLen(_ context.Context, key string) *redis.IntCmd {
	cmd := redis.NewIntCmd(context.Background())
	p.queued = append(p.queued, memQueuedHLen{key: key, cmd: cmd})
	return cmd
}

func (p *memStreamPipeliner) Exec(_ context.Context) ([]redis.Cmder, error) {
	p.store.pipelineExecs.Add(1)
	p.store.mu.Lock()
	defer p.store.mu.Unlock()
	var firstErr error
	cmds := make([]redis.Cmder, 0, len(p.queued))
	for _, q := range p.queued {
		if err, ok := p.store.dlqErr[q.key]; ok {
			q.cmd.SetErr(err)
			if firstErr == nil {
				firstErr = err
			}
		} else {
			q.cmd.SetVal(p.store.dlqDepth[q.key])
		}
		cmds = append(cmds, q.cmd)
	}
	return cmds, firstErr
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

func (o *memOutbox) BridgeToStream(_ context.Context, shard int, events []domain.Event) (int64, error) {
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
		"shards":         func(c *FileConfig) { c.EventShardCount = 0 },
		"group":          func(c *FileConfig) { c.StreamGroup = "" },
		"outbox":         func(c *FileConfig) { c.OutboxPollIntervalMS = 0 },
		"stream_read":    func(c *FileConfig) { c.StreamReadBlockMS = 0 },
		"stream_claim":   func(c *FileConfig) { c.StreamClaimMinIdleMS = 0 },
		"delivery":       func(c *FileConfig) { c.MaxDeliveryAttempts = 0 },
		"dest_cache_ttl": func(c *FileConfig) { c.DestinationCacheTTLMS = 0 },
		"http_timeouts":  func(c *FileConfig) { c.HTTPReadHeaderTimeoutMS = 0 },
		"secret":         func(c *FileConfig) { c.SecretMaxBytes = 0 },
		"waitaof":        func(c *FileConfig) { c.WaitAOF.Local = 0 },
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
		"dest_cache_ttl":    func(c *Config) { c.DestinationCacheTTL = 0 },
		"http_read_header":  func(c *Config) { c.HTTPReadHeaderTimeout = 0 },
		"http_shutdown":     func(c *Config) { c.HTTPShutdownTimeout = 0 },
		"secret_max_bytes":  func(c *Config) { c.SecretMaxBytes = 0 },
		"secret_binding":    func(c *Config) { c.WebhookSecretBinding = "   " },
		"write_pin_zero":    func(c *Config) { c.WritePin = redisstore.Pin{} },
		"write_pin_invalid": func(c *Config) { c.WritePin = redisstore.Pin{Local: 2, Timeout: time.Second} },
		"shard_bounds":      func(c *Config) { c.Shards = []int{99} },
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
	if _, err := NewWorker(cfg, Dependencies{
		Slots:        newMemStreamStore(),
		Outbox:       &memOutbox{events: map[int64][]domain.Event{}},
		Destinations: &memDestinations{},
		Deliverer: stubDeliverer{fn: func(_ context.Context, _ string, del webhook.Delivery, _ int) (webhook.Result, error) {
			return webhook.Result{DeliveryID: del.ID, OK: true}, nil
		}},
	}); err == nil {
		t.Fatal("expected error for nil clock dependency")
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
		Clock:        newFakeClock(now),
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
	var delivered []string
	deliverer := stubDeliverer{fn: func(_ context.Context, subID string, del webhook.Delivery, _ int) (webhook.Result, error) {
		delivered = append(delivered, subID+":"+del.ID)
		if subID == "sub_01ARZ3NDEKTSV4RRFFQ69G5FA2" {
			slots.dlqDepth["{dlq:"+subID+"}"] = 1
			return webhook.Result{DeliveryID: del.ID, StatusCode: 503, Retryable: true, Err: errors.New("503")}, nil
		}
		return webhook.Result{DeliveryID: del.ID, StatusCode: 200, OK: true}, nil
	}}

	w, err := NewWorker(testRelayConfig(t), Dependencies{
		Slots:        slots,
		Outbox:       outbox,
		Destinations: dests,
		Deliverer:    deliverer,
		Clock:        newFakeClock(now),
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
		Clock:  newFakeClock(time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)),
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

func TestReclaimShardResetsCursorOnProcessingError(t *testing.T) {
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
	failFirst := true
	deliverer := stubDeliverer{fn: func(_ context.Context, _ string, del webhook.Delivery, _ int) (webhook.Result, error) {
		if failFirst {
			failFirst = false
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
		Clock:        newFakeClock(now),
		Logger:       slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if _, err := w.ReclaimShard(ctx, 0); err == nil {
		t.Fatal("expected ReclaimShard error when processing fails")
	}
	// Because processing failed, the next reclaim must restart from "0-0" rather
	// than advancing behind the failed entry to "2-0".
	if _, err := w.ReclaimShard(ctx, 0); err != nil {
		t.Fatalf("second ReclaimShard: %v", err)
	}
	wantStarts := []string{"0-0", "0-0"}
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
		Clock:  newFakeClock(time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)),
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
		Clock:  newFakeClock(now),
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

type spyDestinations struct {
	mu      sync.Mutex
	dests   []domain.WebhookDestination
	scans   atomic.Int64
	onScan  func()
	scanErr error
}

func (s *spyDestinations) Scan(_ context.Context, _ domain.EntityKind, _ string, _ int) ([]json.RawMessage, string, error) {
	s.scans.Add(1)
	if s.onScan != nil {
		s.onScan()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.scanErr != nil {
		return nil, "", s.scanErr
	}
	out := make([]json.RawMessage, 0, len(s.dests))
	for _, dest := range s.dests {
		raw, err := json.Marshal(dest)
		if err != nil {
			return nil, "", err
		}
		out = append(out, raw)
	}
	return out, "", nil
}

func TestDestinationCacheTTLAcrossShardsAndMetrics(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	clock := newFakeClock(now)
	slots := newMemStreamStore()
	dests := &spyDestinations{
		dests: []domain.WebhookDestination{
			{
				Envelope:   domain.Envelope{ID: "sub_01ARZ3NDEKTSV4RRFFQ69G5FC1", SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
				Endpoint:   "https://cache-1.example/hook",
				SecretRefs: []string{"sec_01ARZ3NDEKTSV4RRFFQ69G5FA1"},
				EventTypes: []string{"job.completed"},
			},
			{
				Envelope:   domain.Envelope{ID: "sub_01ARZ3NDEKTSV4RRFFQ69G5FC2", SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
				Endpoint:   "https://cache-2.example/hook",
				SecretRefs: []string{"sec_01ARZ3NDEKTSV4RRFFQ69G5FA1"},
				EventTypes: []string{"job.completed"},
			},
		},
	}
	slots.dlqDepth["{dlq:sub_01ARZ3NDEKTSV4RRFFQ69G5FC1}"] = 2
	slots.dlqDepth["{dlq:sub_01ARZ3NDEKTSV4RRFFQ69G5FC2}"] = 4

	cfg := testRelayConfig(t)
	cfg.Shards = []int{0, 1, 2, 3}
	cfg.DestinationCacheTTL = 5 * time.Second

	var delivered atomic.Int64
	w, err := NewWorker(cfg, Dependencies{
		Slots:        slots,
		Outbox:       &memOutbox{streams: slots, events: map[int64][]domain.Event{}},
		Destinations: dests,
		Deliverer: stubDeliverer{fn: func(_ context.Context, _ string, del webhook.Delivery, _ int) (webhook.Result, error) {
			delivered.Add(1)
			return webhook.Result{DeliveryID: del.ID, StatusCode: 200, OK: true}, nil
		}},
		Clock:  clock,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := w.EnsureGroups(ctx); err != nil {
		t.Fatal(err)
	}

	rawEv, err := json.Marshal(domain.Event{
		Envelope: domain.Envelope{ID: "evt_01ARZ3NDEKTSV4RRFFQ69G5FC1", SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		Type:     "job.completed",
		Shard:    0,
		Data:     map[string]any{},
	})
	if err != nil {
		t.Fatal(err)
	}

	// Queue 32 messages distributed across 4 shards (8 per shard).
	for shard := 0; shard < 4; shard++ {
		streamKey, err := redisstore.OutboxStreamKey(shard)
		if err != nil {
			t.Fatal(err)
		}
		msgs := make([]redis.XMessage, 8)
		for i := range msgs {
			msgs[i] = redis.XMessage{
				ID:     "1700000000000-" + strconv.Itoa(shard*10+i+1),
				Values: map[string]any{"payload": string(rawEv)},
			}
		}
		slots.streams[streamKey] = msgs
	}

	for shard := 0; shard < 4; shard++ {
		n, err := w.ConsumeShard(ctx, shard)
		if err != nil || n != 8 {
			t.Fatalf("shard %d consumed=%d err=%v", shard, n, err)
		}
	}
	var metricsOut strings.Builder
	w.WriteMetrics(ctx, &metricsOut)

	if got := dests.scans.Load(); got != 1 {
		t.Fatalf("Destinations.Scan called %d times within TTL across 32 messages and metrics scrape, want 1", got)
	}
	if got := delivered.Load(); got != 64 {
		t.Fatalf("delivered=%d, want 64 (32 messages x 2 destinations)", got)
	}
	if got := slots.pipelineExecs.Load(); got != 1 {
		t.Fatalf("DLQDepths pipelineExecs=%d, want 1", got)
	}

	// Advance clock just before TTL expiry: still cached.
	clock.Advance(4*time.Second + 999*time.Millisecond)
	if _, err := w.DLQDepths(ctx); err != nil {
		t.Fatalf("DLQDepths before expiry: %v", err)
	}
	if got := dests.scans.Load(); got != 1 {
		t.Fatalf("Destinations.Scan called %d times before TTL expiry, want 1", got)
	}

	// Advance past TTL: exactly one refresh.
	clock.Advance(time.Millisecond)
	if _, err := w.DLQDepths(ctx); err != nil {
		t.Fatalf("DLQDepths after expiry: %v", err)
	}
	if got := dests.scans.Load(); got != 2 {
		t.Fatalf("Destinations.Scan called %d times after TTL expiry, want 2", got)
	}
}

func TestDestinationCacheSingleFlightCoalescing(t *testing.T) {
	const goroutines = 16
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	started := make(chan struct{})
	release := make(chan struct{})
	var startOnce sync.Once

	dests := &spyDestinations{
		dests: []domain.WebhookDestination{{
			Envelope:   domain.Envelope{ID: "sub_01ARZ3NDEKTSV4RRFFQ69G5FD1", SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
			Endpoint:   "https://coalesce.example/hook",
			SecretRefs: []string{"sec_01ARZ3NDEKTSV4RRFFQ69G5FA1"},
			EventTypes: []string{"job.completed"},
		}},
		onScan: func() {
			startOnce.Do(func() { close(started) })
			<-release
		},
	}

	w, err := NewWorker(testRelayConfig(t), Dependencies{
		Slots:        newMemStreamStore(),
		Outbox:       &memOutbox{events: map[int64][]domain.Event{}},
		Destinations: dests,
		Deliverer: stubDeliverer{fn: func(_ context.Context, _ string, del webhook.Delivery, _ int) (webhook.Result, error) {
			return webhook.Result{DeliveryID: del.ID, OK: true}, nil
		}},
		Clock:  newFakeClock(now),
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	var ready sync.WaitGroup
	ready.Add(goroutines)
	goGate := make(chan struct{})
	var done sync.WaitGroup
	done.Add(goroutines)
	errs := make(chan error, goroutines)

	for i := 0; i < goroutines; i++ {
		go func() {
			defer done.Done()
			ready.Done()
			<-goGate
			got, err := w.loadDestinations(ctx)
			if err != nil {
				errs <- err
				return
			}
			if len(got) != 1 || got[0].ID != "sub_01ARZ3NDEKTSV4RRFFQ69G5FD1" {
				errs <- errors.New("unexpected destinations")
			}
		}()
	}

	ready.Wait()
	close(goGate)
	<-started
	// Give remaining goroutines a brief moment to enter the wait path before releasing.
	time.Sleep(15 * time.Millisecond)
	close(release)
	done.Wait()
	close(errs)

	for err := range errs {
		t.Fatalf("concurrent loadDestinations failed: %v", err)
	}
	if got := dests.scans.Load(); got != 1 {
		t.Fatalf("Destinations.Scan called %d times for %d concurrent misses, want 1", got, goroutines)
	}
}

func TestDLQDepthsPartialFailureWithPipelining(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	cause := errors.New("dlq hlen partial error")
	slots := newMemStreamStore()
	slots.dlqDepth["{dlq:sub_01ARZ3NDEKTSV4RRFFQ69G5FE3}"] = 5
	slots.dlqErr["{dlq:sub_01ARZ3NDEKTSV4RRFFQ69G5FE4}"] = cause

	dests := &memDestinations{dests: []domain.WebhookDestination{
		{
			Envelope:   domain.Envelope{ID: "sub_01ARZ3NDEKTSV4RRFFQ69G5FE3", SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
			Endpoint:   "https://dlq-ok.example/hook",
			SecretRefs: []string{"sec_01ARZ3NDEKTSV4RRFFQ69G5FA1"},
			EventTypes: []string{"job.failed"},
		},
		{
			Envelope:   domain.Envelope{ID: "sub_01ARZ3NDEKTSV4RRFFQ69G5FE4", SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
			Endpoint:   "https://dlq-err.example/hook",
			SecretRefs: []string{"sec_01ARZ3NDEKTSV4RRFFQ69G5FA1"},
			EventTypes: []string{"job.failed"},
		},
	}}

	w, err := NewWorker(testRelayConfig(t), Dependencies{
		Slots:        slots,
		Outbox:       &memOutbox{events: map[int64][]domain.Event{}},
		Destinations: dests,
		Deliverer: stubDeliverer{fn: func(_ context.Context, _ string, del webhook.Delivery, _ int) (webhook.Result, error) {
			return webhook.Result{DeliveryID: del.ID, OK: true}, nil
		}},
		Clock:  newFakeClock(now),
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	depths, scrapeErr := w.DLQDepths(ctx)
	if !errors.Is(scrapeErr, cause) {
		t.Fatalf("DLQDepths err=%v, want %v", scrapeErr, cause)
	}
	if depths["sub_01ARZ3NDEKTSV4RRFFQ69G5FE3"] != 5 {
		t.Fatalf("healthy depth=%v, want 5", depths)
	}
	if _, ok := depths["sub_01ARZ3NDEKTSV4RRFFQ69G5FE4"]; ok {
		t.Fatalf("failed subscription should be omitted: %v", depths)
	}
	if slots.pipelineExecs.Load() != 1 {
		t.Fatalf("pipelineExecs=%d, want 1", slots.pipelineExecs.Load())
	}

	var buf strings.Builder
	w.WriteMetrics(ctx, &buf)
	out := buf.String()
	if !strings.Contains(out, `chef_relay_scrape_error{scope="dlq_depth"} 1`) {
		t.Fatalf("metrics missing dlq_depth scrape error sentinel:\n%s", out)
	}
	if !strings.Contains(out, `chef_relay_dlq_depth{subscription="sub_01ARZ3NDEKTSV4RRFFQ69G5FE3"} 5`) {
		t.Fatalf("metrics missing healthy DLQ depth:\n%s", out)
	}
	if strings.Contains(out, `sub_01ARZ3NDEKTSV4RRFFQ69G5FE4`) {
		t.Fatalf("metrics unexpectedly emitted failed subscription:\n%s", out)
	}
}
