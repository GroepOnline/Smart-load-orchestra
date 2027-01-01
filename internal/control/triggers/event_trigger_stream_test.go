package triggers

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/streamworker"
)

type testClock struct {
	now time.Time
}

func (c *testClock) Now() time.Time { return c.now }

type fakeTriggerStreamStore struct {
	redisstore.SlotClientProvider
	mu            sync.Mutex
	groups        map[string]map[string]string
	streams       map[string][]redis.XMessage
	pending       map[string][]redis.XMessage
	deliveryCount map[string]map[string]int64
	acked         map[string][]string
	dlqEntries    map[int][]fakeDLQRecord
	outboxPending map[int64][]domain.Event
	bridged       map[int]int64
	failInfoErr   error
	failXLenErr   error
}

type fakeDLQRecord struct {
	msgID         string
	eventID       string
	eventType     string
	reason        string
	deliveryCount int64
}

func newFakeTriggerStreamStore() *fakeTriggerStreamStore {
	return &fakeTriggerStreamStore{
		groups:        make(map[string]map[string]string),
		streams:       make(map[string][]redis.XMessage),
		pending:       make(map[string][]redis.XMessage),
		deliveryCount: make(map[string]map[string]int64),
		acked:         make(map[string][]string),
		dlqEntries:    make(map[int][]fakeDLQRecord),
		outboxPending: make(map[int64][]domain.Event),
		bridged:       make(map[int]int64),
	}
}

func (s *fakeTriggerStreamStore) Cmdable(_ context.Context, _ string) (redis.Cmdable, error) {
	return &fakeTriggerStreamCmdable{store: s}, nil
}

func (s *fakeTriggerStreamStore) Pending(_ context.Context, shard int64, _ string, limit int) ([]domain.Event, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	evs := s.outboxPending[shard]
	if len(evs) > limit {
		evs = evs[:limit]
	}
	return append([]domain.Event(nil), evs...), nil
}

func (s *fakeTriggerStreamStore) BridgeToStream(_ context.Context, shard int, events []domain.Event, _ int64) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	streamKey, err := redisstore.OutboxStreamKey(shard)
	if err != nil {
		return 0, err
	}
	for i, ev := range events {
		raw, _ := json.Marshal(ev)
		s.streams[streamKey] = append(s.streams[streamKey], redis.XMessage{
			ID:     "1700000000000-" + string(rune('0'+i)),
			Values: map[string]any{"event_id": ev.ID, "event_type": ev.Type, "payload": string(raw)},
		})
	}
	s.outboxPending[int64(shard)] = nil
	s.bridged[shard] += int64(len(events))
	return int64(len(events)), nil
}

func (s *fakeTriggerStreamStore) DeadLetterTriggerEvent(_ context.Context, shard int, _ string, msgID string, _ int64, eventID, eventType, _, reason string, deliveryCount int64) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	streamKey, _ := redisstore.OutboxStreamKey(shard)
	s.acked[streamKey] = append(s.acked[streamKey], msgID)
	s.dlqEntries[shard] = append(s.dlqEntries[shard], fakeDLQRecord{
		msgID: msgID, eventID: eventID, eventType: eventType, reason: reason, deliveryCount: deliveryCount,
	})
	return "1700000000001-0", nil
}

type fakeTriggerStreamCmdable struct {
	redis.Cmdable
	store *fakeTriggerStreamStore
}

func (c *fakeTriggerStreamCmdable) XGroupCreateMkStream(_ context.Context, stream, group, start string) *redis.StatusCmd {
	cmd := redis.NewStatusCmd(context.Background())
	c.store.mu.Lock()
	defer c.store.mu.Unlock()
	if c.store.groups[stream] == nil {
		c.store.groups[stream] = make(map[string]string)
	}
	if _, exists := c.store.groups[stream][group]; exists {
		cmd.SetErr(errors.New("BUSYGROUP Consumer Group name already exists"))
		return cmd
	}
	c.store.groups[stream][group] = start
	if start == "$" {
		// Creating a consumer group at "$" skips entries already present in the stream.
		c.store.streams[stream] = nil
	}
	cmd.SetVal("OK")
	return cmd
}

func (c *fakeTriggerStreamCmdable) XReadGroup(_ context.Context, a *redis.XReadGroupArgs) *redis.XStreamSliceCmd {
	cmd := redis.NewXStreamSliceCmd(context.Background())
	c.store.mu.Lock()
	defer c.store.mu.Unlock()
	stream := a.Streams[0]
	if _, ok := c.store.groups[stream][a.Group]; !ok {
		cmd.SetErr(errors.New("NOGROUP No such key or consumer group"))
		return cmd
	}
	msgs := c.store.streams[stream]
	if len(msgs) == 0 {
		cmd.SetErr(redis.Nil)
		return cmd
	}
	c.store.streams[stream] = nil
	c.store.pending[stream] = append(c.store.pending[stream], msgs...)
	if c.store.deliveryCount[stream] == nil {
		c.store.deliveryCount[stream] = make(map[string]int64)
	}
	for _, m := range msgs {
		c.store.deliveryCount[stream][m.ID]++
	}
	cmd.SetVal([]redis.XStream{{Stream: stream, Messages: msgs}})
	return cmd
}

func (c *fakeTriggerStreamCmdable) XAutoClaim(_ context.Context, a *redis.XAutoClaimArgs) *redis.XAutoClaimCmd {
	cmd := redis.NewXAutoClaimCmd(context.Background())
	c.store.mu.Lock()
	defer c.store.mu.Unlock()
	msgs := c.store.pending[a.Stream]
	if len(msgs) == 0 {
		cmd.SetVal(nil, "0-0")
		return cmd
	}
	c.store.pending[a.Stream] = nil
	if c.store.deliveryCount[a.Stream] == nil {
		c.store.deliveryCount[a.Stream] = make(map[string]int64)
	}
	for _, m := range msgs {
		c.store.deliveryCount[a.Stream][m.ID]++
	}
	cmd.SetVal(msgs, "0-0")
	return cmd
}

func (c *fakeTriggerStreamCmdable) XPendingExt(_ context.Context, a *redis.XPendingExtArgs) *redis.XPendingExtCmd {
	cmd := redis.NewXPendingExtCmd(context.Background())
	c.store.mu.Lock()
	defer c.store.mu.Unlock()
	var out []redis.XPendingExt
	for id, cnt := range c.store.deliveryCount[a.Stream] {
		out = append(out, redis.XPendingExt{ID: id, Consumer: a.Consumer, RetryCount: cnt})
	}
	cmd.SetVal(out)
	return cmd
}

func (c *fakeTriggerStreamCmdable) XAck(_ context.Context, stream, _ string, ids ...string) *redis.IntCmd {
	cmd := redis.NewIntCmd(context.Background())
	c.store.mu.Lock()
	defer c.store.mu.Unlock()
	c.store.acked[stream] = append(c.store.acked[stream], ids...)
	cmd.SetVal(int64(len(ids)))
	return cmd
}

func (c *fakeTriggerStreamCmdable) XInfoGroups(ctx context.Context, stream string) *redis.XInfoGroupsCmd {
	cmd := redis.NewXInfoGroupsCmd(ctx, stream)
	c.store.mu.Lock()
	defer c.store.mu.Unlock()
	if c.store.failInfoErr != nil {
		cmd.SetErr(c.store.failInfoErr)
		return cmd
	}
	var out []redis.XInfoGroup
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

func (c *fakeTriggerStreamCmdable) XLen(_ context.Context, key string) *redis.IntCmd {
	cmd := redis.NewIntCmd(context.Background())
	c.store.mu.Lock()
	defer c.store.mu.Unlock()
	if c.store.failXLenErr != nil {
		cmd.SetErr(c.store.failXLenErr)
		return cmd
	}
	var total int64
	for shard, entries := range c.store.dlqEntries {
		dlqKey, _ := redisstore.OutboxTriggerDLQKey(shard)
		if dlqKey == key {
			total = int64(len(entries))
		}
	}
	cmd.SetVal(total)
	return cmd
}

type stubBatchEvaluator struct {
	fn func(ctx context.Context, events []domain.Event) ([]InternalEventEvalOutcome, error)
}

func (s stubBatchEvaluator) EvaluateInternalEventsBatch(ctx context.Context, events []domain.Event) ([]InternalEventEvalOutcome, error) {
	return s.fn(ctx, events)
}

func validTriggerStreamConfig() EventTriggerStreamConfig {
	return EventTriggerStreamConfig{
		EventShardCount:       16,
		Shards:                []int{0},
		StreamGroup:           "chef-event-triggers",
		ConsumerName:          "chef-server-1",
		OutboxPollInterval:    10 * time.Millisecond,
		OutboxBatchSize:       32,
		StreamMaxLen:          1000,
		StreamReadBlock:       10 * time.Millisecond,
		StreamReadBatchSize:   16,
		StreamClaimMinIdle:    50 * time.Millisecond,
		StreamClaimInterval:   20 * time.Millisecond,
		StreamClaimBatchSize:  16,
		MaxDeliveryAttempts:   3,
		BootstrapPolicy:       EventTriggerBootstrapTail,
		IdempotencyDoneTTL:    24 * time.Hour,
		DLQMaxLen:             100,
		WorkerShutdownTimeout: time.Second,
	}
}

func TestEventTriggerStreamConfigValidationFailClosed(t *testing.T) {
	base := EventTriggerStreamFileConfig{
		StreamGroup:             "chef-event-triggers",
		OutboxPollIntervalMS:    100,
		OutboxBatchSize:         64,
		StreamMaxLen:            10000,
		StreamReadBlockMS:       250,
		StreamReadBatchSize:     32,
		StreamClaimMinIdleMS:    30000,
		StreamClaimIntervalMS:   5000,
		StreamClaimBatchSize:    32,
		MaxDeliveryAttempts:     3,
		BootstrapPolicy:         "tail",
		BootstrapReplayWindowMS: 0,
		DLQMaxLen:               10000,
		WorkerShutdownTimeoutMS: 15000,
	}
	if err := base.Validate(86400000); err != nil {
		t.Fatalf("valid tail config rejected: %v", err)
	}
	if _, err := base.RuntimeConfig(16, "chef-server-1", 24*time.Hour); err != nil {
		t.Fatalf("RuntimeConfig rejected valid config: %v", err)
	}

	// Bounded replay within idempotency_done_ttl_ms succeeds; exceeding fails closed.
	bounded := base
	bounded.BootstrapPolicy = "bounded_replay"
	bounded.BootstrapReplayWindowMS = 60000
	if err := bounded.Validate(86400000); err != nil {
		t.Fatalf("valid bounded_replay rejected: %v", err)
	}
	bounded.BootstrapReplayWindowMS = 86400001
	if err := bounded.Validate(86400000); err == nil {
		t.Fatal("expected rejection when bootstrap_replay_window_ms > idempotency_done_ttl_ms")
	}
	bounded.BootstrapReplayWindowMS = 0
	if err := bounded.Validate(86400000); err == nil {
		t.Fatal("expected rejection when bounded_replay has 0 window")
	}

	badPolicy := base
	badPolicy.BootstrapPolicy = "beginning"
	if err := badPolicy.Validate(86400000); err == nil {
		t.Fatal("expected rejection for unknown bootstrap_policy")
	}
	badGroup := base
	badGroup.StreamGroup = "bad group"
	if err := badGroup.Validate(86400000); err == nil {
		t.Fatal("expected rejection for whitespace in stream_group")
	}
}

func TestEventTriggerStreamConsumerBootstrapOffsets(t *testing.T) {
	ctx := context.Background()
	clk := &testClock{now: time.UnixMilli(1700000060000).UTC()}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	// Tail policy creates group at "$".
	storeTail := newFakeTriggerStreamStore()
	cfgTail := validTriggerStreamConfig()
	wTail, err := NewEventTriggerStreamConsumer(cfgTail, EventTriggerStreamDeps{
		Slots: storeTail, Outbox: storeTail, Clock: clk, Logger: logger,
		Evaluator: stubBatchEvaluator{fn: func(context.Context, []domain.Event) ([]InternalEventEvalOutcome, error) { return nil, nil }},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := wTail.EnsureGroups(ctx); err != nil {
		t.Fatalf("EnsureGroups(tail): %v", err)
	}
	streamKey, _ := redisstore.OutboxStreamKey(0)
	if got := storeTail.groups[streamKey]["chef-event-triggers"]; got != "$" {
		t.Fatalf("tail startID = %q, want $", got)
	}

	// Bounded replay policy creates group at (now - window)-0.
	storeReplay := newFakeTriggerStreamStore()
	cfgReplay := validTriggerStreamConfig()
	cfgReplay.BootstrapPolicy = EventTriggerBootstrapBoundedReplay
	cfgReplay.BootstrapReplayWindow = 60 * time.Second
	wReplay, err := NewEventTriggerStreamConsumer(cfgReplay, EventTriggerStreamDeps{
		Slots: storeReplay, Outbox: storeReplay, Clock: clk, Logger: logger,
		Evaluator: stubBatchEvaluator{fn: func(context.Context, []domain.Event) ([]InternalEventEvalOutcome, error) { return nil, nil }},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := wReplay.EnsureGroups(ctx); err != nil {
		t.Fatalf("EnsureGroups(bounded_replay): %v", err)
	}
	if got := storeReplay.groups[streamKey]["chef-event-triggers"]; got != "1700000000000-0" {
		t.Fatalf("bounded_replay startID = %q, want 1700000000000-0", got)
	}
}

func TestEventTriggerStreamConsumerDLQReclaimAndMetrics(t *testing.T) {
	ctx := context.Background()
	clk := &testClock{now: time.UnixMilli(1700000000000).UTC()}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	store := newFakeTriggerStreamStore()
	cfg := validTriggerStreamConfig()
	cfg.MaxDeliveryAttempts = 2

	evGood := domain.Event{ID: "evt_01J00000000000000000000001", Type: "job.failed", Shard: 0}
	evPoison := domain.Event{ID: "evt_01J00000000000000000000002", Type: "job.dependency_failed", Shard: 0}
	store.outboxPending[0] = []domain.Event{evGood, evPoison}

	errEval := errors.New("trigger constraint violated")
	w, err := NewEventTriggerStreamConsumer(cfg, EventTriggerStreamDeps{
		Slots: store, Outbox: store, Clock: clk, Logger: logger,
		Evaluator: stubBatchEvaluator{fn: func(_ context.Context, events []domain.Event) ([]InternalEventEvalOutcome, error) {
			out := make([]InternalEventEvalOutcome, len(events))
			for i, ev := range events {
				out[i].EventID = ev.ID
				if ev.ID == evPoison.ID {
					out[i].Err = errEval
				}
			}
			return out, nil
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := w.EnsureGroups(ctx); err != nil {
		t.Fatal(err)
	}
	bridged, err := w.BridgeShard(ctx, 0)
	if err != nil || bridged != 2 {
		t.Fatalf("BridgeShard = %d, %v; want 2, nil", bridged, err)
	}

	// First consume: evGood acked, evPoison fails (attempt 1 < 2) and stays pending.
	processed, err := w.ConsumeShard(ctx, 0)
	if processed != 1 || !errors.Is(err, errEval) {
		t.Fatalf("ConsumeShard = %d, %v; want 1, errEval", processed, err)
	}
	if len(store.dlqEntries[0]) != 0 {
		t.Fatalf("expected 0 DLQ entries after attempt 1, got %d", len(store.dlqEntries[0]))
	}

	// Keep only the unacked poison message in pending for XAUTOCLAIM.
	streamKey, _ := redisstore.OutboxStreamKey(0)
	store.mu.Lock()
	store.pending[streamKey] = store.pending[streamKey][1:]
	store.mu.Unlock()

	// Reclaim: deliveryCount becomes 2 >= MaxDeliveryAttempts (2) -> moves to DLQ + XACK.
	reclaimed, err := w.ReclaimShard(ctx, 0)
	if reclaimed != 1 || !errors.Is(err, errEval) {
		t.Fatalf("ReclaimShard = %d, %v; want 1, errEval", reclaimed, err)
	}
	if len(store.dlqEntries[0]) != 1 || store.dlqEntries[0][0].eventID != evPoison.ID || store.dlqEntries[0][0].deliveryCount != 2 {
		t.Fatalf("unexpected DLQ entries: %+v", store.dlqEntries[0])
	}

	// Verify Prometheus metrics exposition includes lag, reclaimed, eval_errors, and dlq_depth.
	var sb strings.Builder
	w.WriteMetrics(ctx, &sb)
	prom := sb.String()
	for _, want := range []string{
		`chef_control_event_trigger_scrape_error{scope="stream_lag"} 0`,
		`chef_control_event_trigger_scrape_error{scope="dlq_depth"} 0`,
		`chef_control_event_trigger_stream_lag{shard="0"} 0`,
		`chef_control_event_trigger_reclaimed_total{shard="0"} 1`,
		`chef_control_event_trigger_eval_errors_total{reason="eval_error",shard="0"} 2`,
		`chef_control_event_trigger_dlq_routed_total{shard="0"} 1`,
		`chef_control_event_trigger_dlq_depth{shard="0"} 1`,
	} {
		if !strings.Contains(prom, want) {
			t.Fatalf("missing metric line %q in:\n%s", want, prom)
		}
	}
}

func TestEventTriggerStreamConfigValidationErrors(t *testing.T) {
	baseFile := EventTriggerStreamFileConfig{
		StreamGroup:             "chef-event-triggers",
		OutboxPollIntervalMS:    100,
		OutboxBatchSize:         10,
		StreamMaxLen:            1000,
		StreamReadBlockMS:       50,
		StreamReadBatchSize:     10,
		StreamClaimMinIdleMS:    500,
		StreamClaimIntervalMS:   200,
		StreamClaimBatchSize:    10,
		MaxDeliveryAttempts:     3,
		BootstrapPolicy:         string(EventTriggerBootstrapTail),
		BootstrapReplayWindowMS: 0,
		DLQMaxLen:               100,
		WorkerShutdownTimeoutMS: 1000,
	}
	fileCases := []struct {
		name   string
		mutate func(*EventTriggerStreamFileConfig)
		ttlMS  int64
	}{
		{"bad_group", func(c *EventTriggerStreamFileConfig) { c.StreamGroup = "bad group" }, 60000},
		{"bad_outbox", func(c *EventTriggerStreamFileConfig) { c.OutboxPollIntervalMS = 0 }, 60000},
		{"bad_read", func(c *EventTriggerStreamFileConfig) { c.StreamReadBatchSize = 0 }, 60000},
		{"bad_claim", func(c *EventTriggerStreamFileConfig) { c.StreamClaimMinIdleMS = 0 }, 60000},
		{"bad_dlq", func(c *EventTriggerStreamFileConfig) { c.DLQMaxLen = 0 }, 60000},
		{"bad_policy", func(c *EventTriggerStreamFileConfig) { c.BootstrapPolicy = "bogus" }, 60000},
		{"neg_replay", func(c *EventTriggerStreamFileConfig) { c.BootstrapReplayWindowMS = -1 }, 60000},
		{"zero_bounded_replay", func(c *EventTriggerStreamFileConfig) {
			c.BootstrapPolicy = string(EventTriggerBootstrapBoundedReplay)
			c.BootstrapReplayWindowMS = 0
		}, 60000},
		{"bad_ttl", func(*EventTriggerStreamFileConfig) {}, 0},
		{"replay_exceeds_ttl", func(c *EventTriggerStreamFileConfig) { c.BootstrapReplayWindowMS = 70000 }, 60000},
		{"poll_overflow", func(c *EventTriggerStreamFileConfig) { c.OutboxPollIntervalMS = streamworker.MaxDurationMillis + 1 }, 60000},
		{"read_block_overflow", func(c *EventTriggerStreamFileConfig) { c.StreamReadBlockMS = streamworker.MaxDurationMillis + 1 }, 60000},
		{"claim_idle_overflow", func(c *EventTriggerStreamFileConfig) { c.StreamClaimMinIdleMS = streamworker.MaxDurationMillis + 1 }, 60000},
		{"claim_interval_overflow", func(c *EventTriggerStreamFileConfig) { c.StreamClaimIntervalMS = streamworker.MaxDurationMillis + 1 }, 60000},
		{"shutdown_overflow", func(c *EventTriggerStreamFileConfig) { c.WorkerShutdownTimeoutMS = streamworker.MaxDurationMillis + 1 }, 60000},
		{"replay_window_overflow", func(c *EventTriggerStreamFileConfig) { c.BootstrapReplayWindowMS = streamworker.MaxDurationMillis + 1 }, streamworker.MaxDurationMillis + 1},
	}
	for _, tc := range fileCases {
		cfg := baseFile
		tc.mutate(&cfg)
		if err := cfg.Validate(tc.ttlMS); err == nil {
			t.Fatalf("file config case %s: expected error, got nil", tc.name)
		}
	}

	rtCases := []struct {
		name   string
		mutate func(*EventTriggerStreamConfig)
	}{
		{"bad_shard_count", func(c *EventTriggerStreamConfig) { c.EventShardCount = 0 }},
		{"bad_group", func(c *EventTriggerStreamConfig) { c.StreamGroup = "" }},
		{"bad_consumer", func(c *EventTriggerStreamConfig) { c.ConsumerName = "bad\nname" }},
		{"bad_outbox", func(c *EventTriggerStreamConfig) { c.OutboxBatchSize = 0 }},
		{"bad_read", func(c *EventTriggerStreamConfig) { c.StreamReadBlock = 0 }},
		{"bad_claim", func(c *EventTriggerStreamConfig) { c.StreamClaimBatchSize = 0 }},
		{"bad_shutdown", func(c *EventTriggerStreamConfig) { c.WorkerShutdownTimeout = 0 }},
		{"bad_policy", func(c *EventTriggerStreamConfig) { c.BootstrapPolicy = "nope" }},
		{"neg_replay", func(c *EventTriggerStreamConfig) { c.BootstrapReplayWindow = -time.Second }},
		{"zero_bounded", func(c *EventTriggerStreamConfig) {
			c.BootstrapPolicy = EventTriggerBootstrapBoundedReplay
			c.BootstrapReplayWindow = 0
		}},
		{"bad_ttl", func(c *EventTriggerStreamConfig) { c.IdempotencyDoneTTL = 0 }},
		{"replay_gt_ttl", func(c *EventTriggerStreamConfig) { c.BootstrapReplayWindow = c.IdempotencyDoneTTL + time.Second }},
		{"shard_oob", func(c *EventTriggerStreamConfig) { c.Shards = []int{99} }},
		{"shard_dup", func(c *EventTriggerStreamConfig) { c.Shards = []int{0, 0} }},
	}
	for _, tc := range rtCases {
		cfg := validTriggerStreamConfig()
		tc.mutate(&cfg)
		if err := cfg.Validate(); err == nil {
			t.Fatalf("runtime config case %s: expected error, got nil", tc.name)
		}
	}
}

func TestEventTriggerStreamDecodeBatchErrorAndHelpers(t *testing.T) {
	ctx := context.Background()
	clk := &testClock{now: time.UnixMilli(1700000000000).UTC()}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	store := newFakeTriggerStreamStore()
	cfg := validTriggerStreamConfig()
	cfg.MaxDeliveryAttempts = 2
	batchErr := errors.New("prefetch boom")

	w, err := NewEventTriggerStreamConsumer(cfg, EventTriggerStreamDeps{
		Slots: store, Outbox: store, Clock: clk, Logger: logger,
		Evaluator: stubBatchEvaluator{fn: func(_ context.Context, _ []domain.Event) ([]InternalEventEvalOutcome, error) {
			return nil, batchErr
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	rawEv, err := json.Marshal(domain.Event{ID: "evt_01J00000000000000000000009", Type: "job.failed", Shard: 0})
	if err != nil {
		t.Fatal(err)
	}
	msgs := []redis.XMessage{
		{ID: "1-0", Values: map[string]any{}},
		{ID: "2-0", Values: map[string]any{"payload": "{not-json"}},
		{ID: "3-0", Values: map[string]any{"payload": string(rawEv)}},
		{ID: "4-0", Values: map[string]any{"payload": string(rawEv)}},
	}
	counts := map[string]int64{"3-0": 3, "4-0": 2}
	cmdable, err := store.Cmdable(ctx, "{ev:0}:stream")
	if err != nil {
		t.Fatal(err)
	}
	processed, err := w.processMessages(ctx, cmdable, 0, "{ev:0}:stream", msgs, counts)
	if !errors.Is(err, batchErr) || processed != 4 {
		t.Fatalf("processMessages = %d, %v; want 4, batchErr", processed, err)
	}
	if len(store.dlqEntries[0]) != 4 {
		t.Fatalf("dlq entries = %d, want 4", len(store.dlqEntries[0]))
	}
	if !streamworker.IsNoGroupError(errors.New("NOGROUP No such key")) || streamworker.IsNoGroupError(nil) || streamworker.IsNoGroupError(errors.New("other")) {
		t.Fatal("unexpected IsNoGroupError classification")
	}
	parent, cancel := context.WithCancel(ctx)
	drainCtx, stopDrain := streamworker.NewDrainContext(parent, 50*time.Millisecond)
	cancel()
	select {
	case <-drainCtx.Done():
	case <-time.After(time.Second):
		t.Fatal("drain context did not expire after parent cancel")
	}
	stopDrain()
}

func TestEventTriggerStreamRecoverMissingGroupReplaysExistingEntries(t *testing.T) {
	ctx := context.Background()
	clk := &testClock{now: time.UnixMilli(1700000000000).UTC()}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	store := newFakeTriggerStreamStore()
	cfg := validTriggerStreamConfig()
	cfg.BootstrapPolicy = EventTriggerBootstrapTail

	streamKey, err := redisstore.OutboxStreamKey(0)
	if err != nil {
		t.Fatal(err)
	}
	ev := domain.Event{
		ID:        "evt_01J00000000000000000000099",
		Type:      "job.succeeded",
		Shard:     0,
		CreatedAt: clk.Now(),
	}
	rawEv, err := json.Marshal(ev)
	if err != nil {
		t.Fatal(err)
	}
	store.streams[streamKey] = []redis.XMessage{{
		ID:     "1700000000000-0",
		Values: map[string]any{"event_id": ev.ID, "event_type": ev.Type, "payload": string(rawEv)},
	}}

	var evaluated []string
	w, err := NewEventTriggerStreamConsumer(cfg, EventTriggerStreamDeps{
		Slots:  store,
		Outbox: store,
		Clock:  clk,
		Logger: logger,
		Evaluator: stubBatchEvaluator{fn: func(_ context.Context, events []domain.Event) ([]InternalEventEvalOutcome, error) {
			outcomes := make([]InternalEventEvalOutcome, len(events))
			for i, e := range events {
				evaluated = append(evaluated, e.ID)
				outcomes[i] = InternalEventEvalOutcome{EventID: e.ID}
			}
			return outcomes, nil
		}},
	})
	if err != nil {
		t.Fatal(err)
	}

	processed, err := w.ConsumeShard(ctx, 0)
	if err != nil {
		t.Fatalf("ConsumeShard: %v", err)
	}
	if processed != 1 {
		t.Fatalf("processed = %d; want 1", processed)
	}
	if got := store.groups[streamKey][cfg.StreamGroup]; got != "0" {
		t.Fatalf("recovered group startID = %q; want %q", got, "0")
	}
	if len(evaluated) != 1 || evaluated[0] != ev.ID {
		t.Fatalf("evaluated = %v; want [%s]", evaluated, ev.ID)
	}
}
