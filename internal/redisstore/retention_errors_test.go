package redisstore

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

type stubSlotClientProvider struct {
	SlotClientProvider
	cmdableErr error
	runFn      func(ctx context.Context, script *Script, keys []string, args []any, pin Pin) (any, error)
}

func (s *stubSlotClientProvider) Run(ctx context.Context, script *Script, keys []string, args []any, pin Pin) (any, error) {
	if s.runFn != nil {
		return s.runFn(ctx, script, keys, args, pin)
	}
	return s.SlotClientProvider.Run(ctx, script, keys, args, pin)
}

func (s *stubSlotClientProvider) Cmdable(ctx context.Context, key string) (redis.Cmdable, error) {
	if s.cmdableErr != nil {
		return nil, s.cmdableErr
	}
	return s.SlotClientProvider.Cmdable(ctx, key)
}

func TestReapEventsErrorPaths(t *testing.T) {
	ctx := context.Background()
	env := newControlTestEnv(t, 1)
	errSentinel := errors.New("boom")

	// 1. pin.Cmdable error in selectEventReapCandidates -> ReapEvents.
	failingStore, err := NewEntityStore(&stubSlotClientProvider{SlotClientProvider: env.pin, cmdableErr: errSentinel}, env.clock, Pin{})
	if err != nil {
		t.Fatalf("NewEntityStore: %v", err)
	}
	if _, err := failingStore.ReapEvents(ctx, EventRetentionConfig{MaxAge: time.Minute}, 5); !errors.Is(err, errSentinel) {
		t.Fatalf("Cmdable error = %v, want errSentinel", err)
	}
	if _, err := failingStore.EventIndexCard(ctx); !errors.Is(err, errSentinel) {
		t.Fatalf("EventIndexCard Cmdable error = %v, want errSentinel", err)
	}

	// 2. ZRANGE error on arrival index.
	env.fake.CommandError = func(args []string) *replyError {
		if len(args) >= 2 && strings.EqualFold(args[0], "ZRANGE") && args[1] == EventArrivalIndexKey() {
			return errReply("ERR arrival scan failed")
		}
		return nil
	}
	if _, err := env.entities.ReapEvents(ctx, EventRetentionConfig{MaxAge: time.Minute}, 5); err == nil {
		t.Fatal("expected error when arrival index ZRANGE fails")
	}

	// 3. ZRANGE error on canonical :idx fallback when arrival index is empty.
	idxKey, err := EntityIndexKey(domain.KindEvent)
	if err != nil {
		t.Fatalf("EntityIndexKey: %v", err)
	}
	env.fake.CommandError = func(args []string) *replyError {
		if len(args) >= 2 && strings.EqualFold(args[0], "ZRANGE") && args[1] == idxKey {
			return errReply("ERR canonical scan failed")
		}
		return nil
	}
	if _, err := env.entities.ReapEvents(ctx, EventRetentionConfig{MaxAge: time.Minute}, 5); err == nil {
		t.Fatal("expected error when canonical index ZRANGE fails")
	}
	env.fake.CommandError = nil

	// Seed one event for downstream error paths.
	evID := "evt_00000000000000000000000010"
	raw, _ := json.Marshal(map[string]any{"id": evID, "type": "job.started", "data": map[string]any{"job_id": "job_err"}})
	if err := env.entities.Create(ctx, domain.KindEvent, raw); err != nil {
		t.Fatalf("Create(event): %v", err)
	}

	// 4. LoadEventsBatch error (HGET fails).
	env.fake.CommandError = func(args []string) *replyError {
		if len(args) >= 1 && (strings.EqualFold(args[0], "HGET") || strings.EqualFold(args[0], "HMGET")) {
			return errReply("ERR load batch failed")
		}
		return nil
	}
	if _, err := env.entities.ReapEvents(ctx, EventRetentionConfig{MaxAge: time.Minute}, 5); err == nil {
		t.Fatal("expected error when LoadEventsBatch fails")
	}
	env.fake.CommandError = nil

	// 5. pin.Run error on ControlEventReap (advance clock so evID qualifies for eviction).
	env.clock.Advance(2 * time.Minute)
	runFailStore, err := NewEntityStore(&stubSlotClientProvider{
		SlotClientProvider: env.pin,
		runFn: func(context.Context, *Script, []string, []any, Pin) (any, error) {
			return nil, errSentinel
		},
	}, env.clock, Pin{})
	if err != nil {
		t.Fatalf("NewEntityStore(runFail): %v", err)
	}
	if _, err := runFailStore.ReapEvents(ctx, EventRetentionConfig{MaxAge: time.Minute}, 5); !errors.Is(err, errSentinel) {
		t.Fatalf("pin.Run error = %v, want errSentinel", err)
	}

	// 6. Invalid ID in arrival index triggers buildEventReapKeysAndArgs error.
	env.fake.ZSet(EventArrivalIndexKey())["bad{id}"] = 0
	if _, err := env.entities.ReapEvents(ctx, EventRetentionConfig{MaxAge: time.Minute}, 5); !errors.Is(err, ErrKey) {
		t.Fatalf("invalid id reap error = %v, want ErrKey", err)
	}
	delete(env.fake.ZSet(EventArrivalIndexKey()), "bad{id}")

	// 7. Corrupted JSON payload falls back to noop secondary index keys and still reaps.
	entKey, _ := EntitySlotKey(domain.KindEvent, evID)
	env.fake.Hash(entKey)["payload"] = "{not-valid-json"
	env.clock.Advance(2 * time.Hour)
	res, err := env.entities.ReapEvents(ctx, EventRetentionConfig{MaxAge: time.Minute}, 5)
	if err != nil {
		t.Fatalf("ReapEvents(corrupt payload): %v", err)
	}
	if res.Reaped != 1 {
		t.Fatalf("reaped = %d, want 1", res.Reaped)
	}
}

func TestReapDecisionTracesErrorPathsAndOrphanCleanup(t *testing.T) {
	ctx := context.Background()
	env := newControlTestEnv(t, 1)
	errSentinel := errors.New("trace-boom")

	traceIdxKey, err := EntityIndexKey(domain.KindDecisionTrace)
	if err != nil {
		t.Fatalf("EntityIndexKey: %v", err)
	}

	// 1. scanLexMembers error when ZRANGE fails.
	env.fake.CommandError = func(args []string) *replyError {
		if len(args) >= 2 && strings.EqualFold(args[0], "ZRANGE") && args[1] == traceIdxKey {
			return errReply("ERR trace scan failed")
		}
		return nil
	}
	if _, _, err := env.entities.ReapDecisionTraces(ctx, DecisionTraceRetentionConfig{MaxAge: time.Minute}, "", 5); err == nil {
		t.Fatal("expected error when trace index ZRANGE fails")
	}
	env.fake.CommandError = nil

	// 2. Invalid ID in trace index triggers EntitySlotKey error.
	env.fake.ZSet(traceIdxKey)["bad{trace}"] = 0
	if _, _, err := env.entities.ReapDecisionTraces(ctx, DecisionTraceRetentionConfig{MaxAge: time.Minute}, "", 5); !errors.Is(err, ErrKey) {
		t.Fatalf("invalid trace id err = %v, want ErrKey", err)
	}
	delete(env.fake.ZSet(traceIdxKey), "bad{trace}")

	// Seed one valid trace and one orphan index entry.
	traceID := "trc_00000000000000000000000020"
	raw, _ := json.Marshal(map[string]any{"id": traceID, "job_id": "job_trace"})
	if err := env.entities.Create(ctx, domain.KindDecisionTrace, raw); err != nil {
		t.Fatalf("Create(trace): %v", err)
	}

	// 3. pin.Run error on ControlDecisionTraceReap (advance clock so traceID qualifies for eviction).
	env.clock.Advance(2 * time.Minute)
	runFailStore, err := NewEntityStore(&stubSlotClientProvider{
		SlotClientProvider: env.pin,
		runFn: func(context.Context, *Script, []string, []any, Pin) (any, error) {
			return nil, errSentinel
		},
	}, env.clock, Pin{})
	if err != nil {
		t.Fatalf("NewEntityStore(runFail): %v", err)
	}
	if _, _, err := runFailStore.ReapDecisionTraces(ctx, DecisionTraceRetentionConfig{MaxAge: time.Minute}, "", 5); !errors.Is(err, errSentinel) {
		t.Fatalf("pin.Run error = %v, want errSentinel", err)
	}

	// 4. Malformed reply from ControlDecisionTraceReap triggers int64Reply error.
	badReplyStore, err := NewEntityStore(&stubSlotClientProvider{
		SlotClientProvider: env.pin,
		runFn: func(context.Context, *Script, []string, []any, Pin) (any, error) {
			return "not-an-int", nil
		},
	}, env.clock, Pin{})
	if err != nil {
		t.Fatalf("NewEntityStore(badReply): %v", err)
	}
	if _, _, err := badReplyStore.ReapDecisionTraces(ctx, DecisionTraceRetentionConfig{MaxAge: time.Minute}, "", 5); err == nil {
		t.Fatal("expected error for malformed int64 reply")
	}

	// 5. Orphan index entry (no entity hash) is cleaned up even before MinRetention.
	orphanID := "trc_00000000000000000000000000"
	env.fake.ZSet(traceIdxKey)[orphanID] = 0
	reaped, _, err := env.entities.ReapDecisionTraces(ctx, DecisionTraceRetentionConfig{
		MaxAge:       time.Hour,
		MinRetention: 10 * time.Minute,
	}, "", 10)
	if err != nil {
		t.Fatalf("ReapDecisionTraces(orphan): %v", err)
	}
	if reaped != 1 {
		t.Fatalf("reaped = %d, want 1 orphan", reaped)
	}
	if _, exists := env.fake.ZSet(traceIdxKey)[orphanID]; exists {
		t.Fatalf("orphan trace id %s still present in :idx", orphanID)
	}
}

func TestEventArrivalIndexAndRetentionFloorErrorPaths(t *testing.T) {
	ctx := context.Background()
	env := newControlTestEnv(t, 1)
	errSentinel := errors.New("slot-fail")

	failingStore, err := NewEntityStore(&stubSlotClientProvider{SlotClientProvider: env.pin, cmdableErr: errSentinel}, env.clock, Pin{})
	if err != nil {
		t.Fatalf("NewEntityStore: %v", err)
	}

	if _, err := failingStore.LatestEventArrivalSeq(ctx); !errors.Is(err, errSentinel) {
		t.Fatalf("LatestEventArrivalSeq Cmdable err = %v, want errSentinel", err)
	}
	if _, err := failingStore.EventArrivalIndexBackfillCompleted(ctx); !errors.Is(err, errSentinel) {
		t.Fatalf("EventArrivalIndexBackfillCompleted Cmdable err = %v, want errSentinel", err)
	}
	if _, err := failingStore.ScanEventArrivalEntries(ctx, 0, 5); !errors.Is(err, errSentinel) {
		t.Fatalf("ScanEventArrivalEntries Cmdable err = %v, want errSentinel", err)
	}
	if _, err := failingStore.BackfillEventArrivalIndex(ctx, 5); !errors.Is(err, errSentinel) {
		t.Fatalf("BackfillEventArrivalIndex Cmdable err = %v, want errSentinel", err)
	}
	if _, err := failingStore.EventRetentionFloor(ctx); !errors.Is(err, errSentinel) {
		t.Fatalf("EventRetentionFloor Cmdable err = %v, want errSentinel", err)
	}
	if _, err := failingStore.LatestEventID(ctx); !errors.Is(err, errSentinel) {
		t.Fatalf("LatestEventID Cmdable err = %v, want errSentinel", err)
	}

	// Command-level error paths on live fakeServer.
	env.fake.CommandError = func(args []string) *replyError {
		if len(args) == 0 {
			return nil
		}
		switch strings.ToUpper(args[0]) {
		case "HGET", "HMGET", "GET", "ZRANGE":
			return errReply("ERR injected command failure")
		default:
			return nil
		}
	}
	if _, err := env.entities.LatestEventArrivalSeq(ctx); err == nil {
		t.Fatal("expected error from LatestEventArrivalSeq on HGET failure")
	}
	if _, err := env.entities.EventArrivalIndexBackfillCompleted(ctx); err == nil {
		t.Fatal("expected error from EventArrivalIndexBackfillCompleted on GET failure")
	}
	if _, err := env.entities.ScanEventArrivalEntries(ctx, 0, 5); err == nil {
		t.Fatal("expected error from ScanEventArrivalEntries on ZRANGE failure")
	}
	if _, err := env.entities.EventRetentionFloor(ctx); err == nil {
		t.Fatal("expected error from EventRetentionFloor on HMGET failure")
	}
	if _, err := env.entities.LatestEventID(ctx); err == nil {
		t.Fatal("expected error from LatestEventID on ZRANGE failure")
	}
	env.fake.CommandError = nil

	// Malformed arrival seq in arrival:meta.
	env.fake.Hash(EventArrivalMetaKey())["seq"] = "not-a-seq"
	if _, err := env.entities.LatestEventArrivalSeq(ctx); !errors.Is(err, ErrBadInput) {
		t.Fatalf("malformed arrival seq err = %v, want ErrBadInput", err)
	}
	delete(env.fake.Hash(EventArrivalMetaKey()), "seq")

	// BackfillEventArrivalIndex error when entry or completion script fails.
	evID := "evt_00000000000000000000000030"
	raw, _ := json.Marshal(map[string]any{"id": evID, "type": "job.started"})
	if err := env.entities.Create(ctx, domain.KindEvent, raw); err != nil {
		t.Fatalf("Create(event): %v", err)
	}

	entryFailStore, err := NewEntityStore(&stubSlotClientProvider{
		SlotClientProvider: env.pin,
		runFn: func(ctx context.Context, script *Script, keys []string, args []any, pin Pin) (any, error) {
			if script.Name == ControlEventArrivalBackfillEntry.Name {
				return nil, errSentinel
			}
			return env.pin.Run(ctx, script, keys, args, pin)
		},
	}, env.clock, Pin{})
	if err != nil {
		t.Fatalf("NewEntityStore(entryFail): %v", err)
	}
	if _, err := entryFailStore.BackfillEventArrivalIndex(ctx, 5); !errors.Is(err, errSentinel) {
		t.Fatalf("BackfillEventArrivalIndex entry err = %v, want errSentinel", err)
	}

	badIntStore, err := NewEntityStore(&stubSlotClientProvider{
		SlotClientProvider: env.pin,
		runFn: func(ctx context.Context, script *Script, keys []string, args []any, pin Pin) (any, error) {
			if script.Name == ControlEventArrivalBackfillEntry.Name {
				return "bad-int", nil
			}
			return env.pin.Run(ctx, script, keys, args, pin)
		},
	}, env.clock, Pin{})
	if err != nil {
		t.Fatalf("NewEntityStore(badInt): %v", err)
	}
	if _, err := badIntStore.BackfillEventArrivalIndex(ctx, 5); err == nil {
		t.Fatal("expected error on non-int64 backfill entry reply")
	}

	completeFailStore, err := NewEntityStore(&stubSlotClientProvider{
		SlotClientProvider: env.pin,
		runFn: func(ctx context.Context, script *Script, keys []string, args []any, pin Pin) (any, error) {
			if script.Name == ControlEventArrivalBackfillComplete.Name {
				return nil, errSentinel
			}
			return env.pin.Run(ctx, script, keys, args, pin)
		},
	}, env.clock, Pin{})
	if err != nil {
		t.Fatalf("NewEntityStore(completeFail): %v", err)
	}
	if _, err := completeFailStore.BackfillEventArrivalIndex(ctx, 5); !errors.Is(err, errSentinel) {
		t.Fatalf("BackfillEventArrivalIndex complete err = %v, want errSentinel", err)
	}
}

func TestWebhookDLQPutAndReapBounds(t *testing.T) {
	ctx := context.Background()
	env := newControlTestEnv(t, 1)

	hashKey := "{dlq:sub_bounds}"
	idxKey := hashKey + ":idx"
	readyKey := hashKey + ":idx:ready"
	keys := []string{hashKey, idxKey, readyKey}

	// 1. Legacy 3-arg Put returns int64(1).
	reply, err := env.pin.Run(ctx, ControlWebhookDLQPut, keys, []any{
		"evt_1",
		`{"event_id":"evt_1"}`,
		"2026-01-01T00:00:00Z|evt_1",
	}, Pin{})
	if err != nil {
		t.Fatalf("DLQPut(3-arg): %v", err)
	}
	if got, err := int64Reply(reply); err != nil || got != 1 {
		t.Fatalf("DLQPut(3-arg) reply = (%d, %v), want 1", got, err)
	}

	// 2. 5-arg Put with cutoff_ts evicts expired evt_1 and inserts evt_2.
	reply, err = env.pin.Run(ctx, ControlWebhookDLQPut, keys, []any{
		"evt_2",
		`{"event_id":"evt_2"}`,
		"2026-01-02T00:00:00Z|evt_2",
		int64(2),
		"2026-01-01T12:00:00Z",
	}, Pin{})
	if err != nil {
		t.Fatalf("DLQPut(5-arg age): %v", err)
	}
	items, ok := reply.([]any)
	if !ok || len(items) != 2 {
		t.Fatalf("DLQPut(5-arg) reply = %#v, want 2-element slice", reply)
	}
	if evicted, err := int64Reply(items[1]); err != nil || evicted != 1 {
		t.Fatalf("DLQPut(5-arg age) evicted = (%d, %v), want 1", evicted, err)
	}
	if _, exists := env.fake.Hash(hashKey)["evt_1"]; exists {
		t.Fatal("expected expired evt_1 to be evicted from DLQ hash")
	}

	// 3. 5-arg Put exceeding max_entries=1 evicts evt_2 and retains newly inserted evt_3.
	reply, err = env.pin.Run(ctx, ControlWebhookDLQPut, keys, []any{
		"evt_3",
		`{"event_id":"evt_3"}`,
		"2026-01-02T01:00:00Z|evt_3",
		int64(1),
		"2026-01-01T12:00:00Z",
	}, Pin{})
	if err != nil {
		t.Fatalf("DLQPut(5-arg depth): %v", err)
	}
	items, ok = reply.([]any)
	if !ok || len(items) != 2 {
		t.Fatalf("DLQPut(5-arg depth) reply = %#v, want 2-element slice", reply)
	}
	if evicted, err := int64Reply(items[1]); err != nil || evicted != 1 {
		t.Fatalf("DLQPut(5-arg depth) evicted = (%d, %v), want 1", evicted, err)
	}
	if _, exists := env.fake.Hash(hashKey)["evt_3"]; !exists {
		t.Fatal("expected newly inserted evt_3 to remain in DLQ hash")
	}

	// 4. ControlWebhookDLQReap evicts expired evt_3 and clears ready marker when hash becomes empty.
	reapReply, err := env.pin.Run(ctx, ControlWebhookDLQReap, keys, []any{
		int64(10),
		"2026-01-03T00:00:00Z",
		int64(10),
	}, Pin{})
	if err != nil {
		t.Fatalf("DLQReap: %v", err)
	}
	if evicted, err := int64Reply(reapReply); err != nil || evicted != 1 {
		t.Fatalf("DLQReap evicted = (%d, %v), want 1", evicted, err)
	}
	if len(env.fake.Hash(hashKey)) != 0 {
		t.Fatalf("expected empty DLQ hash, got %d entries", len(env.fake.Hash(hashKey)))
	}
	if _, exists := env.fake.Hash(readyKey)["v"]; exists {
		t.Fatal("expected :idx:ready marker to be cleared when DLQ becomes empty")
	}

	// 5. Invalid args to ControlWebhookDLQReap return ERR_BAD_INPUT.
	if _, err := env.pin.Run(ctx, ControlWebhookDLQReap, keys, []any{int64(10), "", int64(0)}, Pin{}); err == nil {
		t.Fatal("expected error for limit=0 in DLQReap")
	}
}
