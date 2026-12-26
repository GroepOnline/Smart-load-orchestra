package redisstore

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func TestOutboxStoreLifecycle(t *testing.T) {
	env := newControlTestEnv(t, 16)
	ctx := context.Background()

	if _, err := NewOutboxStore(nil, env.clock, 16, Pin{}); err == nil {
		t.Fatal("nil pin accepted")
	}
	if _, err := NewOutboxStore(env.pin, nil, 16, Pin{}); err == nil {
		t.Fatal("nil clock accepted")
	}
	if _, err := NewOutboxStore(env.pin, env.clock, 0, Pin{}); !errors.Is(err, ErrBadInput) {
		t.Fatalf("shardCount=0 err=%v", err)
	}

	now := env.clock.Now().UTC()
	ev1 := domain.Event{
		Envelope: domain.Envelope{ID: "evt_01ARZ3NDEKTSV4RRFFQ69G5FA1", SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		Type:     "job.queued",
		Shard:    3,
		Data:     map[string]any{"job_id": "job_1"},
	}
	ev2 := domain.Event{
		Envelope: domain.Envelope{ID: "evt_01ARZ3NDEKTSV4RRFFQ69G5FA2", SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		Type:     "job.queued",
		Shard:    3,
		Data:     map[string]any{"job_id": "job_2"},
	}
	ev3 := domain.Event{
		Envelope: domain.Envelope{ID: "evt_01ARZ3NDEKTSV4RRFFQ69G5FA3", SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		Type:     "system.paused",
		Shard:    7,
		Data:     map[string]any{"system_id": "sys_1"},
	}

	for _, ev := range []domain.Event{ev1, ev2, ev3} {
		if err := env.outbox.Append(ctx, ev); err != nil {
			t.Fatal(err)
		}
	}

	// Bounds checks
	badShard := ev1
	badShard.Shard = 15
	smallOutbox, err := NewOutboxStore(env.pin, env.clock, 4, Pin{})
	if err != nil {
		t.Fatal(err)
	}
	if err := smallOutbox.Append(ctx, badShard); !errors.Is(err, ErrBadInput) {
		t.Fatalf("out of range shard err=%v", err)
	}
	if _, err := env.outbox.Pending(ctx, 16, "", 10); !errors.Is(err, ErrBadInput) {
		t.Fatalf("Pending shard 16 err=%v", err)
	}
	if _, err := env.outbox.Pending(ctx, 3, "bad{id", 10); !errors.Is(err, ErrBadInput) {
		t.Fatalf("Pending bad afterID err=%v", err)
	}

	// Pending with cursor
	p1, err := env.outbox.Pending(ctx, 3, "", 1)
	if err != nil || len(p1) != 1 || p1[0].ID != ev1.ID {
		t.Fatalf("Pending 1 = %+v err=%v", p1, err)
	}
	p2, err := env.outbox.Pending(ctx, 3, ev1.ID, 5)
	if err != nil || len(p2) != 1 || p2[0].ID != ev2.ID {
		t.Fatalf("Pending 2 = %+v err=%v", p2, err)
	}

	// Ack cached shards (multiple shards in one Ack call — zero CROSSSLOT)
	if err := env.outbox.Ack(ctx, []string{ev1.ID, ev3.ID}); err != nil {
		t.Fatal(err)
	}
	rem3, err := env.outbox.Pending(ctx, 3, "", 10)
	if err != nil || len(rem3) != 1 || rem3[0].ID != ev2.ID {
		t.Fatalf("remaining shard 3 = %+v err=%v", rem3, err)
	}
	rem7, err := env.outbox.Pending(ctx, 7, "", 10)
	if err != nil || len(rem7) != 0 {
		t.Fatalf("remaining shard 7 = %+v err=%v", rem7, err)
	}

	// Ack via a fresh OutboxStore instance (empty cache -> single-slot shard probe)
	freshOutbox, err := NewOutboxStore(env.pin, env.clock, 16, Pin{})
	if err != nil {
		t.Fatal(err)
	}
	if err := freshOutbox.Ack(ctx, []string{ev2.ID}); err != nil {
		t.Fatal(err)
	}
	rem3, err = env.outbox.Pending(ctx, 3, "", 10)
	if err != nil || len(rem3) != 0 {
		t.Fatalf("after fresh Ack shard 3 = %+v err=%v", rem3, err)
	}
	if err := freshOutbox.Ack(ctx, nil); err != nil {
		t.Fatal(err)
	}
	if err := freshOutbox.Ack(ctx, []string{"bad{id"}); !errors.Is(err, ErrBadInput) {
		t.Fatalf("bad id Ack err=%v", err)
	}
	var badEv domain.Event
	if err := env.outbox.Append(ctx, badEv); err == nil {
		t.Fatal("invalid event accepted")
	}
	if _, err := env.outbox.Pending(ctx, 3, "", 0); !errors.Is(err, ErrBadInput) {
		t.Fatalf("Pending limit 0 err=%v", err)
	}
	empty, err := env.outbox.Pending(ctx, 9, "", 5)
	if err != nil || len(empty) != 0 {
		t.Fatalf("Pending empty=%v err=%v", empty, err)
	}
}

func TestOutboxBridgeRejectsInconsistentHalfStateBeforeWrites(t *testing.T) {
	env := newControlTestEnv(t, 16)
	ctx := context.Background()
	outbox, err := NewOutboxStore(env.pin, env.clock, 16, Pin{Local: 1, Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	now := env.clock.Now().UTC()
	ev := domain.Event{
		Envelope: domain.Envelope{ID: "evt_01ARZ3NDEKTSV4RRFFQ69G5FC1", SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		Type:     "job.queued",
		Shard:    3,
		Data:     map[string]any{"job_id": "job_inconsistent"},
	}
	if err := outbox.Append(ctx, ev); err != nil {
		t.Fatal(err)
	}
	itemsKey, err := OutboxItemsKey(3)
	if err != nil {
		t.Fatal(err)
	}
	pendingKey, err := OutboxPendingKey(3)
	if err != nil {
		t.Fatal(err)
	}
	streamKey, err := OutboxStreamKey(3)
	if err != nil {
		t.Fatal(err)
	}
	metaKey, err := OutboxStreamMetaKey(3)
	if err != nil {
		t.Fatal(err)
	}
	env.fake.mu.Lock()
	delete(env.fake.zsets[pendingKey], ev.ID)
	storedPayload := env.fake.db[itemsKey][ev.ID]
	env.fake.mu.Unlock()

	if _, err := outbox.BridgeToStream(ctx, 3, []domain.Event{ev}, 100); err == nil || !strings.Contains(err.Error(), "ERR_OUTBOX_INCONSISTENT") {
		t.Fatalf("err=%v, want ERR_OUTBOX_INCONSISTENT", err)
	}
	env.fake.mu.Lock()
	defer env.fake.mu.Unlock()
	if got := env.fake.db[itemsKey][ev.ID]; got != storedPayload {
		t.Fatalf("items payload mutated after rejected bridge: %q", got)
	}
	if len(env.fake.streams[streamKey]) != 0 {
		t.Fatalf("stream mutated after rejected bridge: %v", env.fake.streams[streamKey])
	}
	if got := env.fake.db[metaKey]["last_id"]; got != "" {
		t.Fatalf("stream metadata mutated after rejected bridge: %q", got)
	}
}

func TestOutboxBridgeToStreamAtomicAndPinned(t *testing.T) {
	env := newControlTestEnv(t, 16)
	ctx := context.Background()
	writePin := Pin{Local: 1, Timeout: time.Second}
	outbox, err := NewOutboxStore(env.pin, env.clock, 16, writePin)
	if err != nil {
		t.Fatal(err)
	}

	now := env.clock.Now().UTC()
	ev1 := domain.Event{
		Envelope: domain.Envelope{ID: "evt_01ARZ3NDEKTSV4RRFFQ69G5FB1", SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		Type:     "job.queued",
		Shard:    3,
		Data:     map[string]any{"job_id": "job_bridge_1", "big": int64(9007199254740993)},
	}
	ev2 := domain.Event{
		Envelope: domain.Envelope{ID: "evt_01ARZ3NDEKTSV4RRFFQ69G5FB2", SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		Type:     "job.queued",
		Shard:    3,
		Data:     map[string]any{"job_id": "job_bridge_2"},
	}
	for _, ev := range []domain.Event{ev1, ev2} {
		if err := outbox.Append(ctx, ev); err != nil {
			t.Fatal(err)
		}
	}
	mismatch := ev2
	mismatch.Shard = 4
	if _, err := outbox.BridgeToStream(ctx, 3, []domain.Event{mismatch}, 100); !errors.Is(err, ErrBadInput) {
		t.Fatalf("mismatched shard err=%v", err)
	}
	if _, err := outbox.BridgeToStream(ctx, 16, []domain.Event{ev1}, 100); !errors.Is(err, ErrBadInput) {
		t.Fatalf("out of range shard err=%v", err)
	}
	if _, err := outbox.BridgeToStream(ctx, 3, nil, 100); !errors.Is(err, ErrBadInput) {
		t.Fatalf("empty bridge err=%v", err)
	}
	if _, err := outbox.BridgeToStream(ctx, 3, []domain.Event{ev1}, 0); !errors.Is(err, ErrBadInput) {
		t.Fatalf("non-positive stream max len err=%v", err)
	}

	var commands [][]string
	env.fake.onCommand = func(args []string) {
		commands = append(commands, append([]string(nil), args...))
	}
	bridged, err := outbox.BridgeToStream(ctx, 3, []domain.Event{ev1, ev2}, 100)
	if err != nil || bridged != 2 {
		t.Fatalf("bridged=%d err=%v", bridged, err)
	}
	again, err := outbox.BridgeToStream(ctx, 3, []domain.Event{ev1, ev2}, 100)
	if err != nil || again != 0 {
		t.Fatalf("idempotent bridge again=%d err=%v", again, err)
	}
	pending, err := outbox.Pending(ctx, 3, "", 10)
	if err != nil || len(pending) != 0 {
		t.Fatalf("pending after bridge=%v err=%v", pending, err)
	}

	streamKey, err := OutboxStreamKey(3)
	if err != nil {
		t.Fatal(err)
	}
	env.fake.mu.Lock()
	entries := append([]map[string]string(nil), env.fake.streams[streamKey]...)
	env.fake.mu.Unlock()
	if len(entries) != 2 {
		t.Fatalf("stream entries=%v, want 2", entries)
	}
	for i, ev := range []domain.Event{ev1, ev2} {
		entry := entries[i]
		if entry["event_id"] != ev.ID || entry["event_type"] != ev.Type || entry["payload"] == "" {
			t.Fatalf("stream entry %d=%v, want event %s", i, entry, ev.ID)
		}
		wantID := "1700000000000-" + strconv.Itoa(i)
		if entry["id"] != wantID {
			t.Fatalf("stream entry %d id=%q, want monotonic injected-clock id %q", i, entry["id"], wantID)
		}
	}
	if !strings.Contains(entries[0]["payload"], "9007199254740993") {
		t.Fatalf("bridge did not copy the stored payload byte-for-byte: %q", entries[0]["payload"])
	}

	sawBridgeEval := false
	sawWaitAOFAfterEval := false
	for i, args := range commands {
		if len(args) == 0 {
			continue
		}
		if strings.EqualFold(args[0], "XADD") || strings.EqualFold(args[0], "HDEL") || strings.EqualFold(args[0], "ZREM") {
			t.Fatalf("bridge used direct top-level write command %v", args)
		}
		if len(args) > 1 && strings.EqualFold(args[0], "EVALSHA") && strings.EqualFold(args[1], ControlOutboxBridge.SHA) {
			sawBridgeEval = true
			if i+1 < len(commands) && strings.EqualFold(commands[i+1][0], "WAITAOF") {
				sawWaitAOFAfterEval = true
			}
		}
	}
	if !sawBridgeEval {
		t.Fatalf("bridge script evalsha %s missing in commands %v", ControlOutboxBridge.SHA, commands)
	}
	if !sawWaitAOFAfterEval {
		t.Fatalf("WAITAOF after bridge evalsha missing in commands %v", commands)
	}
}

type fixedReplySlotProvider struct {
	reply any
}

func (p fixedReplySlotProvider) Run(context.Context, *Script, []string, []any, Pin) (any, error) {
	return p.reply, nil
}

func (p fixedReplySlotProvider) RangeByScore(context.Context, string, int64, int) ([]string, error) {
	return nil, errors.New("unexpected RangeByScore")
}

func (p fixedReplySlotProvider) Cmdable(context.Context, string) (redis.Cmdable, error) {
	return nil, errors.New("unexpected Cmdable")
}

func (p fixedReplySlotProvider) ScanSlot(context.Context, string, string, int64) ([]string, error) {
	return nil, errors.New("unexpected ScanSlot")
}

func TestOutboxBridgeRejectsOutOfRangeScriptCount(t *testing.T) {
	now := time.UnixMilli(1_700_000_000_000).UTC()
	ev := domain.Event{
		Envelope: domain.Envelope{ID: "evt_01ARZ3NDEKTSV4RRFFQ69G5FD1", SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		Type:     "job.queued",
		Shard:    3,
		Data:     map[string]any{"job_id": "job_bounded_bridge_count"},
	}
	for _, tc := range []struct {
		name  string
		reply int64
	}{
		{name: "negative", reply: -1},
		{name: "above_batch", reply: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			outbox, err := NewOutboxStore(fixedReplySlotProvider{reply: tc.reply}, newTestClock(), 16, Pin{Local: 1, Timeout: time.Second})
			if err != nil {
				t.Fatal(err)
			}
			got, err := outbox.BridgeToStream(context.Background(), 3, []domain.Event{ev}, 100)
			if err == nil || !strings.Contains(err.Error(), "invalid bridge count") {
				t.Fatalf("bridged=%d err=%v, want invalid bridge count", got, err)
			}
		})
	}
}

func TestOutboxBridgeLuaMaxLenAndSustainedWrites(t *testing.T) {
	// Verify the Lua script passes MAXLEN ~ to XADD and rejects invalid limits fail-closed.
	if !strings.Contains(ControlOutboxBridge.Src, "redis.call('XADD', KEYS[3], 'MAXLEN', '~'") {
		t.Fatal("control_outbox_bridge.lua must call XADD with MAXLEN ~")
	}
	if !strings.Contains(ControlOutboxBridge.Src, "stream_max_len < 1") {
		t.Fatal("control_outbox_bridge.lua must fail closed on stream_max_len < 1")
	}

	env := newControlTestEnv(t, 16)
	ctx := context.Background()
	writePin := Pin{Local: 1, Timeout: time.Second}
	outbox, err := NewOutboxStore(env.pin, env.clock, 16, writePin)
	if err != nil {
		t.Fatal(err)
	}

	keys, err := outboxBridgeKeys(3)
	if err != nil {
		t.Fatal(err)
	}
	for name, badArgs := range map[string][]any{
		"missing_limit":     {env.clock.Now().UnixMilli(), 1, "evt_1", "job.queued"},
		"zero_limit":        {env.clock.Now().UnixMilli(), 0, 1, "evt_1", "job.queued"},
		"negative_limit":    {env.clock.Now().UnixMilli(), -5, 1, "evt_1", "job.queued"},
		"non_numeric_limit": {env.clock.Now().UnixMilli(), "abc", 1, "evt_1", "job.queued"},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := env.pin.Run(ctx, ControlOutboxBridge, keys, badArgs, writePin); !errors.Is(translateControl(err), ErrBadInput) {
				t.Fatalf("bad limit %s err=%v, want ErrBadInput", name, err)
			}
		})
	}

	// Sustained writes with streamMaxLen=5 must keep the stream bounded at <= 5 entries.
	const maxLen int64 = 5
	const crockford = "0123456789ABCDEFGHJKMNPQRSTVWXYZ"
	now := env.clock.Now().UTC()
	var lastID string
	for i := 0; i < 20; i++ {
		lastID = "evt_01ARZ3NDEKTSV4RRFFQ69G5FA" + string(crockford[i])
		ev := domain.Event{
			Envelope: domain.Envelope{
				ID:            lastID,
				SchemaVersion: domain.SchemaV1,
				Revision:      1,
				CreatedAt:     now,
				UpdatedAt:     now,
			},
			Type:  "job.queued",
			Shard: 3,
			Data:  map[string]any{"seq": i},
		}
		if err := outbox.Append(ctx, ev); err != nil {
			t.Fatalf("append %d: %v", i, err)
		}
		bridged, err := outbox.BridgeToStream(ctx, 3, []domain.Event{ev}, maxLen)
		if err != nil || bridged != 1 {
			t.Fatalf("bridge %d: bridged=%d err=%v", i, bridged, err)
		}
	}

	streamKey, err := OutboxStreamKey(3)
	if err != nil {
		t.Fatal(err)
	}
	env.fake.mu.Lock()
	entries := append([]map[string]string(nil), env.fake.streams[streamKey]...)
	env.fake.mu.Unlock()
	if int64(len(entries)) != maxLen {
		t.Fatalf("stream len=%d, want %d", len(entries), maxLen)
	}
	if entries[len(entries)-1]["event_id"] != lastID {
		t.Fatalf("newest stream entry=%v, want %s", entries[len(entries)-1], lastID)
	}
}
