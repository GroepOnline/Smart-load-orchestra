package redisstore_test

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"

	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore/redistest"
)

func TestOutboxStoreLifecycle(t *testing.T) {
	env := newControlTestEnv(t, 16)
	ctx := context.Background()

	if _, err := redisstore.NewOutboxStore(nil, env.clock, 16, redisstore.Pin{}); err == nil {
		t.Fatal("nil pin accepted")
	}
	if _, err := redisstore.NewOutboxStore(env.pin, nil, 16, redisstore.Pin{}); err == nil {
		t.Fatal("nil clock accepted")
	}
	if _, err := redisstore.NewOutboxStore(env.pin, env.clock, 0, redisstore.Pin{}); !errors.Is(err, redisstore.ErrBadInput) {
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
	smallOutbox, err := redisstore.NewOutboxStore(env.pin, env.clock, 4, redisstore.Pin{})
	if err != nil {
		t.Fatal(err)
	}
	if err := smallOutbox.Append(ctx, badShard); !errors.Is(err, redisstore.ErrBadInput) {
		t.Fatalf("out of range shard err=%v", err)
	}
	if _, err := env.outbox.Pending(ctx, 16, "", 10); !errors.Is(err, redisstore.ErrBadInput) {
		t.Fatalf("Pending shard 16 err=%v", err)
	}
	if _, err := env.outbox.Pending(ctx, 3, "bad{id", 10); !errors.Is(err, redisstore.ErrBadInput) {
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
	freshOutbox, err := redisstore.NewOutboxStore(env.pin, env.clock, 16, redisstore.Pin{})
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
	if err := freshOutbox.Ack(ctx, []string{"bad{id"}); !errors.Is(err, redisstore.ErrBadInput) {
		t.Fatalf("bad id Ack err=%v", err)
	}
	var badEv domain.Event
	if err := env.outbox.Append(ctx, badEv); err == nil {
		t.Fatal("invalid event accepted")
	}
	if _, err := env.outbox.Pending(ctx, 3, "", 0); !errors.Is(err, redisstore.ErrBadInput) {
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
	outbox, err := redisstore.NewOutboxStore(env.pin, env.clock, 16, redisstore.Pin{Local: 1, Timeout: time.Second})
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
	itemsKey, err := redisstore.OutboxItemsKey(3)
	if err != nil {
		t.Fatal(err)
	}
	pendingKey, err := redisstore.OutboxPendingKey(3)
	if err != nil {
		t.Fatal(err)
	}
	streamKey, err := redisstore.OutboxStreamKey(3)
	if err != nil {
		t.Fatal(err)
	}
	metaKey, err := redisstore.OutboxStreamMetaKey(3)
	if err != nil {
		t.Fatal(err)
	}
	var storedPayload string
	env.fake.WithLock(func(st *redistest.State) {
		delete(st.ZSetRead(pendingKey), ev.ID)
		storedPayload = st.HashRead(itemsKey)[ev.ID]
	})

	if _, err := outbox.BridgeToStream(ctx, 3, []domain.Event{ev}); err == nil || !strings.Contains(err.Error(), "ERR_OUTBOX_INCONSISTENT") {
		t.Fatalf("err=%v, want ERR_OUTBOX_INCONSISTENT", err)
	}
	if got, _ := env.fake.HashGet(itemsKey, ev.ID); got != storedPayload {
		t.Fatalf("items payload mutated after rejected bridge: %q", got)
	}
	if entries := env.fake.StreamEntries(streamKey); len(entries) != 0 {
		t.Fatalf("stream mutated after rejected bridge: %v", entries)
	}
	if got, _ := env.fake.HashGet(metaKey, "last_id"); got != "" {
		t.Fatalf("stream metadata mutated after rejected bridge: %q", got)
	}
}

func TestOutboxBridgeToStreamAtomicAndPinned(t *testing.T) {
	env := newControlTestEnv(t, 16)
	ctx := context.Background()
	writePin := redisstore.Pin{Local: 1, Timeout: time.Second}
	outbox, err := redisstore.NewOutboxStore(env.pin, env.clock, 16, writePin)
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
	if _, err := outbox.BridgeToStream(ctx, 3, []domain.Event{mismatch}); !errors.Is(err, redisstore.ErrBadInput) {
		t.Fatalf("mismatched shard err=%v", err)
	}
	if _, err := outbox.BridgeToStream(ctx, 16, []domain.Event{ev1}); !errors.Is(err, redisstore.ErrBadInput) {
		t.Fatalf("out of range shard err=%v", err)
	}
	if _, err := outbox.BridgeToStream(ctx, 3, nil); !errors.Is(err, redisstore.ErrBadInput) {
		t.Fatalf("empty bridge err=%v", err)
	}

	var commands [][]string
	env.fake.SetOnCommand(func(_ *redistest.State, args []string) {
		commands = append(commands, append([]string(nil), args...))
	})
	bridged, err := outbox.BridgeToStream(ctx, 3, []domain.Event{ev1, ev2})
	if err != nil || bridged != 2 {
		t.Fatalf("bridged=%d err=%v", bridged, err)
	}
	again, err := outbox.BridgeToStream(ctx, 3, []domain.Event{ev1, ev2})
	if err != nil || again != 0 {
		t.Fatalf("idempotent bridge again=%d err=%v", again, err)
	}
	pending, err := outbox.Pending(ctx, 3, "", 10)
	if err != nil || len(pending) != 0 {
		t.Fatalf("pending after bridge=%v err=%v", pending, err)
	}

	streamKey, err := redisstore.OutboxStreamKey(3)
	if err != nil {
		t.Fatal(err)
	}
	entries := env.fake.StreamEntries(streamKey)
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
		if len(args) > 1 && strings.EqualFold(args[0], "EVALSHA") && strings.EqualFold(args[1], redisstore.ControlOutboxBridge.SHA) {
			sawBridgeEval = true
			if i+1 < len(commands) && strings.EqualFold(commands[i+1][0], "WAITAOF") {
				sawWaitAOFAfterEval = true
			}
		}
	}
	if !sawBridgeEval {
		t.Fatalf("bridge script evalsha %s missing in commands %v", redisstore.ControlOutboxBridge.SHA, commands)
	}
	if !sawWaitAOFAfterEval {
		t.Fatalf("WAITAOF after bridge evalsha missing in commands %v", commands)
	}
}

type fixedReplySlotProvider struct {
	reply any
}

func (p fixedReplySlotProvider) Run(context.Context, *redisstore.Script, []string, []any, redisstore.Pin) (any, error) {
	return p.reply, nil
}

func (p fixedReplySlotProvider) RangeByScore(context.Context, string, int64, int) ([]string, error) {
	return nil, errors.New("unexpected RangeByScore")
}

func (p fixedReplySlotProvider) Cmdable(context.Context, string) (redis.Cmdable, error) {
	return nil, errors.New("unexpected Cmdable")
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
			outbox, err := redisstore.NewOutboxStore(fixedReplySlotProvider{reply: tc.reply}, newTestClock(), 16, redisstore.Pin{Local: 1, Timeout: time.Second})
			if err != nil {
				t.Fatal(err)
			}
			got, err := outbox.BridgeToStream(context.Background(), 3, []domain.Event{ev})
			if err == nil || !strings.Contains(err.Error(), "invalid bridge count") {
				t.Fatalf("bridged=%d err=%v, want invalid bridge count", got, err)
			}
		})
	}
}
