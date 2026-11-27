package redisstore

import (
	"context"
	"errors"
	"testing"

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
