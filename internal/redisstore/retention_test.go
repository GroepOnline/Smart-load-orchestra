package redisstore

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func TestEntityStoreReapEventsRemovesAllIndexesAndAdvancesFloor(t *testing.T) {
	ctx := context.Background()
	env := newControlTestEnv(t, 1)

	makeEvent := func(id, evType, jobID string) json.RawMessage {
		ev := map[string]any{
			"id":   id,
			"type": evType,
			"data": map[string]any{"job_id": jobID},
		}
		raw, _ := json.Marshal(ev)
		return raw
	}

	ids := []string{
		"evt_00000000000000000000000001",
		"evt_00000000000000000000000002",
		"evt_00000000000000000000000003",
		"evt_00000000000000000000000004",
	}
	for i, id := range ids {
		if i > 0 {
			env.clock.Advance(time.Minute)
		}
		if err := env.entities.Create(ctx, domain.KindEvent, makeEvent(id, "job.started", "job_alpha")); err != nil {
			t.Fatalf("Create(%s): %v", id, err)
		}
	}

	// Currently at base+3m; advance +9m to base+12m. With MaxAge=10m and MaxEntries=10,
	// events 1 (0m) and 2 (1m) are expired while events 3 (2m) and 4 (3m) remain.
	env.clock.Advance(9 * time.Minute)
	res, err := env.entities.ReapEvents(ctx, EventRetentionConfig{
		MaxAge:     10 * time.Minute,
		MaxEntries: 10,
	}, 10)
	if err != nil {
		t.Fatalf("ReapEvents(age): %v", err)
	}
	if res.Reaped != 2 {
		t.Fatalf("reaped = %d, want 2", res.Reaped)
	}
	if res.FloorSeq != 2 || res.FloorID != ids[1] {
		t.Fatalf("floor = (%d, %q), want (2, %q)", res.FloorSeq, res.FloorID, ids[1])
	}

	// Verify durable floor in arrival:meta.
	floor, err := env.entities.EventRetentionFloor(ctx)
	if err != nil {
		t.Fatalf("EventRetentionFloor: %v", err)
	}
	if floor.FloorSeq != 2 || floor.FloorID != ids[1] || floor.UpdatedMs != env.clock.Now().UnixMilli() {
		t.Fatalf("durable floor = %+v, want seq=2 id=%q updated=%d", floor, ids[1], env.clock.Now().UnixMilli())
	}

	// Verify zero orphan keys for reaped events (ent, life, idx, idx:arrival, idx:type, idx:job).
	typeKey, _ := EventTypeIndexKey("job.started")
	jobKey, _ := EventJobIndexKey("job_alpha")
	idxKey, _ := EntityIndexKey(domain.KindEvent)
	for _, id := range ids[:2] {
		entKey, _ := EntitySlotKey(domain.KindEvent, id)
		lifeKey, _ := EntityLifecycleKey(domain.KindEvent, id)
		if _, exists := env.fake.db[entKey]; exists {
			t.Fatalf("reaped entity hash %s still exists", entKey)
		}
		if _, exists := env.fake.db[lifeKey]; exists {
			t.Fatalf("reaped lifecycle hash %s still exists", lifeKey)
		}
		if _, exists := env.fake.zset(idxKey)[id]; exists {
			t.Fatalf("reaped id %s still in :idx", id)
		}
		if _, exists := env.fake.zset(EventArrivalIndexKey())[id]; exists {
			t.Fatalf("reaped id %s still in :idx:arrival", id)
		}
		if _, exists := env.fake.zset(typeKey)[id]; exists {
			t.Fatalf("reaped id %s still in :idx:type", id)
		}
		if _, exists := env.fake.zset(jobKey)[id]; exists {
			t.Fatalf("reaped id %s still in :idx:job", id)
		}
	}

	// Now enforce MaxEntries=1 (excess pruning) while remaining 2 events are still within MaxAge.
	res, err = env.entities.ReapEvents(ctx, EventRetentionConfig{
		MaxAge:     time.Hour,
		MaxEntries: 1,
	}, 10)
	if err != nil {
		t.Fatalf("ReapEvents(excess): %v", err)
	}
	if res.Reaped != 1 || res.FloorSeq != 3 || res.FloorID != ids[2] {
		t.Fatalf("excess reap = %+v, want reaped=1 seq=3 id=%q", res, ids[2])
	}
	card, err := env.entities.EventIndexCard(ctx)
	if err != nil || card != 1 {
		t.Fatalf("EventIndexCard = %d err=%v, want 1", card, err)
	}
}

func TestEntityStoreReapDecisionTracesHonorsMinRetentionFloor(t *testing.T) {
	ctx := context.Background()
	env := newControlTestEnv(t, 1)

	makeTrace := func(id string) json.RawMessage {
		raw, _ := json.Marshal(map[string]any{"id": id, "job_id": "job_1"})
		return raw
	}

	// Create 2 old traces at base and 2 fresh traces at base+5m.
	for _, id := range []string{"trc_00000000000000000000000001", "trc_00000000000000000000000002"} {
		if err := env.entities.Create(ctx, domain.KindDecisionTrace, makeTrace(id)); err != nil {
			t.Fatalf("Create(%s): %v", id, err)
		}
	}
	env.clock.Advance(5 * time.Minute)
	for _, id := range []string{"trc_00000000000000000000000003", "trc_00000000000000000000000004"} {
		if err := env.entities.Create(ctx, domain.KindDecisionTrace, makeTrace(id)); err != nil {
			t.Fatalf("Create(%s): %v", id, err)
		}
	}

	// At base+5m+30s: old traces are 330s old (> minRetention 60s), fresh traces are 30s old (< minRetention 60s).
	// Even with MaxEntries=1, fresh traces MUST be preserved because they are within MinRetention!
	env.clock.Advance(30 * time.Second)
	reaped, _, err := env.entities.ReapDecisionTraces(ctx, DecisionTraceRetentionConfig{
		MaxAge:       10 * time.Minute,
		MaxEntries:   1,
		MinRetention: time.Minute,
	}, "", 10)
	if err != nil {
		t.Fatalf("ReapDecisionTraces: %v", err)
	}
	if reaped != 2 {
		t.Fatalf("reaped = %d, want 2 (only the 2 traces past minRetention)", reaped)
	}

	for _, id := range []string{"trc_00000000000000000000000001", "trc_00000000000000000000000002"} {
		entKey, _ := EntitySlotKey(domain.KindDecisionTrace, id)
		lifeKey, _ := EntityLifecycleKey(domain.KindDecisionTrace, id)
		if _, exists := env.fake.db[entKey]; exists {
			t.Fatalf("reaped trace %s entity hash still exists", id)
		}
		if _, exists := env.fake.db[lifeKey]; exists {
			t.Fatalf("reaped trace %s lifecycle hash still exists", id)
		}
	}
	for _, id := range []string{"trc_00000000000000000000000003", "trc_00000000000000000000000004"} {
		if _, _, err := env.entities.Load(ctx, domain.KindDecisionTrace, id); err != nil {
			t.Fatalf("protected trace %s should still exist: %v", id, err)
		}
	}
}

func TestRetentionConfigValidation(t *testing.T) {
	if err := (EventRetentionConfig{MaxAge: -1}).Validate(); !errors.Is(err, ErrBadInput) {
		t.Fatalf("negative event max age err = %v, want ErrBadInput", err)
	}
	if err := (EventRetentionConfig{MaxEntries: -1}).Validate(); !errors.Is(err, ErrBadInput) {
		t.Fatalf("negative event max entries err = %v, want ErrBadInput", err)
	}
	if err := (DecisionTraceRetentionConfig{MaxAge: -1}).Validate(); !errors.Is(err, ErrBadInput) {
		t.Fatalf("negative trace max age err = %v, want ErrBadInput", err)
	}
	if err := (DecisionTraceRetentionConfig{MaxEntries: -1}).Validate(); !errors.Is(err, ErrBadInput) {
		t.Fatalf("negative trace max entries err = %v, want ErrBadInput", err)
	}
	if err := (DecisionTraceRetentionConfig{MinRetention: -1}).Validate(); !errors.Is(err, ErrBadInput) {
		t.Fatalf("negative trace min retention err = %v, want ErrBadInput", err)
	}
	if err := (DecisionTraceRetentionConfig{MaxAge: time.Minute, MinRetention: 2 * time.Minute}).Validate(); !errors.Is(err, ErrBadInput) {
		t.Fatalf("min retention > max age err = %v, want ErrBadInput", err)
	}
}
