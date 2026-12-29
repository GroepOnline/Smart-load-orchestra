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

func TestReapEventsEdgeCasesAndCanonicalFallback(t *testing.T) {
	ctx := context.Background()
	env := newControlTestEnv(t, 1)

	if _, err := env.entities.ReapEvents(ctx, EventRetentionConfig{MaxAge: -1}, 10); !errors.Is(err, ErrBadInput) {
		t.Fatalf("invalid config err = %v, want ErrBadInput", err)
	}
	if _, err := env.entities.ReapEvents(ctx, EventRetentionConfig{MaxAge: time.Minute}, 0); !errors.Is(err, ErrBadInput) {
		t.Fatalf("zero limit err = %v, want ErrBadInput", err)
	}
	res, err := env.entities.ReapEvents(ctx, EventRetentionConfig{}, 10)
	if err != nil || res != (EventReapResult{}) {
		t.Fatalf("disabled retention = (%+v, %v), want zero result and nil err", res, err)
	}
	res, err = env.entities.ReapEvents(ctx, EventRetentionConfig{MaxAge: time.Minute}, 10)
	if err != nil || res != (EventReapResult{}) {
		t.Fatalf("empty store reap = (%+v, %v), want zero result and nil err", res, err)
	}

	// Simulate a legacy event present in canonical :idx without an :idx:arrival entry.
	legacyID := "evt_00000000000000000000000009"
	raw, _ := json.Marshal(map[string]any{"id": legacyID, "type": "job.finished"})
	if err := env.entities.Create(ctx, domain.KindEvent, raw); err != nil {
		t.Fatalf("Create(legacy): %v", err)
	}
	delete(env.fake.zset(EventArrivalIndexKey()), legacyID)

	env.clock.Advance(2 * time.Hour)
	res, err = env.entities.ReapEvents(ctx, EventRetentionConfig{MaxAge: time.Minute}, 10)
	if err != nil {
		t.Fatalf("ReapEvents(canonical fallback): %v", err)
	}
	if res.Reaped != 1 || res.FloorID != legacyID {
		t.Fatalf("canonical fallback reap = %+v, want reaped=1 floorID=%q", res, legacyID)
	}
}

func TestParseEventReapReply(t *testing.T) {
	got, err := parseEventReapReply([]any{int64(2), int64(5), "evt_5"})
	if err != nil {
		t.Fatalf("parseEventReapReply(valid): %v", err)
	}
	if got.Reaped != 2 || got.FloorSeq != 5 || got.FloorID != "evt_5" {
		t.Fatalf("parsed = %+v, want {2 5 evt_5}", got)
	}

	badReplies := []any{
		"not-a-slice",
		[]any{int64(1), int64(2)},
		[]any{"bad", int64(2), "evt_2"},
		[]any{int64(1), "bad", "evt_2"},
		[]any{int64(1), int64(2), int64(99)},
	}
	for i, reply := range badReplies {
		if _, err := parseEventReapReply(reply); err == nil {
			t.Fatalf("case %d: expected error for reply %#v", i, reply)
		}
	}
}

func TestReapDecisionTracesEdgeCasesAndCursorPagination(t *testing.T) {
	ctx := context.Background()
	env := newControlTestEnv(t, 1)

	if _, _, err := env.entities.ReapDecisionTraces(ctx, DecisionTraceRetentionConfig{MaxAge: -1}, "", 10); !errors.Is(err, ErrBadInput) {
		t.Fatalf("invalid config err = %v, want ErrBadInput", err)
	}
	if _, _, err := env.entities.ReapDecisionTraces(ctx, DecisionTraceRetentionConfig{MaxAge: time.Minute}, "", 0); !errors.Is(err, ErrBadInput) {
		t.Fatalf("zero limit err = %v, want ErrBadInput", err)
	}
	if _, _, err := env.entities.ReapDecisionTraces(ctx, DecisionTraceRetentionConfig{MaxAge: time.Minute}, "bad{cursor}", 10); !errors.Is(err, ErrBadInput) {
		t.Fatalf("invalid cursor err = %v, want ErrBadInput", err)
	}
	reaped, nextCursor, err := env.entities.ReapDecisionTraces(ctx, DecisionTraceRetentionConfig{}, "", 10)
	if err != nil || reaped != 0 || nextCursor != "" {
		t.Fatalf("disabled retention = (%d, %q, %v), want (0, \"\", nil)", reaped, nextCursor, err)
	}
	reaped, nextCursor, err = env.entities.ReapDecisionTraces(ctx, DecisionTraceRetentionConfig{MaxAge: time.Minute}, "trc_00000000000000000000000001", 10)
	if err != nil || reaped != 0 || nextCursor != "" {
		t.Fatalf("empty store reap = (%d, %q, %v), want (0, \"\", nil)", reaped, nextCursor, err)
	}

	for _, id := range []string{
		"trc_00000000000000000000000010",
		"trc_00000000000000000000000011",
		"trc_00000000000000000000000012",
	} {
		raw, _ := json.Marshal(map[string]any{"id": id, "job_id": "job_2"})
		if err := env.entities.Create(ctx, domain.KindDecisionTrace, raw); err != nil {
			t.Fatalf("Create(%s): %v", id, err)
		}
	}
	env.clock.Advance(2 * time.Hour)

	reaped, nextCursor, err = env.entities.ReapDecisionTraces(ctx, DecisionTraceRetentionConfig{
		MaxAge:       time.Minute,
		MinRetention: time.Second,
	}, "", 2)
	if err != nil {
		t.Fatalf("first page reap: %v", err)
	}
	if reaped != 2 || nextCursor != "trc_00000000000000000000000011" {
		t.Fatalf("first page = (%d, %q), want (2, trc_00000000000000000000000011)", reaped, nextCursor)
	}

	reaped, nextCursor, err = env.entities.ReapDecisionTraces(ctx, DecisionTraceRetentionConfig{
		MaxAge:       time.Minute,
		MinRetention: time.Second,
	}, nextCursor, 2)
	if err != nil {
		t.Fatalf("second page reap: %v", err)
	}
	if reaped != 1 || nextCursor != "" {
		t.Fatalf("second page = (%d, %q), want (1, \"\")", reaped, nextCursor)
	}
}

func TestEventRetentionFloorAndLatestEventIDEdgeCases(t *testing.T) {
	ctx := context.Background()
	env := newControlTestEnv(t, 1)

	floor, err := env.entities.EventRetentionFloor(ctx)
	if err != nil || floor != (EventRetentionFloor{}) {
		t.Fatalf("empty EventRetentionFloor = (%+v, %v), want zero", floor, err)
	}
	latest, err := env.entities.LatestEventID(ctx)
	if err != nil || latest != "" {
		t.Fatalf("empty LatestEventID = (%q, %v), want empty", latest, err)
	}

	for _, id := range []string{"evt_00000000000000000000000001", "evt_00000000000000000000000005"} {
		raw, _ := json.Marshal(map[string]any{"id": id, "type": "job.started"})
		if err := env.entities.Create(ctx, domain.KindEvent, raw); err != nil {
			t.Fatalf("Create(%s): %v", id, err)
		}
	}
	latest, err = env.entities.LatestEventID(ctx)
	if err != nil || latest != "evt_00000000000000000000000005" {
		t.Fatalf("LatestEventID = (%q, %v), want evt_00000000000000000000000005", latest, err)
	}

	meta := env.fake.hash(EventArrivalMetaKey())
	meta["retention_floor_seq"] = "not-a-number"
	if _, err := env.entities.EventRetentionFloor(ctx); !errors.Is(err, ErrBadInput) {
		t.Fatalf("malformed floor seq err = %v, want ErrBadInput", err)
	}
	meta["retention_floor_seq"] = "3"
	meta["retention_updated_ms"] = "-5"
	if _, err := env.entities.EventRetentionFloor(ctx); !errors.Is(err, ErrBadInput) {
		t.Fatalf("negative updated_ms err = %v, want ErrBadInput", err)
	}
}

func TestReapDecisionTracesCountCapPrunesOldestFirst(t *testing.T) {
	ctx := context.Background()
	env := newControlTestEnv(t, 1)

	// Older trace has a lexicographically larger ID than newer trace.
	rawOld, _ := json.Marshal(map[string]any{"id": "trc_0000000000000000000000000z"})
	if err := env.entities.Create(ctx, domain.KindDecisionTrace, rawOld); err != nil {
		t.Fatalf("Create(old): %v", err)
	}

	env.clock.Advance(100 * time.Second)
	rawNew, _ := json.Marshal(map[string]any{"id": "trc_0000000000000000000000000a"})
	if err := env.entities.Create(ctx, domain.KindDecisionTrace, rawNew); err != nil {
		t.Fatalf("Create(new): %v", err)
	}

	// Both traces are past MinRetention (60s) and within MaxAge (1h); MaxEntries=1 must prune trc_...z (oldest).
	env.clock.Advance(100 * time.Second)
	reaped, _, err := env.entities.ReapDecisionTraces(ctx, DecisionTraceRetentionConfig{
		MaxAge:       time.Hour,
		MaxEntries:   1,
		MinRetention: time.Minute,
	}, "", 10)
	if err != nil {
		t.Fatalf("ReapDecisionTraces: %v", err)
	}
	if reaped != 1 {
		t.Fatalf("reaped = %d, want 1", reaped)
	}
	if _, _, err := env.entities.Load(ctx, domain.KindDecisionTrace, "trc_0000000000000000000000000z"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected oldest trace trc_...z to be pruned, got err=%v", err)
	}
	if _, _, err := env.entities.Load(ctx, domain.KindDecisionTrace, "trc_0000000000000000000000000a"); err != nil {
		t.Fatalf("expected newer trace trc_...a to be retained, got err=%v", err)
	}
}

func TestReapEventsNonMonotonicIDsGuardFloorIDAndPairWithSeq(t *testing.T) {
	ctx := context.Background()
	env := newControlTestEnv(t, 1)

	// Arrival order: evt_...9 (seq 1), evt_...2 (seq 2), evt_...5 (seq 3).
	ids := []string{
		"evt_00000000000000000000000009",
		"evt_00000000000000000000000002",
		"evt_00000000000000000000000005",
	}
	for i, id := range ids {
		if i > 0 {
			env.clock.Advance(time.Second)
		}
		raw, _ := json.Marshal(map[string]any{"id": id, "type": "job.started"})
		if err := env.entities.Create(ctx, domain.KindEvent, raw); err != nil {
			t.Fatalf("Create(%s): %v", id, err)
		}
	}

	// Reaping evt_...9 (seq 1) while evt_...2 is still retained must NOT advance floor_id past evt_...2.
	env.clock.Advance(10 * time.Second)
	res1, err := env.entities.ReapEvents(ctx, EventRetentionConfig{MaxAge: time.Hour, MaxEntries: 2}, 10)
	if err != nil {
		t.Fatalf("ReapEvents(1): %v", err)
	}
	if res1.Reaped != 1 || res1.FloorSeq != 1 || res1.FloorID != "" {
		t.Fatalf("res1 = %+v, want Reaped=1 FloorSeq=1 FloorID=\"\"", res1)
	}

	// Reaping evt_...2 (seq 2) leaves only evt_...5; floor_id pairs with seq 2 (evt_...2 < evt_...5).
	res2, err := env.entities.ReapEvents(ctx, EventRetentionConfig{MaxAge: time.Hour, MaxEntries: 1}, 10)
	if err != nil {
		t.Fatalf("ReapEvents(2): %v", err)
	}
	if res2.Reaped != 1 || res2.FloorSeq != 2 || res2.FloorID != "evt_00000000000000000000000002" {
		t.Fatalf("res2 = %+v, want Reaped=1 FloorSeq=2 FloorID=evt_00000000000000000000000002", res2)
	}
}

func TestReapEventsOrphanHashDoesNotStopExcessTrimming(t *testing.T) {
	ctx := context.Background()
	env := newControlTestEnv(t, 1)

	for _, id := range []string{
		"evt_00000000000000000000000001",
		"evt_00000000000000000000000002",
	} {
		raw, _ := json.Marshal(map[string]any{"id": id, "type": "job.started"})
		if err := env.entities.Create(ctx, domain.KindEvent, raw); err != nil {
			t.Fatalf("Create(%s): %v", id, err)
		}
		env.clock.Advance(time.Second)
	}

	// Seed an orphan entity hash that is not present in :idx or :idx:arrival.
	orphanID := "evt_00000000000000000000000000"
	orphanEntKey, err := EntitySlotKey(domain.KindEvent, orphanID)
	if err != nil {
		t.Fatalf("EntitySlotKey(orphan): %v", err)
	}
	env.fake.hash(orphanEntKey)["created_ms"] = "1"

	keys, args, err := env.entities.buildEventReapKeysAndArgs(
		[]string{orphanID, "evt_00000000000000000000000001", "evt_00000000000000000000000002"},
		nil,
		EventRetentionConfig{MaxAge: time.Hour, MaxEntries: 1},
	)
	if err != nil {
		t.Fatalf("buildEventReapKeysAndArgs: %v", err)
	}
	reply, err := env.pin.Run(ctx, ControlEventReap, keys, args, Pin{})
	if err != nil {
		t.Fatalf("ControlEventReap: %v", err)
	}
	res, err := parseEventReapReply(reply)
	if err != nil {
		t.Fatalf("parseEventReapReply: %v", err)
	}
	// Both orphanID (expired) and evt_...01 (excess above MaxEntries=1) must be reaped.
	if res.Reaped != 2 {
		t.Fatalf("reaped = %d, want 2 (orphan + 1 excess)", res.Reaped)
	}
	if card, err := env.entities.EventIndexCard(ctx); err != nil || card != 1 {
		t.Fatalf("EventIndexCard = (%d, %v), want (1, nil)", card, err)
	}
}
