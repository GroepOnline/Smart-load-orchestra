package redisstore

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func TestReapEventsPrunesExpiredAndExcessAndCleansAllIndexes(t *testing.T) {
	ctx := context.Background()
	env := newControlTestEnv(t, 1)
	srv := env.fake
	clock := env.clock
	es := env.entities
	now := time.Date(2026, 12, 29, 10, 0, 0, 0, time.UTC)
	clock.now = now

	makeEvent := func(id, evType, jobID string, created time.Time) {
		t.Helper()
		clock.now = created
		raw, err := json.Marshal(map[string]any{
			"id":   id,
			"type": evType,
			"data": map[string]any{"job_id": jobID},
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := es.Create(ctx, domain.KindEvent, raw); err != nil {
			t.Fatalf("Create %s: %v", id, err)
		}
	}

	// Create 5 events: 2 expired (> 1h old), 3 recent.
	makeEvent("evt_01", "job.started", "job_old_1", now.Add(-3*time.Hour))
	makeEvent("evt_02", "job.started", "job_old_2", now.Add(-2*time.Hour))
	makeEvent("evt_03", "job.finished", "job_recent_1", now.Add(-20*time.Minute))
	makeEvent("evt_04", "job.finished", "job_recent_2", now.Add(-10*time.Minute))
	makeEvent("evt_05", "job.finished", "job_recent_3", now.Add(-5*time.Minute))

	clock.now = now
	// maxAge=1h, maxEntries=2 => evt_01, evt_02 expired by age AND evt_03 excess by count.
	reaped, err := es.ReapEvents(ctx, time.Hour, 2, 10)
	if err != nil {
		t.Fatalf("ReapEvents: %v", err)
	}
	if reaped != 3 {
		t.Fatalf("reaped = %d, want 3", reaped)
	}

	// Verify evt_01..evt_03 are completely removed from entity hash, lifecycle, canonical idx, arrival idx, and type/job indexes.
	for _, pruned := range []struct {
		id, evType, jobID string
	}{
		{"evt_01", "job.started", "job_old_1"},
		{"evt_02", "job.started", "job_old_2"},
		{"evt_03", "job.finished", "job_recent_1"},
	} {
		entKey, _ := EntitySlotKey(domain.KindEvent, pruned.id)
		lifeKey, _ := EntityLifecycleKey(domain.KindEvent, pruned.id)
		typeKey, _ := EventTypeIndexKey(pruned.evType)
		jobKey, _ := EventJobIndexKey(pruned.jobID)
		srv.mu.Lock()
		if _, ok := srv.db[entKey]; ok {
			t.Errorf("entity hash %s still exists", entKey)
		}
		if _, ok := srv.db[lifeKey]; ok {
			t.Errorf("lifecycle key %s still exists", lifeKey)
		}
		if _, ok := srv.zsets["{tenant:ctl-event}:idx"][pruned.id]; ok {
			t.Errorf("canonical idx still contains %s", pruned.id)
		}
		if _, ok := srv.zsets[EventArrivalIndexKey()][pruned.id]; ok {
			t.Errorf("arrival idx still contains %s", pruned.id)
		}
		if _, ok := srv.zsets[typeKey][pruned.id]; ok {
			t.Errorf("type idx still contains %s", pruned.id)
		}
		if _, ok := srv.zsets[jobKey][pruned.id]; ok {
			t.Errorf("job idx still contains %s", pruned.id)
		}
		srv.mu.Unlock()
	}

	// Verify evt_04 and evt_05 remain intact and queryable.
	for _, kept := range []string{"evt_04", "evt_05"} {
		if _, _, err := es.Load(ctx, domain.KindEvent, kept); err != nil {
			t.Errorf("expected kept event %s to load: %v", kept, err)
		}
	}

	// Verify durable retention watermark recorded in {tenant:ctl-event}:arrival:meta.
	wm, err := es.EventRetentionWatermark(ctx)
	if err != nil {
		t.Fatalf("EventRetentionWatermark: %v", err)
	}
	if wm.FloorSeq != 3 || wm.FloorID != "evt_03" || wm.PrunedMs != now.UnixMilli() {
		t.Fatalf("unexpected watermark: %+v, want FloorSeq=3 FloorID=evt_03 PrunedMs=%d", wm, now.UnixMilli())
	}

	// Running again with nothing eligible must reap 0 and preserve watermark.
	reaped2, err := es.ReapEvents(ctx, time.Hour, 2, 10)
	if err != nil || reaped2 != 0 {
		t.Fatalf("second ReapEvents = (%d, %v), want (0, nil)", reaped2, err)
	}
}

func TestReapDecisionTracesEnforcesMinRetentionFloorAndRollingCursor(t *testing.T) {
	ctx := context.Background()
	env := newControlTestEnv(t, 1)
	srv := env.fake
	clock := env.clock
	es := env.entities
	now := time.Date(2026, 12, 29, 10, 0, 0, 0, time.UTC)
	clock.now = now

	makeTrace := func(id string, created time.Time) {
		t.Helper()
		clock.now = created
		raw, err := json.Marshal(map[string]any{"id": id})
		if err != nil {
			t.Fatal(err)
		}
		if err := es.Create(ctx, domain.KindDecisionTrace, raw); err != nil {
			t.Fatalf("Create %s: %v", id, err)
		}
	}

	// trc_01 is fresh (inside minRetention=5m), trc_02 & trc_03 are outside minRetention (10m old),
	// trc_04 is expired (2h old), trc_05 is fresh (1m old).
	makeTrace("trc_01", now.Add(-1*time.Minute))
	makeTrace("trc_02", now.Add(-10*time.Minute))
	makeTrace("trc_03", now.Add(-10*time.Minute))
	makeTrace("trc_04", now.Add(-2*time.Hour))
	makeTrace("trc_05", now.Add(-30*time.Second))

	clock.now = now
	// maxAge=1h, maxEntries=2, minRetention=5m, batchSize=2 -> rolling cursor visits all 5 across passes.
	var totalReaped int64
	cursor := ""
	for range 4 {
		reaped, nextCursor, err := es.ReapDecisionTraces(ctx, cursor, time.Hour, 2, 5*time.Minute, 2)
		if err != nil {
			t.Fatalf("ReapDecisionTraces: %v", err)
		}
		totalReaped += reaped
		cursor = nextCursor
		if cursor == "" {
			break
		}
	}
	if totalReaped != 3 {
		t.Fatalf("totalReaped = %d, want 3 (trc_02, trc_03, trc_04)", totalReaped)
	}

	// Fresh traces inside minRetention MUST remain even if maxEntries=1.
	reapedFresh, _, err := es.ReapDecisionTraces(ctx, "", time.Hour, 1, 5*time.Minute, 10)
	if err != nil {
		t.Fatalf("ReapDecisionTraces fresh: %v", err)
	}
	if reapedFresh != 0 {
		t.Fatalf("reapedFresh = %d, want 0 (minRetention floor violated)", reapedFresh)
	}
	for _, kept := range []string{"trc_01", "trc_05"} {
		if _, _, err := es.Load(ctx, domain.KindDecisionTrace, kept); err != nil {
			t.Errorf("expected fresh trace %s to remain: %v", kept, err)
		}
	}
	srv.mu.Lock()
	for _, pruned := range []string{"trc_02", "trc_03", "trc_04"} {
		entKey, _ := EntitySlotKey(domain.KindDecisionTrace, pruned)
		lifeKey, _ := EntityLifecycleKey(domain.KindDecisionTrace, pruned)
		if _, ok := srv.db[entKey]; ok {
			t.Errorf("pruned trace hash %s still exists", entKey)
		}
		if _, ok := srv.db[lifeKey]; ok {
			t.Errorf("pruned trace life %s still exists", lifeKey)
		}
	}
	srv.mu.Unlock()
}

func TestControlWebhookDLQPutBoundsAndReap(t *testing.T) {
	ctx := context.Background()
	env := newControlTestEnv(t, 1)
	srv := env.fake
	pin := env.pin
	writePin := Pin{Local: 1, Timeout: time.Second}

	key, _ := DeadLetterKey("sub_bounds")
	idxKey, _ := DeadLetterIndexKey("sub_bounds")
	readyKey, _ := DeadLetterIndexReadyKey("sub_bounds")
	keys := []string{key, idxKey, readyKey}
	base := time.Date(2026, 12, 29, 10, 0, 0, 0, time.UTC)

	putEntry := func(id string, ts time.Time, maxEntries int64, cutoff string) int64 {
		t.Helper()
		payload := fmt.Sprintf(`{"ID":%q,"FirstFailedAt":%q}`, id, ts.Format(time.RFC3339Nano))
		member := ts.UTC().Format("2006-01-02T15:04:05.000000000Z") + "|" + id
		reply, err := pin.Run(ctx, ControlWebhookDLQPut, keys, []any{id, payload, member, maxEntries, cutoff}, writePin)
		if err != nil {
			t.Fatalf("ControlWebhookDLQPut %s: %v", id, err)
		}
		return reply.(int64)
	}

	// Write 4 entries with maxEntries=2 -> oldest 2 evicted atomically.
	if ev := putEntry("dl_1", base.Add(-4*time.Minute), 2, ""); ev != 0 {
		t.Fatalf("dl_1 evicted=%d", ev)
	}
	if ev := putEntry("dl_2", base.Add(-3*time.Minute), 2, ""); ev != 0 {
		t.Fatalf("dl_2 evicted=%d", ev)
	}
	if ev := putEntry("dl_3", base.Add(-2*time.Minute), 2, ""); ev != 1 {
		t.Fatalf("dl_3 evicted=%d, want 1", ev)
	}
	if ev := putEntry("dl_4", base.Add(-1*time.Minute), 2, ""); ev != 1 {
		t.Fatalf("dl_4 evicted=%d, want 1", ev)
	}
	srv.mu.Lock()
	hashLen := len(srv.db[key])
	zsetLen := len(srv.zsets[idxKey])
	srv.mu.Unlock()
	if hashLen != 2 || zsetLen != 2 {
		t.Fatalf("after depth cap: hash=%d zset=%d, want 2/2", hashLen, zsetLen)
	}

	// Idle reap with cutoff=base (everything < base is expired) clears hash, zset, and readiness marker.
	cutoff := base.UTC().Format("2006-01-02T15:04:05.000000000Z") + "|"
	reply, err := pin.Run(ctx, ControlWebhookDLQReap, keys, []any{int64(2), cutoff, 10}, writePin)
	if err != nil {
		t.Fatalf("ControlWebhookDLQReap: %v", err)
	}
	if reply.(int64) != 2 {
		t.Fatalf("reaped=%d, want 2", reply.(int64))
	}
	srv.mu.Lock()
	hashLen = len(srv.db[key])
	zsetLen = len(srv.zsets[idxKey])
	_, readyExists := srv.db[readyKey]
	srv.mu.Unlock()
	if hashLen != 0 || zsetLen != 0 {
		t.Fatalf("after idle reap: hash=%d zset=%d, want 0/0", hashLen, zsetLen)
	}
	if readyExists {
		t.Fatalf("expected readiness marker %s to be deleted when DLQ empties", readyKey)
	}
}
