package redisstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func attemptWithCacheJSON(id, jobID string, state domain.AttemptState, ct *domain.AttemptCacheTelemetry) json.RawMessage {
	att := domain.Attempt{
		ID:             id,
		Revision:       1,
		JobID:          jobID,
		SystemID:       "sys_01",
		State:          state,
		CacheTelemetry: ct,
	}
	raw, err := json.Marshal(att)
	if err != nil {
		panic(err)
	}
	return raw
}

func assertRollupEquals(t *testing.T, got, want AttemptCacheTelemetryRollup) {
	t.Helper()
	if got != want {
		t.Fatalf("AttemptCacheTelemetryRollup = %+v, want %+v", got, want)
	}
}

func TestAttemptCacheTelemetryRollupParity(t *testing.T) {
	env := newControlTestEnv(t, 16)
	ctx := context.Background()

	entKey, err := EntitySlotKey(domain.KindAttempt, "att_01")
	if err != nil {
		t.Fatalf("EntitySlotKey: %v", err)
	}
	rollupKey := AttemptCacheTelemetryRollupKey()
	completeKey := AttemptCacheTelemetryBackfillCompleteKey()
	if HashTag(rollupKey) != HashTag(entKey) || HashTag(completeKey) != HashTag(entKey) {
		t.Fatalf("rollup key %q and marker %q must share hash tag with %q", rollupKey, completeKey, entKey)
	}

	// Empty store returns zero rollup.
	got, err := env.entities.LoadAttemptCacheTelemetryRollup(ctx)
	if err != nil {
		t.Fatalf("LoadAttemptCacheTelemetryRollup empty: %v", err)
	}
	assertRollupEquals(t, got, AttemptCacheTelemetryRollup{})

	// 1. Create active attempt without cache telemetry -> rollup stays zero.
	if err := env.entities.Create(ctx, domain.KindAttempt, attemptWithCacheJSON("att_01", "job_01", domain.AttemptRunning, nil)); err != nil {
		t.Fatalf("Create att_01: %v", err)
	}
	got, err = env.entities.LoadAttemptCacheTelemetryRollup(ctx)
	if err != nil {
		t.Fatalf("LoadAttemptCacheTelemetryRollup after create without telemetry: %v", err)
	}
	assertRollupEquals(t, got, AttemptCacheTelemetryRollup{})

	// 2. Create attempt with cache telemetry (including negative values clamped to 0).
	ctCreate := &domain.AttemptCacheTelemetry{
		Hits:                5,
		Misses:              -3,
		RemoteHits:          2,
		RemoteMisses:        1,
		RemoteDownloadBytes: 1024,
		RemoteUploadBytes:   -50,
	}
	if err := env.entities.Create(ctx, domain.KindAttempt, attemptWithCacheJSON("att_02", "job_02", domain.AttemptSucceeded, ctCreate)); err != nil {
		t.Fatalf("Create att_02: %v", err)
	}
	want := AttemptCacheTelemetryRollup{
		SampleAttempts:      1,
		Hits:                5,
		Misses:              0,
		RemoteHits:          2,
		RemoteMisses:        1,
		RemoteDownloadBytes: 1024,
		RemoteUploadBytes:   0,
	}
	got, err = env.entities.LoadAttemptCacheTelemetryRollup(ctx)
	if err != nil {
		t.Fatalf("LoadAttemptCacheTelemetryRollup after create with telemetry: %v", err)
	}
	assertRollupEquals(t, got, want)

	// 3. Terminal completion on att_01 via Save adds CacheTelemetry.
	ct1 := &domain.AttemptCacheTelemetry{
		Hits:                10,
		Misses:              4,
		RemoteHits:          3,
		RemoteMisses:        2,
		RemoteDownloadBytes: 4096,
		RemoteUploadBytes:   2048,
	}
	rev1, err := env.entities.Save(ctx, domain.KindAttempt, attemptWithCacheJSON("att_01", "job_01", domain.AttemptSucceeded, ct1), 1)
	if err != nil || rev1 != 2 {
		t.Fatalf("Save att_01 terminal: rev=%d err=%v", rev1, err)
	}
	want = AttemptCacheTelemetryRollup{
		SampleAttempts:      2,
		Hits:                15,
		Misses:              4,
		RemoteHits:          5,
		RemoteMisses:        3,
		RemoteDownloadBytes: 5120,
		RemoteUploadBytes:   2048,
	}
	got, err = env.entities.LoadAttemptCacheTelemetryRollup(ctx)
	if err != nil {
		t.Fatalf("LoadAttemptCacheTelemetryRollup after terminal Save: %v", err)
	}
	assertRollupEquals(t, got, want)

	// 4. Idempotent replay (same CacheTelemetry) produces zero delta.
	rev1, err = env.entities.Save(ctx, domain.KindAttempt, attemptWithCacheJSON("att_01", "job_01", domain.AttemptSucceeded, ct1), rev1)
	if err != nil || rev1 != 3 {
		t.Fatalf("Save att_01 replay: rev=%d err=%v", rev1, err)
	}
	got, err = env.entities.LoadAttemptCacheTelemetryRollup(ctx)
	if err != nil {
		t.Fatalf("LoadAttemptCacheTelemetryRollup after replay: %v", err)
	}
	assertRollupEquals(t, got, want)

	// 5. CAS mismatch does not mutate rollup.
	if _, err := env.entities.Save(ctx, domain.KindAttempt, attemptWithCacheJSON("att_01", "job_01", domain.AttemptSucceeded, nil), 99); !errors.Is(err, ErrRevisionMismatch) {
		t.Fatalf("Save CAS mismatch err=%v, want ErrRevisionMismatch", err)
	}
	got, err = env.entities.LoadAttemptCacheTelemetryRollup(ctx)
	if err != nil {
		t.Fatalf("LoadAttemptCacheTelemetryRollup after CAS mismatch: %v", err)
	}
	assertRollupEquals(t, got, want)

	// 6. Update via SaveWithJournal changes counters (some up, some down).
	_, _, gen1, err := env.entities.LoadWithLifecycle(ctx, domain.KindAttempt, "att_01")
	if err != nil {
		t.Fatalf("LoadWithLifecycle att_01: %v", err)
	}
	ct1Updated := &domain.AttemptCacheTelemetry{
		Hits:                12,
		Misses:              1,
		RemoteHits:          3,
		RemoteMisses:        5,
		RemoteDownloadBytes: 2048,
		RemoteUploadBytes:   4096,
	}
	rev1, err = env.entities.SaveWithJournal(ctx, domain.KindAttempt, attemptWithCacheJSON("att_01", "job_01", domain.AttemptSucceeded, ct1Updated), rev1, "mut_upd", json.RawMessage(`{"ev":"upd"}`), time.Minute, gen1)
	if err != nil || rev1 != 4 {
		t.Fatalf("SaveWithJournal att_01 update: rev=%d err=%v", rev1, err)
	}
	want = AttemptCacheTelemetryRollup{
		SampleAttempts:      2,
		Hits:                17,
		Misses:              1,
		RemoteHits:          5,
		RemoteMisses:        6,
		RemoteDownloadBytes: 3072,
		RemoteUploadBytes:   4096,
	}
	got, err = env.entities.LoadAttemptCacheTelemetryRollup(ctx)
	if err != nil {
		t.Fatalf("LoadAttemptCacheTelemetryRollup after SaveWithJournal update: %v", err)
	}
	assertRollupEquals(t, got, want)

	// 7. Clearing CacheTelemetry to nil decrements SampleAttempts and all counters.
	rev1, err = env.entities.Save(ctx, domain.KindAttempt, attemptWithCacheJSON("att_01", "job_01", domain.AttemptSucceeded, nil), rev1)
	if err != nil || rev1 != 5 {
		t.Fatalf("Save att_01 clear: rev=%d err=%v", rev1, err)
	}
	want = AttemptCacheTelemetryRollup{
		SampleAttempts:      1,
		Hits:                5,
		Misses:              0,
		RemoteHits:          2,
		RemoteMisses:        1,
		RemoteDownloadBytes: 1024,
		RemoteUploadBytes:   0,
	}
	got, err = env.entities.LoadAttemptCacheTelemetryRollup(ctx)
	if err != nil {
		t.Fatalf("LoadAttemptCacheTelemetryRollup after clear: %v", err)
	}
	assertRollupEquals(t, got, want)

	// 8. Re-add telemetry to att_01, then delete att_01 via Remove and att_02 via RemoveWithJournal.
	rev1, err = env.entities.Save(ctx, domain.KindAttempt, attemptWithCacheJSON("att_01", "job_01", domain.AttemptSucceeded, ct1), rev1)
	if err != nil {
		t.Fatalf("Save att_01 re-add: %v", err)
	}
	if err := env.entities.Remove(ctx, domain.KindAttempt, "att_01", rev1); err != nil {
		t.Fatalf("Remove att_01: %v", err)
	}
	got, err = env.entities.LoadAttemptCacheTelemetryRollup(ctx)
	if err != nil {
		t.Fatalf("LoadAttemptCacheTelemetryRollup after Remove att_01: %v", err)
	}
	assertRollupEquals(t, got, want)

	_, rev2, gen2, err := env.entities.LoadWithLifecycle(ctx, domain.KindAttempt, "att_02")
	if err != nil {
		t.Fatalf("LoadWithLifecycle att_02: %v", err)
	}
	if err := env.entities.RemoveWithJournal(ctx, domain.KindAttempt, "att_02", rev2, "mut_rm", json.RawMessage(`{"ev":"rm"}`), time.Minute, gen2); err != nil {
		t.Fatalf("RemoveWithJournal att_02: %v", err)
	}
	got, err = env.entities.LoadAttemptCacheTelemetryRollup(ctx)
	if err != nil {
		t.Fatalf("LoadAttemptCacheTelemetryRollup after RemoveWithJournal att_02: %v", err)
	}
	assertRollupEquals(t, got, AttemptCacheTelemetryRollup{})

	// 9. Corrupt rollup field returns parse error.
	env.fake.Mu.Lock()
	env.fake.Hash(rollupKey)["hits"] = "not-an-int"
	env.fake.Mu.Unlock()
	if _, err := env.entities.LoadAttemptCacheTelemetryRollup(ctx); err == nil {
		t.Fatal("expected error for malformed rollup field")
	}
}

func TestBackfillAttemptCacheTelemetryRollup(t *testing.T) {
	env := newControlTestEnv(t, 16)
	ctx := context.Background()

	idxKey, err := EntityIndexKey(domain.KindAttempt)
	if err != nil {
		t.Fatalf("EntityIndexKey: %v", err)
	}

	// Seed pre-existing attempts directly in Valkey without touching the rollup hash.
	seeds := []struct {
		id string
		ct *domain.AttemptCacheTelemetry
	}{
		{
			id: "att_bf_1",
			ct: &domain.AttemptCacheTelemetry{
				Hits: 8, Misses: 2, RemoteHits: 4, RemoteMisses: 1,
				RemoteDownloadBytes: 2000, RemoteUploadBytes: 500,
			},
		},
		{
			id: "att_bf_2",
			ct: nil,
		},
		{
			id: "att_bf_3",
			ct: &domain.AttemptCacheTelemetry{
				Hits: -5, Misses: 3, RemoteHits: 0, RemoteMisses: -2,
				RemoteDownloadBytes: 1000, RemoteUploadBytes: 250,
			},
		},
	}
	env.fake.Mu.Lock()
	for _, seed := range seeds {
		entKey, err := EntitySlotKey(domain.KindAttempt, seed.id)
		if err != nil {
			env.fake.Mu.Unlock()
			t.Fatalf("EntitySlotKey %s: %v", seed.id, err)
		}
		raw := attemptWithCacheJSON(seed.id, "job_bf", domain.AttemptSucceeded, seed.ct)
		env.fake.Hash(entKey)["id"] = seed.id
		env.fake.Hash(entKey)["rev"] = "1"
		env.fake.Hash(entKey)["payload"] = string(raw)
		env.fake.ZSet(idxKey)[seed.id] = 0
	}
	env.fake.Mu.Unlock()

	if _, err := env.entities.BackfillAttemptCacheTelemetryRollup(ctx, 0); !errors.Is(err, ErrBadInput) {
		t.Fatalf("BackfillAttemptCacheTelemetryRollup(0) err=%v, want ErrBadInput", err)
	}

	report, err := env.entities.BackfillAttemptCacheTelemetryRollup(ctx, 2)
	if err != nil {
		t.Fatalf("BackfillAttemptCacheTelemetryRollup: %v", err)
	}
	if report.AlreadyCompleted || report.ScannedAttempts != 3 || report.SampledAttempts != 2 {
		t.Fatalf("unexpected backfill report: %+v", report)
	}
	got, err := env.entities.LoadAttemptCacheTelemetryRollup(ctx)
	if err != nil {
		t.Fatalf("LoadAttemptCacheTelemetryRollup after backfill: %v", err)
	}
	assertRollupEquals(t, got, AttemptCacheTelemetryRollup{
		SampleAttempts:      2,
		Hits:                8,
		Misses:              5,
		RemoteHits:          4,
		RemoteMisses:        1,
		RemoteDownloadBytes: 3000,
		RemoteUploadBytes:   750,
	})

	// Repeated backfill is a no-op and does not double-count.
	again, err := env.entities.BackfillAttemptCacheTelemetryRollup(ctx, 10)
	if err != nil || !again.AlreadyCompleted || again.ScannedAttempts != 0 {
		t.Fatalf("second BackfillAttemptCacheTelemetryRollup = (%+v, %v), want AlreadyCompleted", again, err)
	}
	gotAgain, err := env.entities.LoadAttemptCacheTelemetryRollup(ctx)
	if err != nil {
		t.Fatalf("LoadAttemptCacheTelemetryRollup after second backfill: %v", err)
	}
	assertRollupEquals(t, gotAgain, got)

	// Malformed completion marker returns ErrBadInput.
	env.fake.Mu.Lock()
	env.fake.Hash(AttemptCacheTelemetryBackfillCompleteKey())["__str__"] = "corrupt"
	env.fake.Mu.Unlock()
	if _, err := env.entities.BackfillAttemptCacheTelemetryRollup(ctx, 10); !errors.Is(err, ErrBadInput) {
		t.Fatalf("corrupt marker err=%v, want ErrBadInput", err)
	}
}

func TestApprovalStatusIndexCardinality(t *testing.T) {
	env := newControlTestEnv(t, 16)
	ctx := context.Background()

	if _, err := env.entities.ApprovalStatusIndexCardinality(ctx, domain.ApprovalStatus("invalid")); !errors.Is(err, ErrBadInput) {
		t.Fatalf("invalid status err=%v, want ErrBadInput", err)
	}
	n, err := env.entities.ApprovalStatusIndexCardinality(ctx, domain.ApprovalPending)
	if err != nil || n != 0 {
		t.Fatalf("initial pending cardinality = (%d, %v), want (0, nil)", n, err)
	}
	for i := range 5 {
		if err := env.entities.SyncApprovalStatusIndex(ctx, fmt.Sprintf("apr_%02d", i), domain.ApprovalPending); err != nil {
			t.Fatalf("SyncApprovalStatusIndex pending: %v", err)
		}
	}
	if err := env.entities.SyncApprovalStatusIndex(ctx, "apr_00", domain.ApprovalApproved); err != nil {
		t.Fatalf("SyncApprovalStatusIndex approved: %v", err)
	}
	if err := env.entities.SyncApprovalStatusIndex(ctx, "apr_01", domain.ApprovalRejected); err != nil {
		t.Fatalf("SyncApprovalStatusIndex rejected: %v", err)
	}
	if err := env.entities.RemoveApprovalStatusIndex(ctx, "apr_02"); err != nil {
		t.Fatalf("RemoveApprovalStatusIndex: %v", err)
	}
	pending, err := env.entities.ApprovalStatusIndexCardinality(ctx, domain.ApprovalPending)
	if err != nil || pending != 2 {
		t.Fatalf("pending cardinality = (%d, %v), want (2, nil)", pending, err)
	}
	approved, err := env.entities.ApprovalStatusIndexCardinality(ctx, domain.ApprovalApproved)
	if err != nil || approved != 1 {
		t.Fatalf("approved cardinality = (%d, %v), want (1, nil)", approved, err)
	}
	rejected, err := env.entities.ApprovalStatusIndexCardinality(ctx, domain.ApprovalRejected)
	if err != nil || rejected != 1 {
		t.Fatalf("rejected cardinality = (%d, %v), want (1, nil)", rejected, err)
	}
}
