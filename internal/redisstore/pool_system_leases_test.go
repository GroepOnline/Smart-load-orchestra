package redisstore

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func TestPoolSystemLeasesKeySameSlotAndValidation(t *testing.T) {
	ctr, err := PoolCtrKey("p1")
	if err != nil {
		t.Fatal(err)
	}
	leases, err := PoolLeasesKey("p1")
	if err != nil {
		t.Fatal(err)
	}
	sysLeases, err := PoolSystemLeasesKey("p1", "s1")
	if err != nil {
		t.Fatal(err)
	}
	marker, err := PoolSystemLeasesBackfillCompleteKey("p1")
	if err != nil {
		t.Fatal(err)
	}
	if err := AssertSameSlot([]string{ctr, leases, sysLeases, marker}); err != nil {
		t.Fatalf("AssertSameSlot failed: %v", err)
	}
	if _, err := PoolSystemLeasesKey("bad{pool}", "s1"); !errors.Is(err, ErrKey) {
		t.Fatalf("bad pool id err=%v, want ErrKey", err)
	}
	if _, err := PoolSystemLeasesKey("p1", "bad{sys}"); !errors.Is(err, ErrKey) {
		t.Fatalf("bad sys id err=%v, want ErrKey", err)
	}
	if _, err := PoolSystemLeasesBackfillCompleteKey("bad{pool}"); !errors.Is(err, ErrKey) {
		t.Fatalf("bad pool marker err=%v, want ErrKey", err)
	}
}

func sysLeasesMembers(t *testing.T, e *env, poolID, sysID string) []string {
	t.Helper()
	k, err := PoolSystemLeasesKey(poolID, sysID)
	if err != nil {
		t.Fatal(err)
	}
	e.fake.Mu.Lock()
	defer e.fake.Mu.Unlock()
	z := e.fake.ZSets[k]
	out := make([]string, 0, len(z))
	for m := range z {
		out = append(out, m)
	}
	slices.Sort(out)
	return out
}

func TestPoolSystemLeasesFullLifecycle(t *testing.T) {
	e := newEnv(t, nil)
	ctx := context.Background()
	for _, sid := range []string{"s1", "s2"} {
		e.seedSystem(t, "p1", sid, "online")
		sysKey, _ := PoolSystemKey("p1", sid)
		e.fake.Mu.Lock()
		h := e.fake.Hash(sysKey)
		h["max_concurrency"] = "10"
		h["capacity_cpu_millis"] = "4000"
		h["capacity_memory_bytes"] = "4096"
		h["hm:cd"] = "1"
		h["iso:moby-rootless"] = "1"
		h["inflight"] = "0"
		e.fake.Mu.Unlock()
	}

	// 1. Offer adds to per-system leases index; Cancel removes it.
	if _, err := e.store.OfferAttempt(ctx, OfferAttemptInput{
		PoolID: "p1", SystemID: "s1", AttemptID: "a_cancel", JobID: "j1",
		HandoffMode: domain.HandoffCD, Isolation: "moby-rootless",
		EstimatedUnits: 1, Resources: domain.Resources{CPUMillis: 500, MemoryBytes: 512},
		AcceptTTL: time.Minute,
	}, Pin{}); err != nil {
		t.Fatalf("OfferAttempt a_cancel: %v", err)
	}
	if got := sysLeasesMembers(t, e, "p1", "s1"); !slices.Equal(got, []string{"a_cancel"}) {
		t.Fatalf("after offer s1 leases=%v, want [a_cancel]", got)
	}
	if _, err := e.store.CancelOfferedAttempt(ctx, "p1", "s1", "a_cancel", "j1", Pin{}); err != nil {
		t.Fatalf("CancelOfferedAttempt: %v", err)
	}
	if got := sysLeasesMembers(t, e, "p1", "s1"); len(got) != 0 {
		t.Fatalf("after cancel s1 leases=%v, want empty", got)
	}

	// 2. Offer -> Claim -> Renew -> Complete updates score and then removes from index.
	if _, err := e.store.OfferAttempt(ctx, OfferAttemptInput{
		PoolID: "p1", SystemID: "s1", AttemptID: "a_done", JobID: "j2",
		HandoffMode: domain.HandoffCD, Isolation: "moby-rootless",
		EstimatedUnits: 1, Resources: domain.Resources{CPUMillis: 500, MemoryBytes: 512},
		AcceptTTL: 5 * time.Second,
	}, Pin{}); err != nil {
		t.Fatalf("OfferAttempt a_done: %v", err)
	}
	fence, _, err := e.claimWithTTL(ctx, "p1", "s1", "a_done", 30*time.Second, "", Pin{})
	if err != nil {
		t.Fatalf("ClaimAttempt a_done: %v", err)
	}
	if got := sysLeasesMembers(t, e, "p1", "s1"); !slices.Equal(got, []string{"a_done"}) {
		t.Fatalf("after claim s1 leases=%v, want [a_done]", got)
	}
	if _, err := e.renewWithTTL(ctx, "p1", "s1", "a_done", fence, 60*time.Second, Pin{}); err != nil {
		t.Fatalf("RenewLease a_done: %v", err)
	}
	if got := sysLeasesMembers(t, e, "p1", "s1"); !slices.Equal(got, []string{"a_done"}) {
		t.Fatalf("after renew s1 leases=%v, want [a_done]", got)
	}
	if err := e.store.CompleteAttemptWithLegacyBudgetEvidence(ctx, "p1", "s1", "a_done", fence, OutcomeSucceeded, domain.OutcomeClassPassed, "", "", 1, nil, nil, "", Pin{}); err != nil {
		t.Fatalf("CompleteAttempt a_done: %v", err)
	}
	if got := sysLeasesMembers(t, e, "p1", "s1"); len(got) != 0 {
		t.Fatalf("after complete s1 leases=%v, want empty", got)
	}

	// 3. ReapExpiredLeases removes expired attempts across multiple systems while keeping live ones.
	for _, tc := range []struct {
		sys, aid string
		ttl      time.Duration
	}{
		{"s1", "a_exp1", time.Second},
		{"s1", "a_live1", time.Hour},
		{"s2", "a_exp2", time.Second},
	} {
		if _, err := e.store.OfferAttempt(ctx, OfferAttemptInput{
			PoolID: "p1", SystemID: tc.sys, AttemptID: tc.aid, JobID: "j_" + tc.aid,
			HandoffMode: domain.HandoffCD, Isolation: "moby-rootless",
			EstimatedUnits: 1, Resources: domain.Resources{CPUMillis: 500, MemoryBytes: 512},
			AcceptTTL: tc.ttl,
		}, Pin{}); err != nil {
			t.Fatalf("OfferAttempt %s: %v", tc.aid, err)
		}
	}
	e.clock.Advance(2 * time.Second)
	reaped, err := e.store.ReapExpiredLeases(ctx, "p1", 10, Pin{})
	if err != nil || len(reaped) != 2 {
		t.Fatalf("ReapExpiredLeases=%v err=%v, want 2", reaped, err)
	}
	if got := sysLeasesMembers(t, e, "p1", "s1"); !slices.Equal(got, []string{"a_live1"}) {
		t.Fatalf("after expire reap s1 leases=%v, want [a_live1]", got)
	}
	if got := sysLeasesMembers(t, e, "p1", "s2"); len(got) != 0 {
		t.Fatalf("after expire reap s2 leases=%v, want empty", got)
	}
}

func TestPoolSystemLeasesBackfillAndFallback(t *testing.T) {
	e := newControlTestEnv(t, 4)
	ctx := context.Background()
	store, err := NewStore(e.pin, e.clock)
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}

	// Seed legacy pre-upgrade leases directly into {pool:p1}:leases without {pool:p1}:sys:*:leases.
	leasesKey, _ := PoolLeasesKey("p1")
	sysKey, _ := PoolSystemKey("p1", "s1")
	futureExp := e.clock.Now().Add(time.Hour).UnixMilli()
	e.fake.Mu.Lock()
	e.fake.Hash(sysKey)["status"] = "draining"
	for _, tc := range []struct{ aid, sid string }{
		{"att_s1_1", "s1"},
		{"att_s1_2", "s1"},
		{"att_s2_1", "s2"},
	} {
		attKey, _ := PoolAttemptKey("p1", tc.aid)
		e.fake.ZSet(leasesKey)[tc.aid] = futureExp
		h := e.fake.Hash(attKey)
		h["state"] = "offered"
		h["sys"] = tc.sid
		h["job"] = "job_" + tc.aid
		h["fence"] = "1"
		h["lease_exp"] = itoa(futureExp)
		h["revision"] = "1"
		h["capacity_reserved"] = "1"
	}
	e.fake.Mu.Unlock()

	// Before backfill: ReapDrainingSystemLeases falls back to scanning {pool:p1}:leases and still evicts att_s1_1.
	reaped, err := store.ReapDrainingSystemLeases(ctx, "p1", "s1", 1, Pin{})
	if err != nil || len(reaped) != 1 || reaped[0] != "att_s1_1" {
		t.Fatalf("pre-backfill fallback reaped=%+v err=%v, want [att_s1_1]", reaped, err)
	}

	// Run BackfillPoolSystemLeases: indexes remaining att_s1_2 and att_s2_1 and marks ready.
	report, err := e.entities.BackfillPoolSystemLeases(ctx, "p1", 10)
	if err != nil {
		t.Fatalf("BackfillPoolSystemLeases: %v", err)
	}
	if report.AlreadyCompleted || report.ScannedLeases != 2 || report.IndexedLeases != 2 {
		t.Fatalf("report=%+v, want ScannedLeases=2 IndexedLeases=2 AlreadyCompleted=false", report)
	}

	// Idempotent second run.
	report2, err := e.entities.BackfillPoolSystemLeases(ctx, "p1", 10)
	if err != nil || !report2.AlreadyCompleted {
		t.Fatalf("second backfill report=%+v err=%v, want AlreadyCompleted=true", report2, err)
	}

	// Seed a stale member in {pool:p1}:sys:s1:leases to verify Lua prunes stale entries too.
	sysLeasesKey, _ := PoolSystemLeasesKey("p1", "s1")
	e.fake.Mu.Lock()
	e.fake.ZSet(sysLeasesKey)["att_ghost"] = futureExp
	e.fake.Mu.Unlock()

	// Now indexed path evicts att_s1_2 and prunes att_ghost.
	reaped2, err := store.ReapDrainingSystemLeases(ctx, "p1", "s1", 10, Pin{})
	if err != nil || len(reaped2) != 1 || reaped2[0] != "att_s1_2" {
		t.Fatalf("indexed reaped=%+v err=%v, want [att_s1_2]", reaped2, err)
	}
	e.fake.Mu.Lock()
	remaining := len(e.fake.ZSets[sysLeasesKey])
	e.fake.Mu.Unlock()
	if remaining != 0 {
		t.Fatalf("remaining members in sys leases zset=%d, want 0 (ghost should be pruned)", remaining)
	}

	// Input validation & corrupt marker edge cases.
	if _, err := store.ReapDrainingSystemLeases(ctx, "p1", "s1", 0, Pin{}); !errors.Is(err, ErrBadInput) {
		t.Fatalf("zero limit err=%v, want ErrBadInput", err)
	}
	if _, err := store.ReapDrainingSystemLeases(ctx, "bad{p}", "s1", 10, Pin{}); !errors.Is(err, ErrKey) {
		t.Fatalf("bad pool err=%v, want ErrKey", err)
	}
	if _, err := store.ReapDrainingSystemLeases(ctx, "p1", "bad{s}", 10, Pin{}); !errors.Is(err, ErrKey) {
		t.Fatalf("bad sys err=%v, want ErrKey", err)
	}
	if _, err := e.entities.BackfillPoolSystemLeases(ctx, "p1", 0); !errors.Is(err, ErrBadInput) {
		t.Fatalf("zero scanLimit err=%v, want ErrBadInput", err)
	}
	if _, err := e.entities.BackfillPoolSystemLeases(ctx, "bad{p}", 10); !errors.Is(err, ErrKey) {
		t.Fatalf("bad pool backfill err=%v, want ErrKey", err)
	}
	if err := e.entities.BackfillAllPoolSystemLeases(ctx, 0); !errors.Is(err, ErrBadInput) {
		t.Fatalf("zero scanLimit BackfillAllPoolSystemLeases err=%v, want ErrBadInput", err)
	}

	// BackfillAllPoolSystemLeases discovers configured KindPool entities and skips unaddressable/missing leases.
	poolRaw := []byte(`{"id":"p_all","schema_version":1,"revision":1,"name":"p-all"}`)
	if err := e.entities.Create(ctx, domain.KindPool, poolRaw); err != nil {
		t.Fatalf("create pool p_all: %v", err)
	}
	leasesAllKey, _ := PoolLeasesKey("p_all")
	attGoodKey, _ := PoolAttemptKey("p_all", "att_good")
	e.fake.Mu.Lock()
	e.fake.ZSet(leasesAllKey)["att_good"] = futureExp
	e.fake.ZSet(leasesAllKey)["att_missing"] = futureExp
	e.fake.ZSet(leasesAllKey)["bad{att}"] = futureExp
	e.fake.Hash(attGoodKey)["sys"] = "s_all"
	e.fake.Mu.Unlock()
	if err := e.entities.BackfillAllPoolSystemLeases(ctx, 10); err != nil {
		t.Fatalf("BackfillAllPoolSystemLeases: %v", err)
	}
	sysAllLeasesKey, _ := PoolSystemLeasesKey("p_all", "s_all")
	e.fake.Mu.Lock()
	_, indexed := e.fake.ZSets[sysAllLeasesKey]["att_good"]
	e.fake.Mu.Unlock()
	if !indexed {
		t.Fatalf("expected att_good indexed in %s", sysAllLeasesKey)
	}

	// Corrupt pool backfill marker returns ErrBadInput.
	markerCorrupt, _ := PoolSystemLeasesBackfillCompleteKey("p_corrupt")
	e.fake.Mu.Lock()
	e.fake.Hash(markerCorrupt)["__str__"] = "corrupt"
	e.fake.Mu.Unlock()
	if _, err := e.entities.BackfillPoolSystemLeases(ctx, "p_corrupt", 10); !errors.Is(err, ErrBadInput) {
		t.Fatalf("corrupt marker err=%v, want ErrBadInput", err)
	}
}
