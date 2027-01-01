package redisstore

import (
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/redistest"
)

type scriptedZScanPage struct {
	keys   []string
	cursor uint64
}

type scriptedZScanPin struct {
	SlotClientProvider
	leasesKey string
	pages     []scriptedZScanPage
	idx       int
}

type scriptedZScanClient struct {
	redis.Cmdable
	pin *scriptedZScanPin
}

func (p *scriptedZScanPin) Cmdable(ctx context.Context, key string) (redis.Cmdable, error) {
	c, err := p.SlotClientProvider.Cmdable(ctx, key)
	if err != nil {
		return nil, err
	}
	return &scriptedZScanClient{Cmdable: c, pin: p}, nil
}

func (c *scriptedZScanClient) ZScan(ctx context.Context, key string, cursor uint64, match string, count int64) *redis.ScanCmd {
	if key == c.pin.leasesKey && c.pin.idx < len(c.pin.pages) {
		page := c.pin.pages[c.pin.idx]
		c.pin.idx++
		cmd := redis.NewScanCmd(ctx, nil, "zscan", key, cursor)
		cmd.SetVal(page.keys, page.cursor)
		return cmd
	}
	return c.Cmdable.ZScan(ctx, key, cursor, match, count)
}

func TestBackfillPoolSystemLeasesZScanEmptyPagesAndDuplicates(t *testing.T) {
	e := newControlTestEnv(t, 4)
	ctx := t.Context()
	poolID := "p_zscan_edge"
	leases, _ := PoolLeasesKey(poolID)
	sysLeases, _ := PoolSystemLeasesKey(poolID, "s1")
	marker, _ := PoolSystemLeasesBackfillCompleteKey(poolID)
	expiry := e.clock.Now().Add(time.Hour).UnixMilli()

	e.fake.Mu.Lock()
	for _, aid := range []string{"a1", "a2", "a3"} {
		attKey, _ := PoolAttemptKey(poolID, aid)
		e.fake.ZSet(leases)[aid] = expiry
		e.fake.Hash(attKey)["sys"] = "s1"
	}
	e.fake.Mu.Unlock()

	pin := &scriptedZScanPin{
		SlotClientProvider: e.pin,
		leasesKey:          leases,
		pages: []scriptedZScanPage{
			{keys: nil, cursor: 11},
			{keys: []string{"a1", itoa(expiry), "a2", itoa(expiry)}, cursor: 22},
			{keys: []string{}, cursor: 33},
			{keys: []string{"a1", itoa(expiry), "a3", itoa(expiry)}, cursor: 0},
		},
	}
	entities, err := NewEntityStore(pin, e.clock, Pin{})
	if err != nil {
		t.Fatal(err)
	}
	report, err := entities.BackfillPoolSystemLeases(ctx, poolID, 2)
	if err != nil {
		t.Fatalf("BackfillPoolSystemLeases: %v", err)
	}
	if report.ScannedLeases != 3 || report.IndexedLeases != 3 || report.SkippedLeases != 0 {
		t.Fatalf("report=%+v, want Scanned=3 Indexed=3 Skipped=0", report)
	}
	e.fake.Mu.Lock()
	got := make([]string, 0, len(e.fake.ZSets[sysLeases]))
	for aid := range e.fake.ZSets[sysLeases] {
		got = append(got, aid)
	}
	done := e.fake.Hash(marker)["__str__"]
	e.fake.Mu.Unlock()
	slices.Sort(got)
	if !slices.Equal(got, []string{"a1", "a2", "a3"}) || done != poolSystemLeasesBackfillMarkerVersion {
		t.Fatalf("indexed=%v marker=%q, want [a1 a2 a3] and marker %q", got, done, poolSystemLeasesBackfillMarkerVersion)
	}
}

func TestBackfillPoolSystemLeasesZScanCompletionBetweenPages(t *testing.T) {
	e := newControlTestEnv(t, 4)
	ctx := t.Context()
	poolID := "p_zscan_shift"
	leases, _ := PoolLeasesKey(poolID)
	sysLeases, _ := PoolSystemLeasesKey(poolID, "s_shift")
	expiry := e.clock.Now().Add(time.Hour).UnixMilli()

	e.fake.Mu.Lock()
	for i, aid := range []string{"a_first", "b_continuous"} {
		attKey, _ := PoolAttemptKey(poolID, aid)
		e.fake.ZSet(leases)[aid] = expiry + int64(i)
		e.fake.Hash(attKey)["sys"] = "s_shift"
	}
	e.fake.Mu.Unlock()

	var zscanCalls atomic.Int32
	e.fake.OnCommand = func(args []string) {
		if len(args) >= 2 && args[0] == "zscan" && args[1] == leases {
			if zscanCalls.Add(1) == 2 {
				delete(e.fake.ZSets[leases], "a_first")
			}
		}
	}

	report, err := e.entities.BackfillPoolSystemLeases(ctx, poolID, 1)
	if err != nil {
		t.Fatalf("BackfillPoolSystemLeases: %v", err)
	}
	e.fake.Mu.Lock()
	_, hasContinuous := e.fake.ZSets[sysLeases]["b_continuous"]
	e.fake.Mu.Unlock()
	if !hasContinuous {
		t.Fatalf("continuously live lease b_continuous lost during ZSCAN pagination (report=%+v)", report)
	}
}

func TestBackfillPoolSystemLeasesRenewalCompletionAndHolderRaces(t *testing.T) {
	e := newControlTestEnv(t, 4)
	ctx := t.Context()
	poolID := "p_races"
	leases, _ := PoolLeasesKey(poolID)
	s1Leases, _ := PoolSystemLeasesKey(poolID, "s1")
	s2Leases, _ := PoolSystemLeasesKey(poolID, "s2")
	initialExp := e.clock.Now().Add(10 * time.Minute).UnixMilli()
	renewedExp := e.clock.Now().Add(2 * time.Hour).UnixMilli()

	attRenew, _ := PoolAttemptKey(poolID, "a_renew")
	attComplete, _ := PoolAttemptKey(poolID, "a_complete")
	attReassign, _ := PoolAttemptKey(poolID, "a_reassign")

	e.fake.Mu.Lock()
	for _, aid := range []string{"a_renew", "a_complete", "a_reassign"} {
		attKey, _ := PoolAttemptKey(poolID, aid)
		e.fake.ZSet(leases)[aid] = initialExp
		e.fake.Hash(attKey)["sys"] = "s1"
		e.fake.Hash(attKey)["state"] = "claimed"
	}
	e.fake.Mu.Unlock()

	var racedRenew, racedComplete, racedReassign atomic.Bool
	e.fake.OnCommand = func(args []string) {
		if len(args) < 7 || (args[0] != "evalsha" && args[0] != "EVALSHA") {
			return
		}
		if args[1] != PoolSystemLeasesBackfillEntry.SHA {
			return
		}
		aid := args[6]
		switch aid {
		case "a_renew":
			if racedRenew.CompareAndSwap(false, true) {
				e.fake.ZSet(leases)["a_renew"] = renewedExp
				e.fake.Hash(attRenew)["lease_exp"] = itoa(renewedExp)
			}
		case "a_complete":
			if racedComplete.CompareAndSwap(false, true) {
				delete(e.fake.ZSets[leases], "a_complete")
				e.fake.Hash(attComplete)["state"] = "succeeded"
			}
		case "a_reassign":
			if racedReassign.CompareAndSwap(false, true) {
				e.fake.Hash(attReassign)["sys"] = "s2"
			}
		}
	}

	report, err := e.entities.BackfillPoolSystemLeases(ctx, poolID, 10)
	if err != nil {
		t.Fatalf("BackfillPoolSystemLeases: %v", err)
	}
	if report.ScannedLeases != 3 || report.IndexedLeases != 2 || report.SkippedLeases != 0 {
		t.Fatalf("report=%+v, want Scanned=3 Indexed=2 Skipped=0", report)
	}

	e.fake.Mu.Lock()
	gotRenewScore, hasRenew := e.fake.ZSets[s1Leases]["a_renew"]
	_, hasCompleted := e.fake.ZSets[s1Leases]["a_complete"]
	_, hasReassignOnS1 := e.fake.ZSets[s1Leases]["a_reassign"]
	gotReassignScore, hasReassignOnS2 := e.fake.ZSets[s2Leases]["a_reassign"]
	e.fake.Mu.Unlock()

	if !hasRenew || gotRenewScore != renewedExp {
		t.Fatalf("a_renew in s1 index=(%v, %d), want (true, %d)", hasRenew, gotRenewScore, renewedExp)
	}
	if hasCompleted {
		t.Fatal("completed lease a_complete was resurrected into derived index")
	}
	if hasReassignOnS1 {
		t.Fatal("reassigned lease a_reassign was indexed under stale holder s1")
	}
	if !hasReassignOnS2 || gotReassignScore != initialExp {
		t.Fatalf("a_reassign in s2 index=(%v, %d), want (true, %d)", hasReassignOnS2, gotReassignScore, initialExp)
	}
}

func TestIndexedDrainFallbackOnStaleEntriesAndMixedWriters(t *testing.T) {
	e := newControlTestEnv(t, 4)
	ctx := t.Context()
	store, err := NewStore(e.pin, e.clock)
	if err != nil {
		t.Fatal(err)
	}
	poolID, sysID := "p_mix", "s_mix"
	leases, _ := PoolLeasesKey(poolID)
	sysKey, _ := PoolSystemKey(poolID, sysID)
	sysLeases, _ := PoolSystemLeasesKey(poolID, sysID)
	marker, _ := PoolSystemLeasesBackfillCompleteKey(poolID)
	expiry := e.clock.Now().Add(time.Hour).UnixMilli()

	// Seed marker and warm Store's cached readiness flag first.
	e.fake.Mu.Lock()
	e.fake.Hash(marker)["__str__"] = poolSystemLeasesBackfillMarkerVersion
	e.fake.Hash(sysKey)["status"] = "draining"
	e.fake.Mu.Unlock()
	if got, err := store.ReapDrainingSystemLeases(ctx, poolID, sysID, 10, Pin{}); err != nil || len(got) != 0 {
		t.Fatalf("warm empty reap=(%v, %v), want ([], nil)", got, err)
	}

	// Case 1: Only stale/ghost entries in derived index + live legacy lease in authoritative ZSET.
	attLegacy, _ := PoolAttemptKey(poolID, "att_legacy_only")
	e.fake.Mu.Lock()
	e.fake.ZSet(sysLeases)["att_ghost_1"] = expiry
	e.fake.ZSet(sysLeases)["att_ghost_2"] = expiry
	e.fake.ZSet(leases)["att_legacy_only"] = expiry
	h := e.fake.Hash(attLegacy)
	h["state"] = "claimed"
	h["sys"] = sysID
	h["job"] = "job_legacy_only"
	h["fence"] = "7"
	h["lease_exp"] = itoa(expiry)
	h["revision"] = "1"
	h["capacity_reserved"] = "1"
	e.fake.Mu.Unlock()

	reaped, err := store.ReapDrainingSystemLeases(ctx, poolID, sysID, 10, Pin{})
	if err != nil || !slices.Equal(reaped, []string{"att_legacy_only"}) {
		t.Fatalf("stale-index fallback reaped=%v err=%v, want [att_legacy_only]", reaped, err)
	}
	e.fake.Mu.Lock()
	ghostCount := len(e.fake.ZSets[sysLeases])
	legacyState := e.fake.Hash(attLegacy)["state"]
	legacyDrainReaped := e.fake.Hash(attLegacy)["drain_reaped"]
	e.fake.Mu.Unlock()
	if ghostCount != 0 || legacyState != "reconciling" || legacyDrainReaped != "1" {
		t.Fatalf("post-fallback ghosts=%d state=%q drain_reaped=%q, want 0 reconciling 1", ghostCount, legacyState, legacyDrainReaped)
	}

	// Case 2: Mixed writers — one indexed lease and one unindexed legacy lease both held.
	attIdx, _ := PoolAttemptKey(poolID, "att_indexed_mix")
	attLeg2, _ := PoolAttemptKey(poolID, "att_legacy_mix")
	e.fake.Mu.Lock()
	e.fake.ZSet(leases)["att_indexed_mix"] = expiry
	e.fake.ZSet(sysLeases)["att_indexed_mix"] = expiry
	e.fake.ZSet(leases)["att_legacy_mix"] = expiry
	for _, pair := range []struct{ key, job string }{{attIdx, "j_idx"}, {attLeg2, "j_leg"}} {
		ah := e.fake.Hash(pair.key)
		ah["state"] = "running"
		ah["sys"] = sysID
		ah["job"] = pair.job
		ah["fence"] = "3"
		ah["lease_exp"] = itoa(expiry)
		ah["revision"] = "1"
	}
	e.fake.Mu.Unlock()

	r1, err := store.ReapDrainingSystemLeases(ctx, poolID, sysID, 10, Pin{})
	if err != nil || !slices.Equal(r1, []string{"att_indexed_mix"}) {
		t.Fatalf("mixed pass 1 reaped=%v err=%v, want [att_indexed_mix]", r1, err)
	}
	r2, err := store.ReapDrainingSystemLeases(ctx, poolID, sysID, 10, Pin{})
	if err != nil || !slices.Equal(r2, []string{"att_legacy_mix"}) {
		t.Fatalf("mixed pass 2 reaped=%v err=%v, want [att_legacy_mix]", r2, err)
	}
}

func TestBackfillPoolSystemLeasesMigrationInterruption(t *testing.T) {
	e := newControlTestEnv(t, 4)
	ctx := t.Context()
	store, err := NewStore(e.pin, e.clock)
	if err != nil {
		t.Fatal(err)
	}
	poolID, sysID := "p_interrupt", "s_int"
	leases, _ := PoolLeasesKey(poolID)
	sysKey, _ := PoolSystemKey(poolID, sysID)
	sysLeases, _ := PoolSystemLeasesKey(poolID, sysID)
	marker, _ := PoolSystemLeasesBackfillCompleteKey(poolID)
	expiry := e.clock.Now().Add(time.Hour).UnixMilli()

	e.fake.Mu.Lock()
	e.fake.Hash(sysKey)["status"] = "draining"
	for _, aid := range []string{"a_1", "a_2", "a_3"} {
		attKey, _ := PoolAttemptKey(poolID, aid)
		e.fake.ZSet(leases)[aid] = expiry
		h := e.fake.Hash(attKey)
		h["state"] = "offered"
		h["sys"] = sysID
		h["job"] = "job_" + aid
		h["fence"] = "1"
		h["lease_exp"] = itoa(expiry)
		h["revision"] = "1"
	}
	e.fake.Mu.Unlock()

	// Interrupt backfill on the second ZSCAN page.
	var calls atomic.Int32
	e.fake.CommandError = func(args []string) *redistest.ReplyError {
		if len(args) >= 2 && args[0] == "zscan" && args[1] == leases {
			if calls.Add(1) == 2 {
				return redistest.ErrReply("ERR injected zscan interruption")
			}
		}
		return nil
	}

	if _, err := e.entities.BackfillPoolSystemLeases(ctx, poolID, 1); err == nil {
		t.Fatal("expected interrupted BackfillPoolSystemLeases to fail")
	}
	e.fake.CommandError = nil

	// Completion marker must NOT be written after interruption.
	e.fake.Mu.Lock()
	done := e.fake.Hash(marker)["__str__"]
	e.fake.Mu.Unlock()
	if done != "" {
		t.Fatalf("interrupted backfill unexpectedly wrote completion marker %q", done)
	}

	// ReapDrainingSystemLeases must still fence leases via legacy fallback while uncompleted.
	reaped, err := store.ReapDrainingSystemLeases(ctx, poolID, sysID, 1, Pin{})
	if err != nil || len(reaped) != 1 {
		t.Fatalf("post-interruption reap=(%v, %v), want 1 lease", reaped, err)
	}

	// Retrying backfill completes cleanly and indexes remaining active leases.
	report, err := e.entities.BackfillPoolSystemLeases(ctx, poolID, 1)
	if err != nil {
		t.Fatalf("retry BackfillPoolSystemLeases: %v", err)
	}
	if report.AlreadyCompleted || report.IndexedLeases != 2 {
		t.Fatalf("retry report=%+v, want AlreadyCompleted=false IndexedLeases=2", report)
	}
	e.fake.Mu.Lock()
	done = e.fake.Hash(marker)["__str__"]
	indexedCount := len(e.fake.ZSets[sysLeases])
	e.fake.Mu.Unlock()
	if done != poolSystemLeasesBackfillMarkerVersion || indexedCount != 2 {
		t.Fatalf("after retry marker=%q indexedCount=%d, want %q and 2", done, indexedCount, poolSystemLeasesBackfillMarkerVersion)
	}
}

func TestPoolSystemLeasesBackfillEntryScriptValidation(t *testing.T) {
	e := newControlTestEnv(t, 4)
	ctx := t.Context()
	leases, _ := PoolLeasesKey("p_val")
	attKey, _ := PoolAttemptKey("p_val", "a1")
	sysLeases, _ := PoolSystemLeasesKey("p_val", "s1")

	if _, err := e.pin.Run(ctx, PoolSystemLeasesBackfillEntry, []string{leases, attKey}, []any{"a1", "s1"}, Pin{}); !errors.Is(translate(err), ErrBadInput) {
		t.Fatalf("short keys err=%v, want ErrBadInput", err)
	}
	if _, err := e.pin.Run(ctx, PoolSystemLeasesBackfillEntry, []string{leases, attKey, sysLeases}, []any{"a1", "s2"}, Pin{}); !errors.Is(translate(err), ErrBadInput) {
		t.Fatalf("mismatched sys key err=%v, want ErrBadInput", err)
	}
}
