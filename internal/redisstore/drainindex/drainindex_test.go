package drainindex

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redistest"
)

func newTestOps(t *testing.T) (*redistest.Server, *redis.Client, Ops, *map[string]bool) {
	t.Helper()
	fake := redistest.NewServer(t)
	client := redis.NewClient(&redis.Options{Addr: fake.Addr})
	t.Cleanup(func() { _ = client.Close() })
	done := map[string]bool{}
	badErr := errors.New("bad input")
	ops := Ops{
		Cmdable: func(_ context.Context, _ string) (redis.Cmdable, error) { return client, nil },
		RunPrune: func(_ context.Context, keys []string, args []any) error {
			fake.Mu.Lock()
			defer fake.Mu.Unlock()
			for _, a := range args {
				delete(fake.ZSet(keys[0]), a.(string))
			}
			return nil
		},
		BackfillCompleted: func(_ context.Context, k string) (bool, error) { return done[k], nil },
		MarkBackfillComplete: func(_ context.Context, k string) error {
			done[k] = true
			return nil
		},
		CheckSystemID: func(id string) error {
			if id == "" || id == "bad" {
				return errors.New("bad id")
			}
			return nil
		},
		SystemEntityKey: func(id string) (string, error) {
			if id == "bad" {
				return "", errors.New("bad")
			}
			return "{tenant:ctl-system}:ent:" + id, nil
		},
		DrainingIndexKey:         func() string { return "{tenant:ctl-system}:idx:draining" },
		DrainingBackfillKey:      func() string { return "{tenant:ctl-system}:idx-draining-backfill-complete" },
		PoolLeasesKey:            func(p string) (string, error) { return "{pool:" + p + "}:leases", nil },
		PoolSystemLeasesKey:      func(p, s string) (string, error) { return "{pool:" + p + "}:sys:" + s + ":leases", nil },
		PoolAttemptKey:           func(p, a string) (string, error) { return "{pool:" + p + "}:att:" + a, nil },
		PoolSysLeasesBackfillKey: func(p string) (string, error) { return "{pool:" + p + "}:idx:sys-leases-backfill-complete", nil },
		ChunkLimit:               2,
		ErrBadInput:              badErr,
	}
	return fake, client, ops, &done
}

func TestDrainingIndexSyncListPruneAndBackfill(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	fake, _, ops, _ := newTestOps(t)
	now := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	past := now.Add(-time.Second)

	if err := SyncSystemDrainingIndex(ctx, ops, "s1", domain.SystemDraining, &past); err != nil {
		t.Fatal(err)
	}
	due, err := ListDueDrainingSystemIDs(ctx, ops, now, 0, 10)
	if err != nil || !slices.Equal(due, []string{"s1"}) {
		t.Fatalf("due=%v err=%v", due, err)
	}
	if err := SyncSystemDrainingIndex(ctx, ops, "s1", domain.SystemOnline, nil); err != nil {
		t.Fatal(err)
	}
	if err := SyncSystemDrainingIndex(ctx, ops, "bad", domain.SystemDraining, &past); !errors.Is(err, ops.ErrBadInput) {
		t.Fatalf("bad id err=%v", err)
	}
	if _, err := ListDueDrainingSystemIDs(ctx, ops, now, -1, 1); !errors.Is(err, ops.ErrBadInput) {
		t.Fatalf("bad offset err=%v", err)
	}
	if err := PruneSystemDrainingIDs(ctx, ops, "s1", "s2", "s3"); err != nil {
		t.Fatal(err)
	}
	if err := PruneSystemDrainingIDs(ctx, ops, "bad"); !errors.Is(err, ops.ErrBadInput) {
		t.Fatalf("prune bad err=%v", err)
	}

	sysRaw, _ := json.Marshal(domain.System{ID: "s2", PoolID: "p1", Status: domain.SystemDraining, DrainDeadlineAt: &past})
	poolRaw := json.RawMessage(`{"id":"p1"}`)
	ops.Scan = func(_ context.Context, kind domain.EntityKind, _ string, _ int) ([]json.RawMessage, string, error) {
		if kind == domain.KindSystem {
			return []json.RawMessage{sysRaw, json.RawMessage("{bad")}, "", nil
		}
		return []json.RawMessage{poolRaw}, "", nil
	}
	fake.Mu.Lock()
	fake.ZSet("{pool:p1}:leases")["a1"] = 1000
	fake.ZSet("{pool:p1}:leases")["a2"] = 2000
	fake.Hash("{pool:p1}:att:a1")["sys"] = "s2"
	fake.Mu.Unlock()

	var ready atomic.Bool
	if ok, err := SystemDrainingIndexBackfillCompleted(ctx, ops, &ready); err != nil || ok {
		t.Fatalf("before backfill=(%v, %v)", ok, err)
	}
	rep, err := BackfillSystemDrainingIndex(ctx, ops, &ready, 10)
	if err != nil || rep.IndexedSystems != 1 || rep.SkippedSystems != 1 {
		t.Fatalf("BackfillSystemDrainingIndex=(%+v, %v)", rep, err)
	}
	if ok, err := SystemDrainingIndexBackfillCompleted(ctx, ops, &ready); err != nil || !ok {
		t.Fatalf("after backfill=(%v, %v)", ok, err)
	}
	rep2, err := BackfillSystemDrainingIndex(ctx, ops, &ready, 10)
	if err != nil || !rep2.AlreadyCompleted {
		t.Fatalf("second backfill=(%+v, %v)", rep2, err)
	}
	lrep, err := BackfillPoolSystemLeasesIndexes(ctx, ops, 1)
	if err != nil || lrep.IndexedLeases != 1 || lrep.SkippedLeases != 1 {
		t.Fatalf("BackfillPoolSystemLeasesIndexes=(%+v, %v)", lrep, err)
	}
	lrep2, err := BackfillPoolSystemLeasesIndexes(ctx, ops, 1)
	if err != nil || !lrep2.AlreadyCompleted {
		t.Fatalf("second pool backfill=(%+v, %v)", lrep2, err)
	}
}

func TestCandidatesBuildDecodeAndResolve(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	fake, client, ops, _ := newTestOps(t)
	var readyCache sync.Map

	fake.Mu.Lock()
	fake.ZSet("{pool:p1}:leases")["a1"] = 100
	fake.ZSet("{pool:p1}:leases")["a2"] = 200
	fake.Hash("{pool:p1}:att:a1")["sys"] = "s1"
	fake.Hash("{pool:p1}:att:a2")["sys"] = "s2"
	fake.Mu.Unlock()

	// Fallback path before marker.
	cands, err := FindSystemLeaseCandidates(ctx, client, &readyCache, "p1", "{pool:p1}:leases", "{pool:p1}:sys:s1:leases", "{pool:p1}:idx:sys-leases-backfill-complete", "1", "s1", 10, ops.PoolAttemptKey)
	if err != nil || !slices.Equal(cands, []string{"a1"}) {
		t.Fatalf("fallback cands=%v err=%v", cands, err)
	}
	// Indexed path + cached path after marker.
	if err := client.Set(ctx, "{pool:p1}:idx:sys-leases-backfill-complete", "1", 0).Err(); err != nil {
		t.Fatal(err)
	}
	fake.Mu.Lock()
	fake.ZSet("{pool:p1}:sys:s1:leases")["a1"] = 100
	fake.Mu.Unlock()
	for range 2 {
		cands, err = FindSystemLeaseCandidates(ctx, client, &readyCache, "p1", "{pool:p1}:leases", "{pool:p1}:sys:s1:leases", "{pool:p1}:idx:sys-leases-backfill-complete", "1", "s1", 10, ops.PoolAttemptKey)
		if err != nil || !slices.Equal(cands, []string{"a1"}) {
			t.Fatalf("indexed cands=%v err=%v", cands, err)
		}
	}

	keys, args := BuildDrainReapScriptArgs("p1", "s1", 500, "ctr", "leases", "actions", "sys", "sysLeases", []string{"a1"}, ops.PoolAttemptKey)
	if len(keys) != 6 || len(args) != 3 {
		t.Fatalf("keys=%d args=%d", len(keys), len(args))
	}
	decoded, err := DecodeDrainReapReply([]any{"a1"})
	if err != nil || !slices.Equal(decoded, []string{"a1"}) {
		t.Fatalf("decoded=%v err=%v", decoded, err)
	}
	if _, err := DecodeDrainReapReply("bad"); err == nil {
		t.Fatal("expected error for non-slice reply")
	}
	if _, err := DecodeDrainReapReply([]any{123}); err == nil {
		t.Fatal("expected error for non-string item")
	}
	sysKeys, err := ResolveExpiredAttemptSystemLeaseKeys(ctx, client, "p1", []string{"{pool:p1}:att:a1", "{pool:p1}:att:a2"}, ops.PoolSystemLeasesKey)
	if err != nil || len(sysKeys) != 2 {
		t.Fatalf("sysKeys=%v err=%v", sysKeys, err)
	}
	if empty, err := ResolveExpiredAttemptSystemLeaseKeys(ctx, client, "p1", nil, ops.PoolSystemLeasesKey); err != nil || len(empty) != 0 {
		t.Fatalf("empty ResolveExpiredAttemptSystemLeaseKeys=(%v, %v)", empty, err)
	}
	_ = fmt.Sprint(sysKeys)
}

func TestDrainIndexErrorsAndFallbackDedup(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	fake, client, ops, _ := newTestOps(t)
	okKey := func(a string) (string, error) { return a, nil }
	okKey2 := func(a, b string) (string, error) { return a + ":" + b, nil }
	badKey := func(string) (string, error) { return "", errors.New("bad") }
	badKey2 := func(string, string) (string, error) { return "", errors.New("bad") }
	if _, _, _, _, _, _, err := ResolveDrainReapKeys("p1", "s1", okKey, okKey, okKey, okKey, okKey2, okKey2); err != nil {
		t.Fatalf("ResolveDrainReapKeys ok: %v", err)
	}
	cases := []struct {
		c, l, a, comp func(string) (string, error)
		s, sl         func(string, string) (string, error)
	}{
		{badKey, okKey, okKey, okKey, okKey2, okKey2},
		{okKey, badKey, okKey, okKey, okKey2, okKey2},
		{okKey, okKey, badKey, okKey, okKey2, okKey2},
		{okKey, okKey, okKey, okKey, badKey2, okKey2},
		{okKey, okKey, okKey, okKey, okKey2, badKey2},
		{okKey, okKey, okKey, badKey, okKey2, okKey2},
	}
	for i, tc := range cases {
		if _, _, _, _, _, _, err := ResolveDrainReapKeys("p1", "s1", tc.c, tc.l, tc.a, tc.comp, tc.s, tc.sl); err == nil {
			t.Fatalf("case %d: expected error", i)
		}
	}
	if err := PruneSystemDrainingIDs(ctx, ops); err != nil {
		t.Fatalf("empty prune: %v", err)
	}
	if _, err := BackfillSystemDrainingIndex(ctx, ops, nil, 0); !errors.Is(err, ops.ErrBadInput) {
		t.Fatalf("BackfillSystemDrainingIndex(0) err=%v", err)
	}
	if _, err := BackfillPoolSystemLeasesIndex(ctx, ops, "p1", 0); !errors.Is(err, ops.ErrBadInput) {
		t.Fatalf("BackfillPoolSystemLeasesIndex(0) err=%v", err)
	}
	if _, err := BackfillPoolSystemLeasesIndexes(ctx, ops, 0); !errors.Is(err, ops.ErrBadInput) {
		t.Fatalf("BackfillPoolSystemLeasesIndexes(0) err=%v", err)
	}
	errOps := ops
	errOps.Cmdable = func(context.Context, string) (redis.Cmdable, error) { return nil, errors.New("cmd") }
	if err := SyncSystemDrainingIndex(ctx, errOps, "s1", domain.SystemOnline, nil); err == nil {
		t.Fatal("expected cmdable error")
	}
	if _, err := ListDueDrainingSystemIDs(ctx, errOps, time.Now(), 0, 1); err == nil {
		t.Fatal("expected list cmdable error")
	}
	errOps.BackfillCompleted = func(context.Context, string) (bool, error) { return false, errors.New("bf") }
	if _, err := SystemDrainingIndexBackfillCompleted(ctx, errOps, nil); err == nil {
		t.Fatal("expected backfill completed error")
	}
	if _, err := BackfillSystemDrainingIndex(ctx, errOps, nil, 1); err == nil {
		t.Fatal("expected backfill err")
	}
	if _, err := BackfillPoolSystemLeasesIndex(ctx, errOps, "p1", 1); err == nil {
		t.Fatal("expected pool backfill err")
	}
	badPoolOps := ops
	badPoolOps.PoolSysLeasesBackfillKey = func(string) (string, error) { return "", errors.New("bad") }
	if _, err := BackfillPoolSystemLeasesIndex(ctx, badPoolOps, "p1", 1); !errors.Is(err, ops.ErrBadInput) {
		t.Fatalf("expected bad pool key err, got %v", err)
	}
	var readyCache2 sync.Map
	fake.Mu.Lock()
	fake.ZSet("{pool:p2}:sys:s1:leases")["a_init"] = 50
	fake.ZSet("{pool:p2}:leases")["a_init"] = 50
	fake.ZSet("{pool:p2}:leases")["a_fb1"] = 60
	fake.ZSet("{pool:p2}:leases")["a_fb2"] = 70
	fake.Hash("{pool:p2}:att:a_init")["sys"] = "s1"
	fake.Hash("{pool:p2}:att:a_fb1")["sys"] = "s1"
	fake.Hash("{pool:p2}:att:a_fb2")["sys"] = "s1"
	fake.Mu.Unlock()
	fb, err := FindSystemLeaseCandidates(ctx, client, &readyCache2, "p2", "{pool:p2}:leases", "{pool:p2}:sys:s1:leases", "{pool:p2}:idx:sys-leases-backfill-complete", "1", "s1", 2, ops.PoolAttemptKey)
	if err != nil || len(fb) != 2 {
		t.Fatalf("fallback dedup+limit=(%v, %v), want len 2", fb, err)
	}
	dedupKeys, err := ResolveExpiredAttemptSystemLeaseKeys(ctx, client, "p2", []string{"{pool:p2}:att:a_init", "{pool:p2}:att:a_fb1", "{pool:p2}:att:missing"}, ops.PoolSystemLeasesKey)
	if err != nil || len(dedupKeys) != 1 {
		t.Fatalf("dedupKeys=%v err=%v", dedupKeys, err)
	}
}
