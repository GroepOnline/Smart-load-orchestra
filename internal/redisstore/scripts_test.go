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

func newClient(t *testing.T, addr string) *redis.Client {
	t.Helper()
	client := redis.NewClient(&redis.Options{Addr: addr})
	t.Cleanup(func() { _ = client.Close() })
	return client
}

func TestClaimAttemptLifecycle(t *testing.T) {
	env := newEnv(t, nil)
	ctx := context.Background()
	env.seedSystem(t, "p1", "s1", "online")
	env.seedAttempt(t, "p1", "a1", "offered", "jit_ephemeral")

	fence, exp, err := env.claimWithTTL(ctx, "p1", "s1", "a1", 20*time.Second, "", Pin{})
	if err != nil {
		t.Fatal(err)
	}
	wantExp := env.clock.Now().UnixMilli() + 20_000
	if fence != 1 || exp != wantExp {
		t.Fatalf("fence=%d exp=%d, want fence=1 exp=%d", fence, exp, wantExp)
	}
	if state, _ := env.attemptField(t, "p1", "a1", "state"); state != "claimed" {
		t.Fatalf("state=%q, want claimed", state)
	}
	ctr, _ := PoolCtrKey("p1")
	if got := env.hashField(t, ctr, "inflight"); got != "1" {
		t.Fatalf("inflight=%q, want 1", got)
	}
	actions, _ := PoolBudgetActionsKey("p1")
	if got := env.fake.ZSets[actions]["a1"]; got != env.clock.Now().UnixMilli() {
		t.Fatalf("claim lifecycle action due=%d, want %d", got, env.clock.Now().UnixMilli())
	}
}

func TestAckLifecycleActionComparesObservedState(t *testing.T) {
	env := newEnv(t, nil)
	ctx := context.Background()
	env.seedSystem(t, "p1", "s1", "online")
	env.seedAttempt(t, "p1", "a1", "offered", "jit_ephemeral")
	if _, _, err := env.claimWithTTL(ctx, "p1", "s1", "a1", time.Second, "", Pin{}); err != nil {
		t.Fatal(err)
	}
	actions, _ := PoolBudgetActionsKey("p1")

	acked, err := env.store.AckLifecycleAction(ctx, "p1", "a1", "offered", Pin{})
	if err != nil || acked {
		t.Fatalf("stale offered ack=%v err=%v, want false nil", acked, err)
	}
	if _, ok := env.fake.ZSets[actions]["a1"]; !ok {
		t.Fatal("stale lifecycle acknowledgement removed a newer claim obligation")
	}

	acked, err = env.store.AckLifecycleAction(ctx, "p1", "a1", "claimed", Pin{})
	if err != nil || !acked {
		t.Fatalf("exact claimed ack=%v err=%v, want true nil", acked, err)
	}
	if _, ok := env.fake.ZSets[actions]["a1"]; ok {
		t.Fatal("exact lifecycle acknowledgement did not remove the obligation")
	}

	if _, err := env.store.AckLifecycleAction(ctx, "p1", "a1", "succeeded", Pin{}); !errors.Is(err, ErrBadInput) {
		t.Fatalf("terminal observed state err=%v, want ErrBadInput", err)
	}
}

func TestClaimAttemptRejects(t *testing.T) {
	env := newEnv(t, nil)
	ctx := context.Background()

	t.Run("system offline", func(t *testing.T) {
		env.seedSystem(t, "p1", "s1", "draining")
		env.seedAttempt(t, "p1", "a1", "offered", "cd")
		_, _, err := env.claimWithTTL(ctx, "p1", "s1", "a1", time.Second, "", Pin{})
		if !errors.Is(err, ErrSystemNotOnline) {
			t.Fatalf("err=%v, want ErrSystemNotOnline", err)
		}
	})

	t.Run("system missing", func(t *testing.T) {
		env.seedAttempt(t, "p2", "a1", "offered", "cd")
		_, _, err := env.claimWithTTL(ctx, "p2", "ghost", "a1", time.Second, "", Pin{})
		if !errors.Is(err, ErrSystemNotOnline) {
			t.Fatalf("err=%v, want ErrSystemNotOnline", err)
		}
	})

	t.Run("attempt missing", func(t *testing.T) {
		env.seedSystem(t, "p3", "s1", "online")
		_, _, err := env.claimWithTTL(ctx, "p3", "s1", "gone", time.Second, "", Pin{})
		if !errors.Is(err, ErrNoAttempt) {
			t.Fatalf("err=%v, want ErrNoAttempt", err)
		}
	})

	t.Run("attempt not claimable", func(t *testing.T) {
		env.seedSystem(t, "p4", "s1", "online")
		env.seedAttempt(t, "p4", "a1", "succeeded", "cd")
		_, _, err := env.claimWithTTL(ctx, "p4", "s1", "a1", time.Second, "", Pin{})
		if !errors.Is(err, ErrAttemptNotClaimable) {
			t.Fatalf("err=%v, want ErrAttemptNotClaimable", err)
		}
	})
}

func TestRenewLeaseFencing(t *testing.T) {
	env := newEnv(t, nil)
	ctx := context.Background()
	env.seedSystem(t, "p1", "s1", "online")
	env.seedAttempt(t, "p1", "a1", "offered", "http-burst")

	fence, _, err := env.claimWithTTL(ctx, "p1", "s1", "a1", time.Second, "", Pin{})
	if err != nil {
		t.Fatal(err)
	}

	t.Run("renew transitions to running", func(t *testing.T) {
		exp, err := env.renewWithTTL(ctx, "p1", "s1", "a1", fence, 45*time.Second, Pin{})
		if err != nil {
			t.Fatal(err)
		}
		want := env.clock.Now().UnixMilli() + 45_000
		if exp != want {
			t.Fatalf("exp=%d, want %d", exp, want)
		}
		if state, _ := env.attemptField(t, "p1", "a1", "state"); state != "running" {
			t.Fatalf("state=%q, want running", state)
		}
		actions, _ := PoolBudgetActionsKey("p1")
		if got := env.fake.ZSets[actions]["a1"]; got != env.clock.Now().UnixMilli() {
			t.Fatalf("first renew lifecycle action due=%d, want %d", got, env.clock.Now().UnixMilli())
		}
		if err := env.store.AckBudgetAction(ctx, "p1", "a1", Pin{}); err != nil {
			t.Fatal(err)
		}
		env.clock.Advance(time.Second)
		if _, err := env.renewWithTTL(ctx, "p1", "s1", "a1", fence, 45*time.Second, Pin{}); err != nil {
			t.Fatal(err)
		}
		if _, ok := env.fake.ZSets[actions]["a1"]; ok {
			t.Fatal("steady-state heartbeat renewal requeued lifecycle reconciliation")
		}
	})

	t.Run("fence mismatch", func(t *testing.T) {
		_, err := env.renewWithTTL(ctx, "p1", "s1", "a1", fence+99, time.Second, Pin{})
		if !errors.Is(err, ErrFenceMismatch) {
			t.Fatalf("err=%v, want ErrFenceMismatch", err)
		}
	})

	t.Run("nil fence", func(t *testing.T) {
		env.seedAttempt(t, "p1", "a2", "offered", "cd")
		_, err := env.renewWithTTL(ctx, "p1", "s1", "a2", 7, time.Second, Pin{})
		if !errors.Is(err, ErrFenceMismatch) {
			t.Fatalf("err=%v, want ErrFenceMismatch", err)
		}
	})

	t.Run("wrong holder", func(t *testing.T) {
		env.seedSystem(t, "p1", "s2", "online")
		_, err := env.renewWithTTL(ctx, "p1", "s2", "a1", fence, time.Second, Pin{})
		if !errors.Is(err, ErrNotHolder) {
			t.Fatalf("err=%v, want ErrNotHolder", err)
		}
	})

	t.Run("system offline", func(t *testing.T) {
		env.seedSystem(t, "p1", "s3", "offline")
		env.seedAttempt(t, "p1", "a3", "offered", "cd")
		f3, _, err := env.claimWithTTL(ctx, "p1", "s1", "a3", time.Second, "", Pin{})
		if err != nil {
			t.Fatal(err)
		}
		env.fake.Mu.Lock()
		k, _ := PoolSystemKey("p1", "s1")
		env.fake.Hash(k)["status"] = "offline"
		env.fake.Mu.Unlock()
		_, err = env.renewWithTTL(ctx, "p1", "s1", "a3", f3, time.Second, Pin{})
		if !errors.Is(err, ErrSystemNotOnline) {
			t.Fatalf("err=%v, want ErrSystemNotOnline", err)
		}
	})
}

func TestProjectHeartbeat(t *testing.T) {
	env := newEnv(t, nil)
	ctx := context.Background()
	env.seedSystem(t, "p1", "s1", "online")
	disk := int64(4096)

	err := env.store.ProjectHeartbeat(ctx, "p1", "s1", domain.SystemOnline, 2, domain.Resources{
		CPUMillis:   1000,
		MemoryBytes: 2048,
		DiskBytes:   &disk,
	}, Pin{})
	if err != nil {
		t.Fatal(err)
	}

	sys, _ := PoolSystemKey("p1", "s1")
	for field, want := range map[string]string{
		"status":          "online",
		"available_slots": "2",
		"cpu_millis":      "1000",
		"memory_bytes":    "2048",
		"disk_bytes":      "4096",
		"heartbeat_ms":    strconv.FormatInt(env.clock.Now().UnixMilli(), 10),
	} {
		if got := env.hashField(t, sys, field); got != want {
			t.Fatalf("%s=%q, want %q", field, got, want)
		}
	}

	if err := env.store.ProjectHeartbeat(ctx, "p1", "s1", domain.SystemOnline, -1, domain.Resources{CPUMillis: 1, MemoryBytes: 1}, Pin{}); !errors.Is(err, ErrBadInput) {
		t.Fatalf("negative slots err=%v, want ErrBadInput", err)
	}
}

func TestCompleteAttempt(t *testing.T) {
	env := newEnv(t, nil)
	ctx := context.Background()
	env.seedSystem(t, "p1", "s1", "online")
	env.seedAttempt(t, "p1", "a1", "offered", "external-ci")
	env.seedAttempt(t, "p1", "a2", "offered", "external-ci")

	fence, _, err := env.claimWithTTL(ctx, "p1", "s1", "a1", time.Second, "", Pin{})
	if err != nil {
		t.Fatal(err)
	}
	fence2, _, err := env.claimWithTTL(ctx, "p1", "s1", "a2", time.Second, "", Pin{})
	if err != nil {
		t.Fatal(err)
	}
	ctr, _ := PoolCtrKey("p1")
	if got := env.hashField(t, ctr, "inflight"); got != "2" {
		t.Fatalf("inflight=%q, want 2", got)
	}

	t.Run("succeeded clears lease and streak", func(t *testing.T) {
		err := env.store.CompleteAttemptWithLegacyBudgetEvidence(ctx, "p1", "s1", "a1", fence, OutcomeSucceeded, domain.OutcomeClassPassed, "", "", 1, nil, nil, "", Pin{})
		if err != nil {
			t.Fatal(err)
		}
		if state, _ := env.attemptField(t, "p1", "a1", "state"); state != "succeeded" {
			t.Fatalf("state=%q", state)
		}
		if got, _ := env.attemptField(t, "p1", "a1", "fence"); got != itoa(fence) {
			t.Fatalf("completion lost fence: %q", got)
		}
		if got := env.hashField(t, ctr, "inflight"); got != "1" {
			t.Fatalf("inflight=%q, want 1", got)
		}
		sys, _ := PoolSystemKey("p1", "s1")
		if got := env.hashField(t, sys, "err_streak"); got != "0" {
			t.Fatalf("err_streak=%q, want 0", got)
		}
	})

	t.Run("failed bumps streak", func(t *testing.T) {
		err := env.store.CompleteAttemptWithLegacyBudgetEvidence(ctx, "p1", "s1", "a2", fence2, OutcomeFailed, domain.OutcomeClassFailed, "oom", "", 1, nil, nil, "", Pin{})
		if err != nil {
			t.Fatal(err)
		}
		sys, _ := PoolSystemKey("p1", "s1")
		if got := env.hashField(t, sys, "err_streak"); got != "1" {
			t.Fatalf("err_streak=%q, want 1", got)
		}
	})

	t.Run("fence mismatch", func(t *testing.T) {
		env.seedAttempt(t, "p1", "a3", "offered", "cd")
		f3, _, err := env.claimWithTTL(ctx, "p1", "s1", "a3", time.Second, "", Pin{})
		if err != nil {
			t.Fatal(err)
		}
		err = env.store.CompleteAttemptWithLegacyBudgetEvidence(ctx, "p1", "s1", "a3", f3+1, OutcomeSucceeded, domain.OutcomeClassPassed, "", "", 1, nil, nil, "", Pin{})
		if !errors.Is(err, ErrFenceMismatch) {
			t.Fatalf("err=%v, want ErrFenceMismatch", err)
		}
	})

	t.Run("nil fence", func(t *testing.T) {
		env.seedAttempt(t, "p1", "a4", "offered", "cd")
		err := env.store.CompleteAttemptWithLegacyBudgetEvidence(ctx, "p1", "s1", "a4", 1, OutcomeSucceeded, domain.OutcomeClassPassed, "", "", 1, nil, nil, "", Pin{})
		if !errors.Is(err, ErrFenceMismatch) {
			t.Fatalf("err=%v, want ErrFenceMismatch", err)
		}
	})

	t.Run("bad outcome", func(t *testing.T) {
		env.seedAttempt(t, "p1", "a5", "offered", "cd")
		f5, _, err := env.claimWithTTL(ctx, "p1", "s1", "a5", time.Second, "", Pin{})
		if err != nil {
			t.Fatal(err)
		}
		err = env.store.CompleteAttemptWithLegacyBudgetEvidence(ctx, "p1", "s1", "a5", f5, Outcome("weird"), domain.OutcomeClassPassed, "", "", 1, nil, nil, "", Pin{})
		if !errors.Is(err, ErrBadOutcome) {
			t.Fatalf("err=%v, want ErrBadOutcome", err)
		}
	})

	t.Run("exact terminal completion replay is idempotent", func(t *testing.T) {
		before := env.hashField(t, ctr, "inflight")
		if err := env.store.CompleteAttemptWithLegacyBudgetEvidence(ctx, "p1", "s1", "a1", fence, OutcomeSucceeded, domain.OutcomeClassPassed, "", "", 1, nil, nil, "", Pin{}); err != nil {
			t.Fatalf("exact terminal replay err=%v, want nil", err)
		}
		if got := env.hashField(t, ctr, "inflight"); got != before {
			t.Fatalf("terminal replay changed inflight=%q, want %q", got, before)
		}
	})

	t.Run("terminal digest evidence is immutable but unknown retry is a no-op", func(t *testing.T) {
		env.seedAttempt(t, "p1", "a6", "offered", "cd")
		f6, _, err := env.claimWithTTL(ctx, "p1", "s1", "a6", time.Second, "", Pin{})
		if err != nil {
			t.Fatal(err)
		}
		digest := "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
		if err := env.store.CompleteAttemptWithLegacyBudgetEvidence(ctx, "p1", "s1", "a6", f6, OutcomeSucceeded, domain.OutcomeClassPassed, "", digest, 1, nil, nil, "", Pin{}); err != nil {
			t.Fatal(err)
		}
		if err := env.store.CompleteAttemptWithLegacyBudgetEvidence(ctx, "p1", "s1", "a6", f6, OutcomeSucceeded, domain.OutcomeClassPassed, "", "", 1, nil, nil, "", Pin{}); err != nil {
			t.Fatalf("legacy terminal retry without digest err=%v, want idempotent no-op", err)
		}
		if err := env.store.CompleteAttemptWithLegacyBudgetEvidence(ctx, "p1", "s1", "a6", f6, OutcomeSucceeded, domain.OutcomeClassPassed, "", digest, 1, nil, nil, "", Pin{}); err != nil {
			t.Fatalf("exact digest terminal replay err=%v, want nil", err)
		}
		conflicting := "sha256:ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff"
		if err := env.store.CompleteAttemptWithLegacyBudgetEvidence(ctx, "p1", "s1", "a6", f6, OutcomeSucceeded, domain.OutcomeClassPassed, "", conflicting, 1, nil, nil, "", Pin{}); !errors.Is(err, ErrAttemptState) {
			t.Fatalf("conflicting digest err=%v, want ErrAttemptState", err)
		}
	})

	t.Run("conflicting terminal completion rejects terminal state", func(t *testing.T) {
		err := env.store.CompleteAttemptWithLegacyBudgetEvidence(ctx, "p1", "s1", "a1", fence, OutcomeFailed, domain.OutcomeClassFailed, "", "", 1, nil, nil, "", Pin{})
		if !errors.Is(err, ErrAttemptState) {
			t.Fatalf("err=%v, want ErrAttemptState", err)
		}
	})
}

func TestReapExpiredLeases(t *testing.T) {
	env := newEnv(t, nil)
	ctx := context.Background()
	env.seedSystem(t, "p1", "s1", "online")
	for _, kind := range []string{"jit_ephemeral", "external-ci", "http-burst", "cd"} {
		env.seedAttempt(t, "p1", "a-"+kind, "offered", kind)
	}

	fences := map[string]int64{}
	for _, kind := range []string{"jit_ephemeral", "external-ci", "http-burst", "cd"} {
		f, _, err := env.claimWithTTL(ctx, "p1", "s1", "a-"+kind, time.Second, "", Pin{})
		if err != nil {
			t.Fatal(err)
		}
		fences[kind] = f
	}

	env.clock.Advance(2 * time.Second)
	reaped, err := env.store.ReapExpiredLeases(ctx, "p1", 4, Pin{})
	if err != nil {
		t.Fatal(err)
	}
	if len(reaped) != 4 {
		t.Fatalf("reaped=%v, want 4", reaped)
	}

	for _, kind := range []string{"jit_ephemeral", "external-ci", "http-burst", "cd"} {
		state, _ := env.attemptField(t, "p1", "a-"+kind, "state")
		if state != "reconciling" {
			t.Fatalf("%s state=%q, want reconciling", kind, state)
		}
		fence, _ := env.attemptField(t, "p1", "a-"+kind, "fence")
		if fence == "" || fence == itoa(fences[kind]) {
			t.Fatalf("%s fence not rotated: %q", kind, fence)
		}
		_, err := env.renewWithTTL(ctx, "p1", "s1", "a-"+kind, fences[kind], time.Second, Pin{})
		if !errors.Is(err, ErrFenceMismatch) {
			t.Fatalf("%s stale renew err=%v, want ErrFenceMismatch", kind, err)
		}
	}
	ctr, _ := PoolCtrKey("p1")
	if got := env.hashField(t, ctr, "inflight"); got != "0" {
		t.Fatalf("inflight=%q, want 0", got)
	}

	t.Run("reconciling cannot be claimed", func(t *testing.T) {
		_, _, err := env.claimWithTTL(ctx, "p1", "s1", "a-cd", time.Second, "", Pin{})
		if !errors.Is(err, ErrAttemptNotClaimable) {
			t.Fatalf("claim: %v", err)
		}
	})

	t.Run("idempotent", func(t *testing.T) {
		reaped, err := env.store.ReapExpiredLeases(ctx, "p1", 4, Pin{})
		if err != nil {
			t.Fatal(err)
		}
		if len(reaped) != 0 {
			t.Fatalf("reaped=%v, want none ", reaped)
		}
	})
}

func TestReapDeclaresAttemptKeys(t *testing.T) {
	env := newEnv(t, nil)
	ctx := context.Background()
	env.seedSystem(t, "p1", "s1", "online")
	for _, id := range []string{"a1", "a2"} {
		env.seedAttempt(t, "p1", id, "offered", "cd")
		if _, _, err := env.claimWithTTL(ctx, "p1", "s1", id, time.Second, "", Pin{}); err != nil {
			t.Fatal(err)
		}
	}
	env.clock.Advance(2 * time.Second)

	var evalArgs []string
	env.fake.Mu.Lock()
	env.fake.OnCommand = func(args []string) {
		if strings.EqualFold(args[0], "EVALSHA") && strings.EqualFold(args[1], ReapExpiredLeases.SHA) {
			evalArgs = append([]string(nil), args[1:]...)
		}
	}
	env.fake.Mu.Unlock()

	reaped, err := env.store.ReapExpiredLeases(ctx, "p1", 10, Pin{})
	if err != nil || len(reaped) != 2 {
		t.Fatalf("reaped=%v err=%v", reaped, err)
	}
	ctr, _ := PoolCtrKey("p1")
	leases, _ := PoolLeasesKey("p1")
	att1, _ := PoolAttemptKey("p1", "a1")
	att2, _ := PoolAttemptKey("p1", "a2")
	sysLeases, _ := PoolSystemLeasesKey("p1", "s1")
	want := []string{ReapExpiredLeases.SHA, "6", ctr, leases, strings.TrimSuffix(ctr, ":ctr") + ":budget_actions", att1, att2, sysLeases,
		itoa(env.clock.Now().UnixMilli()), "2", "a1", "a2", "s1"}
	env.fake.Mu.Lock()
	defer env.fake.Mu.Unlock()
	if strings.Join(evalArgs, " ") != strings.Join(want, " ") {
		t.Fatalf("EVALSHA args=%q, want %q", evalArgs, want)
	}
}

func TestReapRechecksLeaseInsideScript(t *testing.T) {
	for _, tc := range []struct {
		name   string
		mutate func(z map[string]int64, now int64)
		member bool
	}{
		{"renewed after read", func(z map[string]int64, now int64) { z["a1"] = now + 60_000 }, true},
		{"completed after read", func(z map[string]int64, _ int64) { delete(z, "a1") }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := newEnv(t, nil)
			ctx := context.Background()
			env.seedSystem(t, "p1", "s1", "online")
			env.seedAttempt(t, "p1", "a1", "offered", "cd")
			fence, _, err := env.claimWithTTL(ctx, "p1", "s1", "a1", time.Second, "", Pin{})
			if err != nil {
				t.Fatal(err)
			}
			env.clock.Advance(2 * time.Second)
			leases, _ := PoolLeasesKey("p1")
			now := env.clock.Now().UnixMilli()
			env.fake.Mu.Lock()
			env.fake.OnCommand = func(args []string) {
				if strings.EqualFold(args[0], "EVALSHA") && strings.EqualFold(args[1], ReapExpiredLeases.SHA) {
					tc.mutate(env.fake.ZSet(leases), now)
				}
			}
			env.fake.Mu.Unlock()

			reaped, err := env.store.ReapExpiredLeases(ctx, "p1", 10, Pin{})
			if err != nil || len(reaped) != 0 {
				t.Fatalf("reaped=%v err=%v, want none", reaped, err)
			}
			if state, _ := env.attemptField(t, "p1", "a1", "state"); state != "claimed" {
				t.Fatalf("state=%q, want claimed", state)
			}
			if got, _ := env.attemptField(t, "p1", "a1", "fence"); got != itoa(fence) {
				t.Fatalf("fence rotated to %q", got)
			}
			env.fake.Mu.Lock()
			_, present := env.fake.ZSets[leases]["a1"]
			env.fake.Mu.Unlock()
			if present != tc.member {
				t.Fatalf("lease member present=%v, want %v", present, tc.member)
			}
		})
	}
}

// A lease member the attempt-id grammar rejects must not stall reaping: the
// candidate read is oldest-first, so a member that is never removed would fill
// every later batch.
func TestReapDropsUnaddressableLeaseMembers(t *testing.T) {
	env := newEnv(t, nil)
	ctx := context.Background()
	env.seedSystem(t, "p1", "s1", "online")
	env.seedAttempt(t, "p1", "a1", "offered", "cd")
	if _, _, err := env.claimWithTTL(ctx, "p1", "s1", "a1", time.Second, "", Pin{}); err != nil {
		t.Fatal(err)
	}
	ctr, _ := PoolCtrKey("p1")
	leases, _ := PoolLeasesKey("p1")
	start := env.clock.Now().UnixMilli()
	env.fake.Mu.Lock()
	z := env.fake.ZSet(leases)
	z["bad{1}"] = start - 2
	z[""] = start - 1
	z["late}"] = start + 60_000
	env.fake.Mu.Unlock()
	env.clock.Advance(2 * time.Second)

	var reaped []string
	for i := range 3 {
		got, err := env.store.ReapExpiredLeases(ctx, "p1", 1, Pin{})
		if err != nil {
			t.Fatalf("reap %d: %v", i, err)
		}
		reaped = append(reaped, got...)
	}
	if strings.Join(reaped, ",") != "a1" {
		t.Fatalf("reaped=%q, want [a1]", reaped)
	}
	if state, _ := env.attemptField(t, "p1", "a1", "state"); state != "reconciling" {
		t.Fatalf("a1 state=%q, want reconciling", state)
	}
	if got := env.hashField(t, ctr, "inflight"); got != "0" {
		t.Fatalf("inflight=%q, want 0", got)
	}

	t.Run("unexpired member is re-checked and kept", func(t *testing.T) {
		now := env.clock.Now().UnixMilli()
		reply, err := env.store.pin.Run(ctx, ReapExpiredLeases, []string{ctr, leases, strings.TrimSuffix(ctr, ":ctr") + ":budget_actions"}, []any{now, 0, "late}"}, Pin{})
		if items, ok := reply.([]any); err != nil || !ok || len(items) != 0 {
			t.Fatalf("reply=%v err=%v, want none", reply, err)
		}
		env.fake.Mu.Lock()
		defer env.fake.Mu.Unlock()
		left := env.fake.ZSets[leases]
		if _, ok := left["late}"]; !ok || len(left) != 1 {
			t.Fatalf("lease zset=%v, want only the unexpired member", left)
		}
	})
}

func TestPoolScriptsRejectMismatchedShape(t *testing.T) {
	env := newEnv(t, nil)
	ctx := context.Background()
	env.seedSystem(t, "p1", "s1", "online")
	env.seedSystem(t, "p1", "s2", "online")
	env.seedAttempt(t, "p1", "a1", "offered", "cd")
	env.seedAttempt(t, "p1", "a2", "offered", "cd")
	ctr, sys, att, leases, err := poolKeys("p1", "s1", "a1")
	if err != nil {
		t.Fatal(err)
	}
	actions, err := PoolBudgetActionsKey("p1")
	if err != nil {
		t.Fatal(err)
	}
	offers, _ := PoolSystemOffersKey("p1", "s1")
	sysLeases, _ := PoolSystemLeasesKey("p1", "s1")
	now := env.clock.Now().UnixMilli()
	for _, tc := range []struct {
		name   string
		script *Script
		keys   []string
		args   []any
	}{
		{"claim aid", ClaimAttempt, []string{ctr, sys, att, leases, actions, offers, sysLeases}, []any{now, 1000, "s1", "a2"}},
		{"claim sys", ClaimAttempt, []string{ctr, sys, att, leases, actions, offers, sysLeases}, []any{now, 1000, "s2", "a1"}},
		{"claim leases key", ClaimAttempt, []string{ctr, sys, att, ctr, actions, offers, sysLeases}, []any{now, 1000, "s1", "a1"}},
		{"claim offers key", ClaimAttempt, []string{ctr, sys, att, leases, actions, ctr, sysLeases}, []any{now, 1000, "s1", "a1"}},
		{"claim sys leases key", ClaimAttempt, []string{ctr, sys, att, leases, actions, offers, ctr}, []any{now, 1000, "s1", "a1"}},
		{"renew aid", RenewLease, []string{sys, att, leases, actions, sysLeases}, []any{now, 1000, 1, "s1", "a2"}},
		{"renew sys", RenewLease, []string{sys, att, leases, actions, sysLeases}, []any{now, 1000, 1, "s2", "a1"}},
		{"claim actions key", ClaimAttempt, []string{ctr, sys, att, leases, ctr, offers, sysLeases}, []any{now, 1000, "s1", "a1"}},
		{"renew actions key", RenewLease, []string{sys, att, leases, ctr, sysLeases}, []any{now, 1000, 1, "s1", "a1"}},
		{"lifecycle ack aid", ackLifecycleAction, []string{actions, att}, []any{"a2", "claimed"}},
		{"lifecycle ack state", ackLifecycleAction, []string{actions, att}, []any{"a1", "succeeded"}},
		{"lifecycle ack attempt key", ackLifecycleAction, []string{actions, actions}, []any{"a1", "claimed"}},
		{"complete aid", CompleteAttempt, []string{ctr, att, leases, sys, actions, sysLeases}, []any{now, 1, "s1", "a2", "succeeded", "", 1, "passed", "", "", "", ""}},
		{"complete sys", CompleteAttempt, []string{ctr, att, leases, sys, actions, sysLeases}, []any{now, 1, "s2", "a1", "succeeded", "", 1, "passed", "", "", "", ""}},
		{"reap aid", ReapExpiredLeases, []string{ctr, leases, actions, att}, []any{now, 1, "a2"}},
		{"reap arity", ReapExpiredLeases, []string{ctr, leases, actions, att}, []any{now}},
		{"reap ctr key", ReapExpiredLeases, []string{leases, leases, actions, att}, []any{now, 1, "a1"}},
		{"reap stray valid member", ReapExpiredLeases, []string{ctr, leases, actions, att}, []any{now, 1, "a1", "a2"}},
		{"reap undeclared valid member", ReapExpiredLeases, []string{ctr, leases, actions}, []any{now, 0, "a1"}},
		{"reap braced aid", ReapExpiredLeases, []string{ctr, leases, actions, "{pool:p1}:att:a{1}"}, []any{now, 1, "a{1}"}},
		{"reap empty aid", ReapExpiredLeases, []string{ctr, leases, actions, "{pool:p1}:att:"}, []any{now, 1, ""}},
	} {
		if _, err := env.store.pin.Run(ctx, tc.script, tc.keys, tc.args, Pin{}); !errors.Is(err, ErrBadInput) {
			t.Errorf("%s: err=%v, want ErrBadInput", tc.name, err)
		}
	}
	for _, id := range []string{"a1", "a2"} {
		if state, _ := env.attemptField(t, "p1", id, "state"); state != "offered" {
			t.Fatalf("%s state=%q after rejected calls", id, state)
		}
	}
}

func TestBudgetReserveReleaseSettle(t *testing.T) {
	env := newEnv(t, nil)
	ctx := context.Background()
	env.seedBudget(t, "b1", 100)

	reserved, remaining, err := env.reserveWithTTL(ctx, "b1", "r1", 30, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if reserved != 30 || remaining != 70 {
		t.Fatalf("reserved=%d remaining=%d, want 30/70", reserved, remaining)
	}

	t.Run("dup reservation", func(t *testing.T) {
		_, _, err := env.reserveWithTTL(ctx, "b1", "r1", 10, time.Minute)
		if !errors.Is(err, ErrDupReservation) {
			t.Fatalf("err=%v, want ErrDupReservation", err)
		}
	})

	t.Run("exceeded", func(t *testing.T) {
		_, _, err := env.reserveWithTTL(ctx, "b1", "r2", 80, time.Minute)
		if !errors.Is(err, ErrBudgetExceeded) {
			t.Fatalf("err=%v, want ErrBudgetExceeded", err)
		}
	})

	t.Run("bad est", func(t *testing.T) {
		for _, est := range []int64{0, -5} {
			_, _, err := env.reserveWithTTL(ctx, "b1", "rx", est, time.Minute)
			if !errors.Is(err, ErrBadEstimate) {
				t.Fatalf("est=%d err=%v, want ErrBadEstimate", est, err)
			}
		}
	})

	t.Run("settle reconciles delta", func(t *testing.T) {
		applied, spent, err := env.entities.SettleBudget(ctx, "b1", "r1", 25)
		if err != nil {
			t.Fatal(err)
		}
		if !applied || spent != 25 {
			t.Fatalf("applied=%v spent=%d, want true/25", applied, spent)
		}
		bud, _ := BudgetKey("b1")
		if got := env.hashField(t, bud, "reserved"); got != "0" {
			t.Fatalf("reserved=%q, want 0", got)
		}
	})

	t.Run("settle idempotent", func(t *testing.T) {
		applied, spent, err := env.entities.SettleBudget(ctx, "b1", "r1", 25)
		if err != nil {
			t.Fatal(err)
		}
		if applied || spent != 25 {
			t.Fatalf("applied=%v spent=%d, want false/25", applied, spent)
		}
	})

	t.Run("settle no reservation", func(t *testing.T) {
		_, _, err := env.entities.SettleBudget(ctx, "b1", "ghost", 10)
		if !errors.Is(err, ErrNoReservation) {
			t.Fatalf("err=%v, want ErrNoReservation", err)
		}
	})

	t.Run("release idempotent", func(t *testing.T) {
		if _, _, err := env.reserveWithTTL(ctx, "b1", "r3", 40, time.Minute); err != nil {
			t.Fatal(err)
		}
		released, err := env.store.BudgetRelease(ctx, "b1", "r3", Pin{})
		if err != nil || !released {
			t.Fatalf("released=%v err=%v", released, err)
		}
		bud, _ := BudgetKey("b1")
		if got := env.hashField(t, bud, "reserved"); got != "0" {
			t.Fatalf("reserved=%q, want 0", got)
		}
		released, err = env.store.BudgetRelease(ctx, "b1", "r3", Pin{})
		if err != nil || released {
			t.Fatalf("second release=%v err=%v, want false", released, err)
		}
	})

	t.Run("settle after release is no reservation", func(t *testing.T) {
		_, _, err := env.entities.SettleBudget(ctx, "b1", "r3", 10)
		if !errors.Is(err, ErrNoReservation) {
			t.Fatalf("err=%v, want ErrNoReservation", err)
		}
	})

	t.Run("bad actual", func(t *testing.T) {
		if _, _, err := env.reserveWithTTL(ctx, "b1", "r4", 10, time.Minute); err != nil {
			t.Fatal(err)
		}
		_, _, err := env.entities.SettleBudget(ctx, "b1", "r4", -1)
		if !errors.Is(err, ErrBadActual) {
			t.Fatalf("err=%v, want ErrBadActual", err)
		}
	})
}

func TestReapExpiredReservations(t *testing.T) {
	env := newEnv(t, nil)
	ctx := context.Background()
	env.seedBudget(t, "b1", 100)

	if _, _, err := env.reserveWithTTL(ctx, "b1", "r1", 30, 10*time.Second); err != nil {
		t.Fatal(err)
	}
	if _, _, err := env.reserveWithTTL(ctx, "b1", "r2", 40, time.Hour); err != nil {
		t.Fatal(err)
	}
	env.clock.Advance(11 * time.Second)

	n, err := env.store.ReapExpiredReservations(ctx, "b1", 1, Pin{})
	if err != nil {
		t.Fatal(err)
	}
	if n != 1 {
		t.Fatalf("reaped=%d, want 1", n)
	}
	bud, _ := BudgetKey("b1")
	if got := env.hashField(t, bud, "reserved"); got != "40" {
		t.Fatalf("reserved=%q, want 40", got)
	}
	n, err = env.store.ReapExpiredReservations(ctx, "b1", 1, Pin{})
	if err != nil || n != 0 {
		t.Fatalf("second reap=%d err=%v, want 0", n, err)
	}
	_, _, err = env.entities.SettleBudget(ctx, "b1", "r1", 10)
	if !errors.Is(err, ErrNoReservation) {
		t.Fatalf("settle reaped err=%v, want ErrNoReservation", err)
	}
}

func itoa(n int64) string {
	return strconv.FormatInt(n, 10)
}

func TestStoreInputContracts(t *testing.T) {
	env := newEnv(t, nil)
	ctx := t.Context()
	s := env.store
	_, leaseTTL := s.LeaseExpiryMs(time.Microsecond)
	_, _, claim := s.ClaimAttemptWithRecoveryAt(ctx, "p", "s", "a", 0, "", Pin{})
	_, renew := s.RenewLeaseAt(ctx, "p", "s", "a", 1, 0, Pin{})
	_, leases := s.ReapExpiredLeases(ctx, "p", 0, Pin{})
	_, reservations := s.ReapExpiredReservations(ctx, "b", 0, Pin{})
	_, _, reserve := env.entities.ReserveBudget(ctx, "b", "", 1, env.clock.Now().Add(time.Second).UnixMilli())
	_, _, reserveExpired := env.entities.ReserveBudget(ctx, "b", "r", 1, env.clock.Now().UnixMilli())
	_, release := s.BudgetRelease(ctx, "b", "", Pin{})
	_, _, settle := env.entities.SettleBudget(ctx, "b", "", 0)
	for _, err := range []error{leaseTTL, claim, renew, leases, reservations, reserve, reserveExpired, release, settle} {
		if !errors.Is(err, ErrBadInput) {
			t.Fatalf("want ErrBadInput, got %v", err)
		}
	}
	for _, pin := range []Pin{{Local: 1, Timeout: time.Microsecond}, {Local: 2, Timeout: time.Second}} {
		if err := pin.Validate(); !errors.Is(err, ErrPinConfig) {
			t.Fatalf("pin: %v", err)
		}
	}
}

func TestLeaseBatchAndExpiryBoundary(t *testing.T) {
	env := newEnv(t, nil)
	ctx := t.Context()
	env.seedSystem(t, "p", "s", "online")
	var fence int64
	for _, id := range []string{"a", "b"} {
		env.seedAttempt(t, "p", id, "offered", "cd")
		f, _, err := env.claimWithTTL(ctx, "p", "s", id, time.Second, "", Pin{})
		if err != nil {
			t.Fatal(err)
		}
		if id == "a" {
			fence = f
		}
	}
	env.clock.Advance(time.Second)
	if _, err := env.renewWithTTL(ctx, "p", "s", "a", fence, time.Second, Pin{}); !errors.Is(err, ErrNoLease) {
		t.Fatalf("renew at expiry: %v", err)
	}
	for _, id := range []string{"a", "b"} {
		reaped, err := env.store.ReapExpiredLeases(ctx, "p", 1, Pin{})
		if err != nil || len(reaped) != 1 || reaped[0] != id {
			t.Fatalf("reaped %v: %v", reaped, err)
		}
	}
}

func TestClaimAttemptWithRecoveryAndLegacyCompletionWrappers(t *testing.T) {
	env := newEnv(t, nil)
	ctx := context.Background()
	env.seedSystem(t, "p1", "s1", "online")
	env.seedAttempt(t, "p1", "a_recovery", "offered", "jit_ephemeral")
	fence, leaseExpiresAt, err := env.claimWithTTL(ctx, "p1", "s1", "a_recovery", time.Second, "request-a-recovery", Pin{})
	if err != nil {
		t.Fatal(err)
	}
	if fence < 1 || leaseExpiresAt <= env.clock.Now().UnixMilli() {
		t.Fatalf("recovery claim fence=%d lease_exp=%d", fence, leaseExpiresAt)
	}
	if err := env.store.CompleteAttemptWithLegacyBudgetEvidence(ctx, "p1", "s1", "a_recovery", fence, OutcomeSucceeded, domain.OutcomeClassPassed, "0", "", 1, nil, nil, "", Pin{}); err != nil {
		t.Fatal(err)
	}
	if state, _ := env.attemptField(t, "p1", "a_recovery", "state"); state != "succeeded" {
		t.Fatalf("legacy completion wrapper state=%q, want succeeded", state)
	}
}

func TestCompleteAttemptMeasuredDurationIsAtomicAndImmutable(t *testing.T) {
	env := newEnv(t, nil)
	ctx := context.Background()
	env.seedSystem(t, "p1", "s1", "online")
	env.seedAttempt(t, "p1", "a_duration", "offered", "jit_ephemeral")
	fence, _, err := env.claimWithTTL(ctx, "p1", "s1", "a_duration", time.Second, "", Pin{})
	if err != nil {
		t.Fatal(err)
	}
	duration := int64(1234)
	budget := ""
	if err := env.store.CompleteAttemptWithLegacyBudgetEvidence(ctx, "p1", "s1", "a_duration", fence, OutcomeSucceeded, domain.OutcomeClassPassed, "0", "", 2, &duration, nil, budget, Pin{}); err != nil {
		t.Fatal(err)
	}
	if got, _ := env.attemptField(t, "p1", "a_duration", "measured_duration_ms"); got != "1234" {
		t.Fatalf("measured_duration_ms=%q, want 1234", got)
	}
	if err := env.store.CompleteAttemptWithLegacyBudgetEvidence(ctx, "p1", "s1", "a_duration", fence, OutcomeSucceeded, domain.OutcomeClassPassed, "0", "", 2, &duration, nil, budget, Pin{}); err != nil {
		t.Fatalf("exact measured-duration replay must converge: %v", err)
	}
	conflicting := int64(1235)
	if err := env.store.CompleteAttemptWithLegacyBudgetEvidence(ctx, "p1", "s1", "a_duration", fence, OutcomeSucceeded, domain.OutcomeClassPassed, "0", "", 2, &conflicting, nil, budget, Pin{}); !errors.Is(err, ErrAttemptState) {
		t.Fatalf("conflicting measured-duration replay err=%v, want ErrAttemptState", err)
	}
	if err := env.store.CompleteAttemptWithLegacyBudgetEvidence(ctx, "p1", "s1", "a_duration", fence, OutcomeSucceeded, domain.OutcomeClassPassed, "0", "", 2, nil, nil, "", Pin{}); !errors.Is(err, ErrAttemptState) {
		t.Fatalf("duration-removing legacy replay err=%v, want ErrAttemptState", err)
	}
}

func TestCompleteAttemptLogCompletenessIsAtomicAndImmutable(t *testing.T) {
	env := newEnv(t, nil)
	ctx := context.Background()
	budget := ""
	for _, tc := range []struct {
		name string
		want bool
	}{
		{name: "complete", want: true},
		{name: "incomplete", want: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			attemptID := "a_log_" + tc.name
			env.seedSystem(t, "p1", "s1", "online")
			env.seedAttempt(t, "p1", attemptID, "offered", "jit_ephemeral")
			fence, _, err := env.claimWithTTL(ctx, "p1", "s1", attemptID, time.Second, "", Pin{})
			if err != nil {
				t.Fatal(err)
			}
			duration := int64(1234)
			logComplete := tc.want
			if err := env.store.CompleteAttemptWithLegacyBudgetEvidence(ctx, "p1", "s1", attemptID, fence, OutcomeSucceeded, domain.OutcomeClassPassed, "0", "", 2, &duration, &logComplete, budget, Pin{}); err != nil {
				t.Fatal(err)
			}
			if got, _ := env.attemptField(t, "p1", attemptID, "log_complete"); got != strconv.FormatBool(tc.want) {
				t.Fatalf("log_complete=%q, want %v", got, tc.want)
			}
			if err := env.store.CompleteAttemptWithLegacyBudgetEvidence(ctx, "p1", "s1", attemptID, fence, OutcomeSucceeded, domain.OutcomeClassPassed, "0", "", 2, &duration, &logComplete, budget, Pin{}); err != nil {
				t.Fatalf("exact log-complete replay must converge: %v", err)
			}
			conflicting := !tc.want
			if err := env.store.CompleteAttemptWithLegacyBudgetEvidence(ctx, "p1", "s1", attemptID, fence, OutcomeSucceeded, domain.OutcomeClassPassed, "0", "", 2, &duration, &conflicting, budget, Pin{}); !errors.Is(err, ErrAttemptState) {
				t.Fatalf("conflicting log-complete replay err=%v, want ErrAttemptState", err)
			}
			if err := env.store.CompleteAttemptWithLegacyBudgetEvidence(ctx, "p1", "s1", attemptID, fence, OutcomeSucceeded, domain.OutcomeClassPassed, "0", "", 2, &duration, nil, budget, Pin{}); err != nil {
				t.Fatalf("legacy replay without log evidence must converge without deleting it: %v", err)
			}
			if got, _ := env.attemptField(t, "p1", attemptID, "log_complete"); got != strconv.FormatBool(tc.want) {
				t.Fatalf("legacy replay changed log_complete=%q, want preserved %v", got, tc.want)
			}
		})
	}
}

func TestCompleteAttemptRejectsPostTerminalLogEvidenceUpgrade(t *testing.T) {
	env := newEnv(t, nil)
	ctx := context.Background()
	env.seedSystem(t, "p1", "s1", "online")
	env.seedAttempt(t, "p1", "a_log_upgrade", "offered", "jit_ephemeral")
	fence, _, err := env.claimWithTTL(ctx, "p1", "s1", "a_log_upgrade", time.Second, "", Pin{})
	if err != nil {
		t.Fatal(err)
	}
	duration := int64(1234)
	budget := ""
	if err := env.store.CompleteAttemptWithLegacyBudgetEvidence(ctx, "p1", "s1", "a_log_upgrade", fence, OutcomeSucceeded, domain.OutcomeClassPassed, "0", "", 2, &duration, nil, budget, Pin{}); err != nil {
		t.Fatal(err)
	}
	logComplete := true
	if err := env.store.CompleteAttemptWithLegacyBudgetEvidence(ctx, "p1", "s1", "a_log_upgrade", fence, OutcomeSucceeded, domain.OutcomeClassPassed, "0", "", 2, &duration, &logComplete, budget, Pin{}); !errors.Is(err, ErrAttemptState) {
		t.Fatalf("post-terminal log evidence upgrade err=%v, want ErrAttemptState", err)
	}
	if got, _ := env.attemptField(t, "p1", "a_log_upgrade", "log_complete"); got != "" {
		t.Fatalf("post-terminal upgrade stored log_complete=%q, want absent", got)
	}
}

func TestCompleteAttemptRejectsInvalidMeasuredDurationBeforeLua(t *testing.T) {
	env := newEnv(t, nil)
	ctx := context.Background()
	env.seedSystem(t, "p1", "s1", "online")
	env.seedAttempt(t, "p1", "a_bad_duration", "offered", "jit_ephemeral")
	fence, _, err := env.claimWithTTL(ctx, "p1", "s1", "a_bad_duration", time.Second, "", Pin{})
	if err != nil {
		t.Fatal(err)
	}
	budget := ""
	for _, duration := range []int64{-1, 1 << 53} {
		if err := env.store.CompleteAttemptWithLegacyBudgetEvidence(ctx, "p1", "s1", "a_bad_duration", fence, OutcomeSucceeded, domain.OutcomeClassPassed, "0", "", 1, &duration, nil, budget, Pin{}); !errors.Is(err, ErrBadInput) {
			t.Fatalf("duration %d err=%v, want ErrBadInput", duration, err)
		}
	}
	if got, _ := env.attemptField(t, "p1", "a_bad_duration", "state"); got != "claimed" {
		t.Fatalf("invalid duration mutated attempt state to %q", got)
	}
}

func TestAppendAttemptLogsTracksMaxOffset(t *testing.T) {
	env := newEnv(t, nil)
	ctx := context.Background()
	env.seedSystem(t, "p1", "s1", "online")
	env.seedAttempt(t, "p1", "a_logs", "offered", "jit_ephemeral")
	fence, _, err := env.claimWithTTL(ctx, "p1", "s1", "a_logs", time.Second, "", Pin{})
	if err != nil {
		t.Fatal(err)
	}

	if err := env.store.AppendAttemptLogs(ctx, "p1", "s1", "a_logs", fence, 0, []string{"zero"}, 10, time.Minute, Pin{}); err != nil {
		t.Fatal(err)
	}
	if got, ok := env.attemptField(t, "p1", "a_logs", "log_max_offset"); !ok || got != "0" {
		t.Fatalf("after first append: log_max_offset=%q ok=%v, want \"0\"", got, ok)
	}

	if err := env.store.AppendAttemptLogs(ctx, "p1", "s1", "a_logs", fence, 1, []string{"one", "two"}, 10, time.Minute, Pin{}); err != nil {
		t.Fatal(err)
	}
	if got, ok := env.attemptField(t, "p1", "a_logs", "log_max_offset"); !ok || got != "2" {
		t.Fatalf("after second append: log_max_offset=%q ok=%v, want \"2\"", got, ok)
	}

	// Out-of-order / retry append with smaller offset must not regress log_max_offset.
	if err := env.store.AppendAttemptLogs(ctx, "p1", "s1", "a_logs", fence, 0, []string{"zero-retry"}, 10, time.Minute, Pin{}); err != nil {
		t.Fatal(err)
	}
	if got, ok := env.attemptField(t, "p1", "a_logs", "log_max_offset"); !ok || got != "2" {
		t.Fatalf("after retry append: log_max_offset=%q ok=%v, want \"2\"", got, ok)
	}
}
