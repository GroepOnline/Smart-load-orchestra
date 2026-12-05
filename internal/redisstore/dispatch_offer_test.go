package redisstore

import (
	"context"
	"errors"
	"strconv"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func seedDispatchAdmissionSystem(t *testing.T, e *env, poolID, sysID string, maxConcurrency int64) {
	t.Helper()
	key, err := PoolSystemKey(poolID, sysID)
	if err != nil {
		t.Fatal(err)
	}
	e.fake.mu.Lock()
	h := e.fake.hash(key)
	h["status"] = "online"
	h["max_concurrency"] = strconv.FormatInt(maxConcurrency, 10)
	h["capacity_cpu_millis"] = "1000"
	h["capacity_memory_bytes"] = "1024"
	h["capacity_disk_bytes"] = "128"
	h["hm:jit_ephemeral"] = "1"
	h["iso:moby-rootless"] = "1"
	h["cap:linux"] = "1"
	e.fake.mu.Unlock()
}

func dispatchOfferInput(poolID, sysID, attemptID, jobID string) OfferAttemptInput {
	return OfferAttemptInput{
		PoolID: poolID, SystemID: sysID, AttemptID: attemptID, JobID: jobID,
		HandoffMode: domain.HandoffJITEphemeral, Isolation: "moby-rootless", EstimatedUnits: 1,
		Resources: domain.Resources{CPUMillis: 100, MemoryBytes: 100}, RequiredCapabilities: []string{"linux"},
		AcceptTTL: 30 * time.Second,
	}
}

func TestOfferAttemptAtomicAdmissionCapacityAndReplay(t *testing.T) {
	env := newEnv(t, nil)
	ctx := context.Background()
	seedDispatchAdmissionSystem(t, env, "p1", "s1", 2)

	in := dispatchOfferInput("p1", "s1", "a1", "j1")
	offer, err := env.store.OfferAttempt(ctx, in, Pin{})
	if err != nil {
		t.Fatal(err)
	}
	if offer.SystemID != "s1" || offer.FenceToken != 1 || offer.LeaseExpiresAtMs != env.clock.Now().Add(30*time.Second).UnixMilli() {
		t.Fatalf("bad offer %#v", offer)
	}
	replay, err := env.store.OfferAttempt(ctx, in, Pin{})
	if err != nil {
		t.Fatal(err)
	}
	if replay != offer {
		t.Fatalf("replay=%#v want %#v", replay, offer)
	}

	seedDispatchAdmissionSystem(t, env, "p1", "s2", 2)
	missingCapability := dispatchOfferInput("p1", "s2", "a4", "j4")
	missingCapability.RequiredCapabilities = []string{"gpu"}
	if _, err := env.store.OfferAttempt(ctx, missingCapability, Pin{}); !errors.Is(err, ErrSystemNotEligible) {
		t.Fatalf("capability err=%v", err)
	}
	tooLarge := dispatchOfferInput("p1", "s2", "a5", "j5")
	tooLarge.Resources.CPUMillis = 2000
	if _, err := env.store.OfferAttempt(ctx, tooLarge, Pin{}); !errors.Is(err, ErrSystemNotEligible) {
		t.Fatalf("resource err=%v", err)
	}
	seedDispatchAdmissionSystem(t, env, "p1", "s3", 2)
	sys3Key, err := PoolSystemKey("p1", "s3")
	if err != nil {
		t.Fatal(err)
	}
	env.fake.mu.Lock()
	env.fake.hash(sys3Key)["cpu_millis"] = "50"
	env.fake.mu.Unlock()
	liveHot := dispatchOfferInput("p1", "s3", "a6", "j6")
	if _, err := env.store.OfferAttempt(ctx, liveHot, Pin{}); !errors.Is(err, ErrSystemAtCapacity) {
		t.Fatalf("live capacity err=%v", err)
	}

	in2 := dispatchOfferInput("p1", "s1", "a2", "j2")
	if _, err := env.store.OfferAttempt(ctx, in2, Pin{}); err != nil {
		t.Fatal(err)
	}
	in3 := dispatchOfferInput("p1", "s1", "a3", "j3")
	if _, err := env.store.OfferAttempt(ctx, in3, Pin{}); !errors.Is(err, ErrSystemAtCapacity) {
		t.Fatalf("capacity err=%v", err)
	}
	conflict := dispatchOfferInput("p1", "s1", "a1", "other-job")
	if _, err := env.store.OfferAttempt(ctx, conflict, Pin{}); !errors.Is(err, ErrAttemptConflict) {
		t.Fatalf("conflict err=%v", err)
	}
}

func TestOfferAttemptLeaseExpiryAndCompletionReleaseCapacity(t *testing.T) {
	env := newEnv(t, nil)
	ctx := context.Background()
	seedDispatchAdmissionSystem(t, env, "p1", "s1", 1)
	if _, err := env.store.OfferAttempt(ctx, dispatchOfferInput("p1", "s1", "a1", "j1"), Pin{}); err != nil {
		t.Fatal(err)
	}
	env.clock.Advance(31 * time.Second)
	reaped, err := env.store.ReapExpiredLeases(ctx, "p1", 10, Pin{})
	if err != nil {
		t.Fatal(err)
	}
	if len(reaped) != 1 || reaped[0] != "a1" {
		t.Fatalf("reaped=%v", reaped)
	}
	if _, err := env.store.OfferAttempt(ctx, dispatchOfferInput("p1", "s1", "a2", "j2"), Pin{}); err != nil {
		t.Fatalf("capacity was not released after accept-lease reap: %v", err)
	}

	claimFence, _, err := env.store.ClaimAttempt(ctx, "p1", "s1", "a2", time.Second, Pin{})
	if err != nil {
		t.Fatal(err)
	}
	if err := env.store.CompleteAttempt(ctx, "p1", "s1", "a2", claimFence, OutcomeSucceeded, "done", Pin{}); err != nil {
		t.Fatal(err)
	}
	if _, err := env.store.OfferAttempt(ctx, dispatchOfferInput("p1", "s1", "a3", "j3"), Pin{}); err != nil {
		t.Fatalf("capacity was not released after completion: %v", err)
	}
}
