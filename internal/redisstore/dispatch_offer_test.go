package redisstore_test

import (
	"context"
	"errors"
	"strconv"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"

	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore/redistest"
)

func seedDispatchAdmissionSystem(t *testing.T, e *env, poolID, sysID string, maxConcurrency int64) {
	t.Helper()
	key, err := redisstore.PoolSystemKey(poolID, sysID)
	if err != nil {
		t.Fatal(err)
	}
	e.fake.WithLock(func(st *redistest.State) {
		h := st.Hash(key)
		h["status"] = "online"
		h["max_concurrency"] = strconv.FormatInt(maxConcurrency, 10)
		h["capacity_cpu_millis"] = "1000"
		h["capacity_memory_bytes"] = "1024"
		h["capacity_disk_bytes"] = "128"
		h["hm:jit_ephemeral"] = "1"
		h["iso:moby-rootless"] = "1"
		h["cap:linux"] = "1"
	})
}

func dispatchOfferInput(poolID, sysID, attemptID, jobID string) redisstore.OfferAttemptInput {
	return redisstore.OfferAttemptInput{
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
	offer, err := env.store.OfferAttempt(ctx, in, redisstore.Pin{})
	if err != nil {
		t.Fatal(err)
	}
	if offer.SystemID != "s1" || offer.FenceToken != 1 || offer.LeaseExpiresAtMs != env.clock.Now().Add(30*time.Second).UnixMilli() {
		t.Fatalf("bad offer %#v", offer)
	}
	replay, err := env.store.OfferAttempt(ctx, in, redisstore.Pin{})
	if err != nil {
		t.Fatal(err)
	}
	if replay != offer {
		t.Fatalf("replay=%#v want %#v", replay, offer)
	}

	seedDispatchAdmissionSystem(t, env, "p1", "s2", 2)
	missingCapability := dispatchOfferInput("p1", "s2", "a4", "j4")
	missingCapability.RequiredCapabilities = []string{"gpu"}
	if _, err := env.store.OfferAttempt(ctx, missingCapability, redisstore.Pin{}); !errors.Is(err, redisstore.ErrSystemNotEligible) {
		t.Fatalf("capability err=%v", err)
	}
	tooLarge := dispatchOfferInput("p1", "s2", "a5", "j5")
	tooLarge.Resources.CPUMillis = 2000
	if _, err := env.store.OfferAttempt(ctx, tooLarge, redisstore.Pin{}); !errors.Is(err, redisstore.ErrSystemNotEligible) {
		t.Fatalf("resource err=%v", err)
	}
	seedDispatchAdmissionSystem(t, env, "p1", "s3", 2)
	sys3Key, err := redisstore.PoolSystemKey("p1", "s3")
	if err != nil {
		t.Fatal(err)
	}
	env.fake.HashSet(sys3Key, "cpu_millis", "50")
	liveHot := dispatchOfferInput("p1", "s3", "a6", "j6")
	if _, err := env.store.OfferAttempt(ctx, liveHot, redisstore.Pin{}); !errors.Is(err, redisstore.ErrSystemAtCapacity) {
		t.Fatalf("live capacity err=%v", err)
	}

	in2 := dispatchOfferInput("p1", "s1", "a2", "j2")
	if _, err := env.store.OfferAttempt(ctx, in2, redisstore.Pin{}); err != nil {
		t.Fatal(err)
	}
	in3 := dispatchOfferInput("p1", "s1", "a3", "j3")
	if _, err := env.store.OfferAttempt(ctx, in3, redisstore.Pin{}); !errors.Is(err, redisstore.ErrSystemAtCapacity) {
		t.Fatalf("capacity err=%v", err)
	}
	conflict := dispatchOfferInput("p1", "s1", "a1", "other-job")
	if _, err := env.store.OfferAttempt(ctx, conflict, redisstore.Pin{}); !errors.Is(err, redisstore.ErrAttemptConflict) {
		t.Fatalf("conflict err=%v", err)
	}
}

func TestOfferAttemptLeaseExpiryAndCompletionReleaseCapacity(t *testing.T) {
	env := newEnv(t, nil)
	ctx := context.Background()
	seedDispatchAdmissionSystem(t, env, "p1", "s1", 1)
	if _, err := env.store.OfferAttempt(ctx, dispatchOfferInput("p1", "s1", "a1", "j1"), redisstore.Pin{}); err != nil {
		t.Fatal(err)
	}
	env.clock.Advance(31 * time.Second)
	reaped, err := env.store.ReapExpiredLeases(ctx, "p1", 10, redisstore.Pin{})
	if err != nil {
		t.Fatal(err)
	}
	if len(reaped) != 1 || reaped[0] != "a1" {
		t.Fatalf("reaped=%v", reaped)
	}
	if state, _ := env.attemptField(t, "p1", "a1", "state"); state != "cancelled" {
		t.Fatalf("expired offered state=%q, want cancelled", state)
	}
	if class, _ := env.attemptField(t, "p1", "a1", "outcome_class"); class != "cancelled" {
		t.Fatalf("expired offered outcome_class=%q, want cancelled", class)
	}
	if usage, _ := env.attemptField(t, "p1", "a1", "measured_usage"); usage != "0" {
		t.Fatalf("expired offered measured_usage=%q, want 0", usage)
	}
	if _, err := env.store.OfferAttempt(ctx, dispatchOfferInput("p1", "s1", "a2", "j2"), redisstore.Pin{}); err != nil {
		t.Fatalf("capacity was not released after accept-lease reap: %v", err)
	}

	claimFence, _, err := env.store.ClaimAttempt(ctx, "p1", "s1", "a2", time.Second, redisstore.Pin{})
	if err != nil {
		t.Fatal(err)
	}
	if err := env.store.CompleteAttempt(ctx, "p1", "s1", "a2", claimFence, redisstore.OutcomeSucceeded, domain.OutcomeClassPassed, "done", "", 1, redisstore.Pin{}); err != nil {
		t.Fatal(err)
	}
	if _, err := env.store.OfferAttempt(ctx, dispatchOfferInput("p1", "s1", "a3", "j3"), redisstore.Pin{}); err != nil {
		t.Fatalf("capacity was not released after completion: %v", err)
	}
}

func TestOfferAttemptInputValidationAndReplyParsing(t *testing.T) {
	valid := dispatchOfferInput("p1", "s1", "a1", "j1")
	negativeDisk := int64(-1)
	valid.Resources.DiskBytes = &negativeDisk
	if _, err := redisstore.ValidateOfferAttemptInputForTest(valid); !errors.Is(err, redisstore.ErrBadInput) {
		t.Fatalf("negative disk err=%v", err)
	}
	valid = dispatchOfferInput("p1", "s1", "a1", "j1")
	valid.RequiredCapabilities = []string{""}
	if _, err := redisstore.ValidateOfferAttemptInputForTest(valid); !errors.Is(err, redisstore.ErrBadInput) {
		t.Fatalf("empty capability err=%v", err)
	}
	valid = dispatchOfferInput("p1", "s1", "a1", "j1")
	positiveDisk := int64(128)
	valid.Resources.DiskBytes = &positiveDisk
	disk, err := redisstore.ValidateOfferAttemptInputForTest(valid)
	if err != nil || disk != positiveDisk {
		t.Fatalf("positive disk=%d err=%v", disk, err)
	}
	if _, err := redisstore.ParseOfferedAttemptForTest(nil); err == nil {
		t.Fatal("malformed offer reply unexpectedly parsed")
	}
	if _, err := redisstore.ParseOfferedAttemptForTest([]interface{}{"", "1", "2"}); err == nil {
		t.Fatal("empty system reply unexpectedly parsed")
	}
	if _, err := redisstore.ParseOfferedAttemptForTest([]interface{}{"s1", "bad", "2"}); err == nil {
		t.Fatal("non-numeric fence unexpectedly parsed")
	}
	offer, err := redisstore.ParseOfferedAttemptForTest([]interface{}{"s1", "2", "3"})
	if err != nil || offer != (redisstore.OfferedAttempt{SystemID: "s1", FenceToken: 2, LeaseExpiresAtMs: 3}) {
		t.Fatalf("offer=%#v err=%v", offer, err)
	}
}

func TestOfferAttemptRejectsMalformedKeyIDs(t *testing.T) {
	env := newEnv(t, nil)
	in := dispatchOfferInput("bad{pool", "s1", "a1", "j1")
	if _, err := env.store.OfferAttempt(context.Background(), in, redisstore.Pin{}); !errors.Is(err, redisstore.ErrKey) {
		t.Fatalf("bad pool err=%v", err)
	}
	in = dispatchOfferInput("p1", "bad{sys", "a1", "j1")
	if _, err := env.store.OfferAttempt(context.Background(), in, redisstore.Pin{}); !errors.Is(err, redisstore.ErrKey) {
		t.Fatalf("bad system err=%v", err)
	}
	in = dispatchOfferInput("p1", "s1", "bad{attempt", "j1")
	if _, err := env.store.OfferAttempt(context.Background(), in, redisstore.Pin{}); !errors.Is(err, redisstore.ErrKey) {
		t.Fatalf("bad attempt err=%v", err)
	}
}

func TestOfferAttemptUsesCallerOwnedAcceptDeadline(t *testing.T) {
	env := newEnv(t, nil)
	ctx := context.Background()
	seedDispatchAdmissionSystem(t, env, "p1", "s1", 2)
	in := dispatchOfferInput("p1", "s1", "a1", "j1")
	in.AcceptDeadlineMs = env.clock.Now().Add(7 * time.Second).UnixMilli()
	offer, err := env.store.OfferAttempt(ctx, in, redisstore.Pin{})
	if err != nil {
		t.Fatal(err)
	}
	if offer.LeaseExpiresAtMs != in.AcceptDeadlineMs {
		t.Fatalf("lease expiry=%d, want caller deadline %d", offer.LeaseExpiresAtMs, in.AcceptDeadlineMs)
	}
	env.clock.Advance(8 * time.Second)
	expired := dispatchOfferInput("p1", "s1", "a2", "j2")
	expired.AcceptDeadlineMs = in.AcceptDeadlineMs
	if _, err := env.store.OfferAttempt(ctx, expired, redisstore.Pin{}); !errors.Is(err, redisstore.ErrBadInput) {
		t.Fatalf("expired caller deadline err=%v", err)
	}
}

func TestOfferAttemptExactReplayAfterAcceptExpiryForRecovery(t *testing.T) {
	env := newEnv(t, nil)
	ctx := context.Background()
	seedDispatchAdmissionSystem(t, env, "p1", "s1", 1)
	in := dispatchOfferInput("p1", "s1", "a-crash-before-entity", "j1")
	in.AcceptDeadlineMs = env.clock.Now().Add(time.Second).UnixMilli()
	offer, err := env.store.OfferAttempt(ctx, in, redisstore.Pin{})
	if err != nil {
		t.Fatal(err)
	}
	env.clock.Advance(2 * time.Second)
	replay, err := env.store.OfferAttempt(ctx, in, redisstore.Pin{})
	if err != nil {
		t.Fatalf("exact recovery replay after accept expiry: %v", err)
	}
	if replay != offer {
		t.Fatalf("replay=%#v want %#v", replay, offer)
	}
}

func TestReapedExpiredOfferReplayReturnsOriginalPlacement(t *testing.T) {
	env := newEnv(t, nil)
	ctx := context.Background()
	seedDispatchAdmissionSystem(t, env, "p1", "s1", 1)
	in := dispatchOfferInput("p1", "s1", "a-reaped-recovery", "j1")
	in.AcceptDeadlineMs = env.clock.Now().Add(time.Second).UnixMilli()
	offer, err := env.store.OfferAttempt(ctx, in, redisstore.Pin{})
	if err != nil {
		t.Fatal(err)
	}
	env.clock.Advance(2 * time.Second)
	reaped, err := env.store.ReapExpiredLeases(ctx, "p1", 10, redisstore.Pin{})
	if err != nil {
		t.Fatal(err)
	}
	if len(reaped) != 1 || reaped[0] != in.AttemptID {
		t.Fatalf("reaped=%v, want %s", reaped, in.AttemptID)
	}
	replay, err := env.store.OfferAttempt(ctx, in, redisstore.Pin{})
	if err != nil {
		t.Fatalf("exact replay after expiry and reaper: %v", err)
	}
	if replay != offer {
		t.Fatalf("replay=%#v want original %#v", replay, offer)
	}
}

func TestCancelOfferedAttemptAtomicCapacityAndEvidence(t *testing.T) {
	env := newEnv(t, nil)
	ctx := context.Background()
	seedDispatchAdmissionSystem(t, env, "p1", "s1", 1)
	in := dispatchOfferInput("p1", "s1", "a-cancel", "j-cancel")
	if _, err := env.store.OfferAttempt(ctx, in, redisstore.Pin{}); err != nil {
		t.Fatal(err)
	}
	if _, err := env.store.CancelOfferedAttempt(ctx, "p1", in.AttemptID, "other-job", redisstore.Pin{}); !errors.Is(err, redisstore.ErrAttemptConflict) {
		t.Fatalf("wrong job cancellation err=%v, want ErrAttemptConflict", err)
	}
	state, err := env.store.CancelOfferedAttempt(ctx, "p1", in.AttemptID, in.JobID, redisstore.Pin{})
	if err != nil || state != "cancelled" {
		t.Fatalf("cancel state=%q err=%v, want cancelled", state, err)
	}
	for field, want := range map[string]string{
		"state":          "cancelled",
		"outcome_reason": "canonical_job_cancelled",
		"outcome_class":  "cancelled",
		"measured_usage": "0",
		"budget_action":  "release",
		"revision":       "1",
	} {
		if got, _ := env.attemptField(t, "p1", in.AttemptID, field); got != want {
			t.Fatalf("%s=%q, want %q", field, got, want)
		}
	}
	if _, ok := env.attemptField(t, "p1", in.AttemptID, "lease_exp"); ok {
		t.Fatal("cancelled offer kept an active lease deadline")
	}
	leases, err := redisstore.PoolLeasesKey("p1")
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := env.fake.ZSetScore(leases, in.AttemptID); ok {
		t.Fatal("cancelled offer kept its lease zset member")
	}
	actions, err := redisstore.PoolBudgetActionsKey("p1")
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := env.fake.ZSetScore(actions, in.AttemptID); !ok {
		t.Fatal("cancelled offer did not queue terminal budget reconciliation")
	}
	replayed, err := env.store.CancelOfferedAttempt(ctx, "p1", in.AttemptID, in.JobID, redisstore.Pin{})
	if err != nil || replayed != "cancelled" {
		t.Fatalf("terminal cancellation replay state=%q err=%v", replayed, err)
	}
	if revision, _ := env.attemptField(t, "p1", in.AttemptID, "revision"); revision != "1" {
		t.Fatalf("terminal replay mutated revision to %q", revision)
	}
	if _, err := env.store.OfferAttempt(ctx, dispatchOfferInput("p1", "s1", "a-after-cancel", "j-after-cancel"), redisstore.Pin{}); err != nil {
		t.Fatalf("cancelled offer did not release reserved capacity: %v", err)
	}
}

func TestCancelOfferedAttemptActiveAndTerminalStatesDoNotFabricate(t *testing.T) {
	env := newEnv(t, nil)
	ctx := context.Background()
	seedDispatchAdmissionSystem(t, env, "p1", "s1", 1)
	in := dispatchOfferInput("p1", "s1", "a-active", "j-active")
	if _, err := env.store.OfferAttempt(ctx, in, redisstore.Pin{}); err != nil {
		t.Fatal(err)
	}
	fence, _, err := env.store.ClaimAttempt(ctx, "p1", "s1", in.AttemptID, time.Minute, redisstore.Pin{})
	if err != nil {
		t.Fatal(err)
	}
	state, err := env.store.CancelOfferedAttempt(ctx, "p1", in.AttemptID, in.JobID, redisstore.Pin{})
	if err != nil || state != "claimed" {
		t.Fatalf("claimed cancellation state=%q err=%v, want claimed nil", state, err)
	}
	if got, _ := env.attemptField(t, "p1", in.AttemptID, "state"); got != "claimed" {
		t.Fatalf("claimed attempt state=%q after cancellation probe", got)
	}
	if _, ok := env.attemptField(t, "p1", in.AttemptID, "measured_usage"); ok {
		t.Fatal("claimed cancellation probe fabricated measured usage")
	}
	if err := env.store.CompleteAttempt(ctx, "p1", "s1", in.AttemptID, fence, redisstore.OutcomeSucceeded, domain.OutcomeClassPassed, "done", "", 1, redisstore.Pin{}); err != nil {
		t.Fatal(err)
	}
	state, err = env.store.CancelOfferedAttempt(ctx, "p1", in.AttemptID, in.JobID, redisstore.Pin{})
	if err != nil || state != "succeeded" {
		t.Fatalf("terminal cancellation state=%q err=%v, want succeeded nil", state, err)
	}
	if got, _ := env.attemptField(t, "p1", in.AttemptID, "outcome_class"); got != "passed" {
		t.Fatalf("terminal outcome class=%q after cancellation probe", got)
	}
}

func TestCancelOfferedAttemptMissingAndMalformedInput(t *testing.T) {
	env := newEnv(t, nil)
	if _, err := env.store.CancelOfferedAttempt(context.Background(), "p1", "missing", "j1", redisstore.Pin{}); !errors.Is(err, redisstore.ErrNoAttempt) {
		t.Fatalf("missing cancellation err=%v, want ErrNoAttempt", err)
	}
	if _, err := env.store.CancelOfferedAttempt(context.Background(), "bad{pool", "a1", "j1", redisstore.Pin{}); !errors.Is(err, redisstore.ErrKey) {
		t.Fatalf("bad pool err=%v, want ErrKey", err)
	}
	if _, err := env.store.CancelOfferedAttempt(context.Background(), "p1", "a1", "bad{job", redisstore.Pin{}); !errors.Is(err, redisstore.ErrKey) {
		t.Fatalf("bad job err=%v, want ErrKey", err)
	}
}
