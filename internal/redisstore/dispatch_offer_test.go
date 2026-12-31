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
	e.fake.Mu.Lock()
	h := e.fake.Hash(key)
	h["status"] = "online"
	h["max_concurrency"] = strconv.FormatInt(maxConcurrency, 10)
	h["capacity_cpu_millis"] = "1000"
	h["capacity_memory_bytes"] = "1024"
	h["capacity_disk_bytes"] = "128"
	h["hm:jit_ephemeral"] = "1"
	h["iso:moby-rootless"] = "1"
	h["cap:linux"] = "1"
	e.fake.Mu.Unlock()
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
	env.fake.Mu.Lock()
	env.fake.Hash(sys3Key)["cpu_millis"] = "50"
	env.fake.Mu.Unlock()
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
	if state, _ := env.attemptField(t, "p1", "a1", "state"); state != "cancelled" {
		t.Fatalf("expired offered state=%q, want cancelled", state)
	}
	if class, _ := env.attemptField(t, "p1", "a1", "outcome_class"); class != "cancelled" {
		t.Fatalf("expired offered outcome_class=%q, want cancelled", class)
	}
	if usage, _ := env.attemptField(t, "p1", "a1", "measured_usage"); usage != "0" {
		t.Fatalf("expired offered measured_usage=%q, want 0", usage)
	}
	if _, err := env.store.OfferAttempt(ctx, dispatchOfferInput("p1", "s1", "a2", "j2"), Pin{}); err != nil {
		t.Fatalf("capacity was not released after accept-lease reap: %v", err)
	}

	claimFence, _, err := env.claimWithTTL(ctx, "p1", "s1", "a2", time.Second, "", Pin{})
	if err != nil {
		t.Fatal(err)
	}
	if err := env.store.CompleteAttemptWithLegacyBudgetEvidence(ctx, "p1", "s1", "a2", claimFence, OutcomeSucceeded, domain.OutcomeClassPassed, "done", "", 1, nil, nil, "", Pin{}); err != nil {
		t.Fatal(err)
	}
	if _, err := env.store.OfferAttempt(ctx, dispatchOfferInput("p1", "s1", "a3", "j3"), Pin{}); err != nil {
		t.Fatalf("capacity was not released after completion: %v", err)
	}
}

func TestOfferAttemptInputValidationAndReplyParsing(t *testing.T) {
	valid := dispatchOfferInput("p1", "s1", "a1", "j1")
	negativeDisk := int64(-1)
	valid.Resources.DiskBytes = &negativeDisk
	if _, err := validateOfferAttemptInput(valid); !errors.Is(err, ErrBadInput) {
		t.Fatalf("negative disk err=%v", err)
	}
	valid = dispatchOfferInput("p1", "s1", "a1", "j1")
	valid.RequiredCapabilities = []string{""}
	if _, err := validateOfferAttemptInput(valid); !errors.Is(err, ErrBadInput) {
		t.Fatalf("empty capability err=%v", err)
	}
	valid = dispatchOfferInput("p1", "s1", "a1", "j1")
	positiveDisk := int64(128)
	valid.Resources.DiskBytes = &positiveDisk
	disk, err := validateOfferAttemptInput(valid)
	if err != nil || disk != positiveDisk {
		t.Fatalf("positive disk=%d err=%v", disk, err)
	}
	if _, err := parseOfferedAttempt(nil); err == nil {
		t.Fatal("malformed offer reply unexpectedly parsed")
	}
	if _, err := parseOfferedAttempt([]any{"", "1", "2"}); err == nil {
		t.Fatal("empty system reply unexpectedly parsed")
	}
	if _, err := parseOfferedAttempt([]any{"s1", "bad", "2"}); err == nil {
		t.Fatal("non-numeric fence unexpectedly parsed")
	}
	offer, err := parseOfferedAttempt([]any{"s1", "2", "3"})
	if err != nil || offer != (OfferedAttempt{SystemID: "s1", FenceToken: 2, LeaseExpiresAtMs: 3}) {
		t.Fatalf("offer=%#v err=%v", offer, err)
	}
}

func TestOfferAttemptRejectsMalformedKeyIDs(t *testing.T) {
	env := newEnv(t, nil)
	in := dispatchOfferInput("bad{pool", "s1", "a1", "j1")
	if _, err := env.store.OfferAttempt(context.Background(), in, Pin{}); !errors.Is(err, ErrKey) {
		t.Fatalf("bad pool err=%v", err)
	}
	in = dispatchOfferInput("p1", "bad{sys", "a1", "j1")
	if _, err := env.store.OfferAttempt(context.Background(), in, Pin{}); !errors.Is(err, ErrKey) {
		t.Fatalf("bad system err=%v", err)
	}
	in = dispatchOfferInput("p1", "s1", "bad{attempt", "j1")
	if _, err := env.store.OfferAttempt(context.Background(), in, Pin{}); !errors.Is(err, ErrKey) {
		t.Fatalf("bad attempt err=%v", err)
	}
}

func TestOfferAttemptUsesCallerOwnedAcceptDeadline(t *testing.T) {
	env := newEnv(t, nil)
	ctx := context.Background()
	seedDispatchAdmissionSystem(t, env, "p1", "s1", 2)
	in := dispatchOfferInput("p1", "s1", "a1", "j1")
	in.AcceptDeadlineMs = env.clock.Now().Add(7 * time.Second).UnixMilli()
	offer, err := env.store.OfferAttempt(ctx, in, Pin{})
	if err != nil {
		t.Fatal(err)
	}
	if offer.LeaseExpiresAtMs != in.AcceptDeadlineMs {
		t.Fatalf("lease expiry=%d, want caller deadline %d", offer.LeaseExpiresAtMs, in.AcceptDeadlineMs)
	}
	env.clock.Advance(8 * time.Second)
	expired := dispatchOfferInput("p1", "s1", "a2", "j2")
	expired.AcceptDeadlineMs = in.AcceptDeadlineMs
	if _, err := env.store.OfferAttempt(ctx, expired, Pin{}); !errors.Is(err, ErrBadInput) {
		t.Fatalf("expired caller deadline err=%v", err)
	}
}

func TestOfferAttemptExactReplayAfterAcceptExpiryForRecovery(t *testing.T) {
	env := newEnv(t, nil)
	ctx := context.Background()
	seedDispatchAdmissionSystem(t, env, "p1", "s1", 1)
	in := dispatchOfferInput("p1", "s1", "a-crash-before-entity", "j1")
	in.AcceptDeadlineMs = env.clock.Now().Add(time.Second).UnixMilli()
	offer, err := env.store.OfferAttempt(ctx, in, Pin{})
	if err != nil {
		t.Fatal(err)
	}
	env.clock.Advance(2 * time.Second)
	replay, err := env.store.OfferAttempt(ctx, in, Pin{})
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
	offer, err := env.store.OfferAttempt(ctx, in, Pin{})
	if err != nil {
		t.Fatal(err)
	}
	env.clock.Advance(2 * time.Second)
	reaped, err := env.store.ReapExpiredLeases(ctx, "p1", 10, Pin{})
	if err != nil {
		t.Fatal(err)
	}
	if len(reaped) != 1 || reaped[0] != in.AttemptID {
		t.Fatalf("reaped=%v, want %s", reaped, in.AttemptID)
	}
	replay, err := env.store.OfferAttempt(ctx, in, Pin{})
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
	if _, err := env.store.OfferAttempt(ctx, in, Pin{}); err != nil {
		t.Fatal(err)
	}
	offers, err := PoolSystemOffersKey("p1", "s1")
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := env.fake.ZSets[offers][in.AttemptID]; !ok {
		t.Fatal("offered attempt missing from per-runner offer index")
	}
	if _, err := env.store.CancelOfferedAttempt(ctx, "p1", "s1", in.AttemptID, "other-job", Pin{}); !errors.Is(err, ErrAttemptConflict) {
		t.Fatalf("wrong job cancellation err=%v, want ErrAttemptConflict", err)
	}
	if _, err := env.store.CancelOfferedAttempt(ctx, "p1", "s-other", in.AttemptID, in.JobID, Pin{}); !errors.Is(err, ErrAttemptConflict) {
		t.Fatalf("wrong system cancellation err=%v, want ErrAttemptConflict", err)
	}
	state, err := env.store.CancelOfferedAttempt(ctx, "p1", "s1", in.AttemptID, in.JobID, Pin{})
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
	leases, err := PoolLeasesKey("p1")
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := env.fake.ZSets[leases][in.AttemptID]; ok {
		t.Fatal("cancelled offer kept its lease zset member")
	}
	if _, ok := env.fake.ZSets[offers][in.AttemptID]; ok {
		t.Fatal("cancelled offer kept its per-runner offer index member")
	}
	actions, err := PoolBudgetActionsKey("p1")
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := env.fake.ZSets[actions][in.AttemptID]; !ok {
		t.Fatal("cancelled offer did not queue terminal budget reconciliation")
	}
	replayed, err := env.store.CancelOfferedAttempt(ctx, "p1", "s1", in.AttemptID, in.JobID, Pin{})
	if err != nil || replayed != "cancelled" {
		t.Fatalf("terminal cancellation replay state=%q err=%v", replayed, err)
	}
	if revision, _ := env.attemptField(t, "p1", in.AttemptID, "revision"); revision != "1" {
		t.Fatalf("terminal replay mutated revision to %q", revision)
	}
	if _, err := env.store.OfferAttempt(ctx, dispatchOfferInput("p1", "s1", "a-after-cancel", "j-after-cancel"), Pin{}); err != nil {
		t.Fatalf("cancelled offer did not release reserved capacity: %v", err)
	}
}

func TestCancelOfferedAttemptActiveAndTerminalStatesDoNotFabricate(t *testing.T) {
	env := newEnv(t, nil)
	ctx := context.Background()
	seedDispatchAdmissionSystem(t, env, "p1", "s1", 1)
	in := dispatchOfferInput("p1", "s1", "a-active", "j-active")
	if _, err := env.store.OfferAttempt(ctx, in, Pin{}); err != nil {
		t.Fatal(err)
	}
	offers, err := PoolSystemOffersKey("p1", "s1")
	if err != nil {
		t.Fatal(err)
	}
	fence, _, err := env.claimWithTTL(ctx, "p1", "s1", in.AttemptID, time.Minute, "", Pin{})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := env.fake.ZSets[offers][in.AttemptID]; ok {
		t.Fatal("claimed offer remained in per-runner offer index")
	}
	state, err := env.store.CancelOfferedAttempt(ctx, "p1", "s1", in.AttemptID, in.JobID, Pin{})
	if err != nil || state != "claimed" {
		t.Fatalf("claimed cancellation state=%q err=%v, want claimed nil", state, err)
	}
	if got, _ := env.attemptField(t, "p1", in.AttemptID, "state"); got != "claimed" {
		t.Fatalf("claimed attempt state=%q after cancellation probe", got)
	}
	if _, ok := env.attemptField(t, "p1", in.AttemptID, "measured_usage"); ok {
		t.Fatal("claimed cancellation probe fabricated measured usage")
	}
	if err := env.store.CompleteAttemptWithLegacyBudgetEvidence(ctx, "p1", "s1", in.AttemptID, fence, OutcomeSucceeded, domain.OutcomeClassPassed, "done", "", 1, nil, nil, "", Pin{}); err != nil {
		t.Fatal(err)
	}
	state, err = env.store.CancelOfferedAttempt(ctx, "p1", "s1", in.AttemptID, in.JobID, Pin{})
	if err != nil || state != "succeeded" {
		t.Fatalf("terminal cancellation state=%q err=%v, want succeeded nil", state, err)
	}
	if got, _ := env.attemptField(t, "p1", in.AttemptID, "outcome_class"); got != "passed" {
		t.Fatalf("terminal outcome class=%q after cancellation probe", got)
	}
}

func TestCancelOfferedAttemptMissingAndMalformedInput(t *testing.T) {
	env := newEnv(t, nil)
	if _, err := env.store.CancelOfferedAttempt(context.Background(), "p1", "s1", "missing", "j1", Pin{}); !errors.Is(err, ErrNoAttempt) {
		t.Fatalf("missing cancellation err=%v, want ErrNoAttempt", err)
	}
	if _, err := env.store.CancelOfferedAttempt(context.Background(), "bad{pool", "s1", "a1", "j1", Pin{}); !errors.Is(err, ErrKey) {
		t.Fatalf("bad pool err=%v, want ErrKey", err)
	}
	if _, err := env.store.CancelOfferedAttempt(context.Background(), "p1", "bad{sys", "a1", "j1", Pin{}); !errors.Is(err, ErrKey) {
		t.Fatalf("bad sys err=%v, want ErrKey", err)
	}
	if _, err := env.store.CancelOfferedAttempt(context.Background(), "p1", "s1", "a1", "bad{job", Pin{}); !errors.Is(err, ErrKey) {
		t.Fatalf("bad job err=%v, want ErrKey", err)
	}
}

func TestOfferAttemptReplayRepairsMissingOfferIndex(t *testing.T) {
	env := newEnv(t, nil)
	ctx := context.Background()
	seedDispatchAdmissionSystem(t, env, "p1", "s1", 2)

	in := dispatchOfferInput("p1", "s1", "a-predeploy", "j-predeploy")
	offer, err := env.store.OfferAttempt(ctx, in, Pin{})
	if err != nil {
		t.Fatal(err)
	}
	offersKey, err := PoolSystemOffersKey("p1", "s1")
	if err != nil {
		t.Fatal(err)
	}

	// Simulate a pre-deploy or missing-index offered attempt by removing it from :offers.
	env.fake.Mu.Lock()
	delete(env.fake.ZSets[offersKey], in.AttemptID)
	env.fake.Mu.Unlock()

	replay, err := env.store.OfferAttempt(ctx, in, Pin{})
	if err != nil {
		t.Fatalf("replay OfferAttempt: %v", err)
	}
	if replay != offer {
		t.Fatalf("replay=%#v want %#v", replay, offer)
	}
	env.fake.Mu.Lock()
	score, ok := env.fake.ZSets[offersKey][in.AttemptID]
	env.fake.Mu.Unlock()
	if !ok || score != offer.LeaseExpiresAtMs {
		t.Fatalf("repaired offer index present=%v score=%d, want true and %d", ok, score, offer.LeaseExpiresAtMs)
	}

	// Once claimed, an idempotent replay must NOT re-add the attempt to :offers.
	if _, _, err := env.claimWithTTL(ctx, "p1", "s1", in.AttemptID, time.Minute, "", Pin{}); err != nil {
		t.Fatal(err)
	}
	if _, err := env.store.OfferAttempt(ctx, in, Pin{}); err != nil {
		t.Fatalf("replay OfferAttempt after claim: %v", err)
	}
	env.fake.Mu.Lock()
	_, readded := env.fake.ZSets[offersKey][in.AttemptID]
	env.fake.Mu.Unlock()
	if readded {
		t.Fatal("claimed attempt was unexpectedly re-added to offer index on replay")
	}
}

func TestOfferAttemptReplayBackfillsMissingPolicyAttributionWithoutOverwriting(t *testing.T) {
	env := newEnv(t, nil)
	ctx := context.Background()
	seedDispatchAdmissionSystem(t, env, "p1", "s1", 2)

	in := dispatchOfferInput("p1", "s1", "a-policy-replay", "j-policy-replay")
	offer, err := env.store.OfferAttempt(ctx, in, Pin{})
	if err != nil {
		t.Fatalf("initial OfferAttempt: %v", err)
	}
	if got, _ := env.attemptField(t, "p1", in.AttemptID, "policy_digest"); got != "" {
		t.Fatalf("expected empty policy_digest initially, got %q", got)
	}

	// Replay supplying policy metadata must backfill missing attribution.
	in.PolicyRole = "canary"
	in.PolicyDigest = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	in.PolicyEpoch = 4
	replay, err := env.store.OfferAttempt(ctx, in, Pin{})
	if err != nil || replay != offer {
		t.Fatalf("replay OfferAttempt = (%+v, %v), want (%+v, nil)", replay, err, offer)
	}
	if role, _ := env.attemptField(t, "p1", in.AttemptID, "policy_role"); role != "canary" {
		t.Fatalf("policy_role = %q, want canary", role)
	}
	if digest, _ := env.attemptField(t, "p1", in.AttemptID, "policy_digest"); digest != in.PolicyDigest {
		t.Fatalf("policy_digest = %q, want %q", digest, in.PolicyDigest)
	}
	if epoch, _ := env.attemptField(t, "p1", in.AttemptID, "policy_epoch"); epoch != "4" {
		t.Fatalf("policy_epoch = %q, want 4", epoch)
	}

	// Subsequent replay with different policy metadata must NOT overwrite recorded attribution.
	in.PolicyRole = "active"
	in.PolicyDigest = "fedcba9876543210fedcba9876543210fedcba9876543210fedcba9876543210"
	in.PolicyEpoch = 9
	if _, err := env.store.OfferAttempt(ctx, in, Pin{}); err != nil {
		t.Fatalf("second replay OfferAttempt: %v", err)
	}
	if role, _ := env.attemptField(t, "p1", in.AttemptID, "policy_role"); role != "canary" {
		t.Fatalf("policy_role overwritten to %q, want canary", role)
	}
	if epoch, _ := env.attemptField(t, "p1", in.AttemptID, "policy_epoch"); epoch != "4" {
		t.Fatalf("policy_epoch overwritten to %q, want 4", epoch)
	}
}
