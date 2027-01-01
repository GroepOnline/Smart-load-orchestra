package nodeapi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/nodeapi/ilbexec"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

type recordingILBCounterStore struct {
	err   error
	calls int
}

func (r *recordingILBCounterStore) IncrILBCounters(_ context.Context, _ string, _ int64, _ map[string]int64) error {
	r.calls++
	return r.err
}

func offerAttributedAttemptForTest(t *testing.T, env *nodeTestEnv, poolID, sysID, role, digest string, epoch int64) string {
	t.Helper()
	ctx := context.Background()
	jobID, attemptID := env.id(t, domain.KindJob), env.id(t, domain.KindAttempt)
	now := env.clock.Now().UTC()
	job := domain.Job{
		ID: jobID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now,
		TenantID: "tenant-ilb", PoolID: poolID, SourceID: env.id(t, domain.KindSource),
		ProfileID: env.id(t, domain.KindExecutionProfile), Priority: 1, TrustTier: "trusted",
		HandoffMode: domain.HandoffJITEphemeral, EstimatedUnits: 1,
		IdempotencyKey: "ilb-" + attemptID, State: domain.JobQueued,
	}
	raw, err := json.Marshal(job)
	if err != nil {
		t.Fatal(err)
	}
	if err := env.entities.Create(ctx, domain.KindJob, raw); err != nil {
		t.Fatal(err)
	}
	offer, err := env.store.OfferAttempt(ctx, redisstore.OfferAttemptInput{
		PoolID: poolID, SystemID: sysID, AttemptID: attemptID, JobID: jobID,
		PolicyRole: role, PolicyDigest: digest, PolicyEpoch: epoch,
		HandoffMode: domain.HandoffJITEphemeral, Isolation: "moby-rootless", EstimatedUnits: 1,
		Resources: domain.Resources{CPUMillis: 100, MemoryBytes: 100}, AcceptTTL: 30 * time.Second,
	}, redisstore.Pin{})
	if err != nil {
		t.Fatalf("OfferAttempt: %v", err)
	}
	attempt := domain.Attempt{
		ID: attemptID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now,
		JobID: jobID, SystemID: sysID, FenceToken: offer.FenceToken,
		LeaseExpiresAtMs: offer.LeaseExpiresAtMs, HandoffMode: domain.HandoffJITEphemeral,
		IsolationClass: "moby-rootless", EstimatedUnits: 1, State: domain.AttemptOffered,
	}
	raw, err = json.Marshal(attempt)
	if err != nil {
		t.Fatal(err)
	}
	if err := env.entities.Create(ctx, domain.KindAttempt, raw); err != nil {
		t.Fatal(err)
	}
	return attemptID
}

func TestCompleteAttemptRecordsEpochScopedILBExecutionCounters(t *testing.T) {
	env := newNodeTestEnv(t)
	env.svc.cfg.ILBExecLatencyThresholdMS = 500
	ctx := context.Background()

	poolID := createLifecyclePool(t, env)
	sysID := env.createSystemInPool(t, domain.SystemOnline, poolID)
	digest := "abcdef0123456789abcdef0123456789"
	const epoch int64 = 7

	cases := []struct {
		name         string
		exitCode     int64
		outcomeClass string
		durationMS   int64
	}{
		{name: "passed_fast", exitCode: 0, outcomeClass: "passed", durationMS: 200},
		{name: "failed_slow", exitCode: 1, outcomeClass: "failed", durationMS: 800},
		{name: "timed_out", exitCode: 124, outcomeClass: "timed_out", durationMS: 1200},
		{name: "infra_error", exitCode: 2, outcomeClass: "infra_error", durationMS: 300},
	}

	for _, tc := range cases {
		attemptID := offerAttributedAttemptForTest(t, env, poolID, sysID, "canary", digest, epoch)
		claimed, status, _, err := env.svc.ClaimLease(ctx, sysID, "claim-"+tc.name, []byte(`{"attempt_id":"`+attemptID+`"}`), attemptID)
		if err != nil || status != 200 {
			t.Fatalf("%s ClaimLease status=%d err=%v", tc.name, status, err)
		}
		if claimed.policyMeta.Role != "canary" || claimed.policyMeta.Digest != digest || claimed.policyMeta.Epoch != epoch {
			t.Fatalf("%s decoded policyMeta=%+v, want canary/%s/%d", tc.name, claimed.policyMeta, digest, epoch)
		}
		dur := tc.durationMS
		raw, _ := json.Marshal(map[string]any{
			"exit_code":            tc.exitCode,
			"outcome_class":        tc.outcomeClass,
			"measured_duration_ms": dur,
		})
		_, status, _, err = env.svc.CompleteAttemptWithOutcomeClass(
			ctx, sysID, attemptID, claimed.FenceToken, tc.exitCode, tc.outcomeClass, "", nil, &dur, nil, "complete-"+tc.name, raw,
		)
		if err != nil || status != 200 {
			t.Fatalf("%s CompleteAttemptWithOutcomeClass status=%d err=%v", tc.name, status, err)
		}
	}

	// Verify counters were written into the exact epoch-scoped Valkey hash.
	key, err := redisstore.ILBPolicyCountersKey(digest, epoch)
	if err != nil {
		t.Fatalf("ILBPolicyCountersKey: %v", err)
	}
	env.fake.Mu.Lock()
	got := env.fake.DB[key]
	env.fake.Mu.Unlock()
	want := map[string]string{
		"canary_exec_completed":        "4",
		"canary_exec_failed":           "1",
		"canary_exec_timed_out":        "1",
		"canary_exec_infra_error":      "1",
		"canary_exec_latency_ms_sum":   "2500",
		"canary_exec_latency_breaches": "2",
	}
	for k, v := range want {
		if got[k] != v {
			t.Fatalf("counter %q = %q, want %q (all=%+v)", k, got[k], v, got)
		}
	}
	// Verify epoch 0 (legacy) and epoch 8 (next) remain completely untouched.
	for _, otherEpoch := range []int64{0, epoch + 1} {
		otherKey, _ := redisstore.ILBPolicyCountersKey(digest, otherEpoch)
		env.fake.Mu.Lock()
		other := env.fake.DB[otherKey]
		env.fake.Mu.Unlock()
		if len(other) != 0 {
			t.Fatalf("epoch %d leaked counters: %+v", otherEpoch, other)
		}
	}
}

func TestCompleteAttemptILBExecutionCountersAreNonBlockingOnErrorAndInflightCap(t *testing.T) {
	env := newNodeTestEnv(t)
	rec := &recordingILBCounterStore{err: errors.New("valkey unavailable")}
	env.svc.deps.ILBCounters = rec
	ctx := context.Background()

	poolID := createLifecyclePool(t, env)
	sysID := env.createSystemInPool(t, domain.SystemOnline, poolID)
	attemptID := offerAttributedAttemptForTest(t, env, poolID, sysID, "active", "deadbeef01234567", 3)
	claimed, status, _, err := env.svc.ClaimLease(ctx, sysID, "claim-nonblock", []byte(`{"attempt_id":"`+attemptID+`"}`), attemptID)
	if err != nil || status != 200 {
		t.Fatalf("ClaimLease status=%d err=%v", status, err)
	}
	// Recorder failure must never fail attempt completion.
	dur := int64(150)
	_, status, _, err = env.svc.CompleteAttemptWithOutcomeClass(
		ctx, sysID, attemptID, claimed.FenceToken, 0, "passed", "", nil, &dur, nil, "complete-nonblock", []byte(`{"exit_code":0,"outcome_class":"passed"}`),
	)
	if err != nil || status != 200 {
		t.Fatalf("CompleteAttemptWithOutcomeClass failed on counter error: status=%d err=%v", status, err)
	}
	if rec.calls != 1 {
		t.Fatalf("expected 1 counter recorder call, got %d", rec.calls)
	}

	// Exhaust inflight cap and verify best-effort drop is counted and logged without invoking recorder.
	var logBuf bytes.Buffer
	env.svc.cfg.Logger = slog.New(slog.NewTextHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelWarn}))
	env.svc.ilbExecMetric.Inflight.Store(ilbexec.MaxInflight)
	t.Cleanup(func() { env.svc.ilbExecMetric.Inflight.Store(0) })
	attemptID2 := offerAttributedAttemptForTest(t, env, poolID, sysID, "active", "deadbeef01234567", 3)
	claimed2, status, _, err := env.svc.ClaimLease(ctx, sysID, "claim-cap", []byte(`{"attempt_id":"`+attemptID2+`"}`), attemptID2)
	if err != nil || status != 200 {
		t.Fatalf("ClaimLease(2) status=%d err=%v", status, err)
	}
	_, status, _, err = env.svc.CompleteAttemptWithOutcomeClass(
		ctx, sysID, attemptID2, claimed2.FenceToken, 0, "passed", "", nil, &dur, nil, "complete-cap", []byte(`{"exit_code":0,"outcome_class":"passed"}`),
	)
	if err != nil || status != 200 {
		t.Fatalf("CompleteAttemptWithOutcomeClass(2) failed under inflight cap: status=%d err=%v", status, err)
	}
	if rec.calls != 1 {
		t.Fatalf("expected dropped write under inflight cap (calls still 1), got %d", rec.calls)
	}
	if got := env.svc.ilbExecMetric.Dropped.Load(); got != 1 {
		t.Fatalf("expected dropped counter == 1, got %d", got)
	}
	if !strings.Contains(logBuf.String(), "inflight limit reached") {
		t.Fatalf("expected inflight drop warning log, got %q", logBuf.String())
	}
}
