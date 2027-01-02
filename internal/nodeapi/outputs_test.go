package nodeapi

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	domainoutputs "github.com/GroepOnline/Smart-load-orchestra/internal/outputs"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redact"
)

func seedOutputTestJobAndAttempt(t *testing.T, env *nodeTestEnv, poolID, sysID, jobID, attemptID string, resolved *domain.ResolvedJobOutputs) {
	t.Helper()
	ctx := context.Background()
	now := env.clock.Now().UTC()
	job := domain.Job{
		ID: jobID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now,
		TenantID: "tenant-a", PoolID: poolID,
		SourceID: env.id(t, domain.KindSource), ProfileID: env.id(t, domain.KindExecutionProfile),
		Priority: 1, TrustTier: "trusted", HandoffMode: domain.HandoffJITEphemeral,
		EstimatedUnits: 1, IdempotencyKey: "job-idem-" + jobID, State: domain.JobRunning,
		ResolvedOutputs: resolved,
		Impact:          testJobImpact(now),
	}
	rawJob, err := json.Marshal(job)
	if err != nil {
		t.Fatal(err)
	}
	if err := env.entities.Create(ctx, domain.KindJob, rawJob); err != nil {
		t.Fatal(err)
	}
	att := domain.Attempt{
		ID: attemptID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now,
		JobID: jobID, SystemID: sysID, FenceToken: 1, LeaseExpiresAtMs: now.Add(time.Minute).UnixMilli(),
		HandoffMode: domain.HandoffJITEphemeral, IsolationClass: "moby-rootless",
		EstimatedUnits: 1, State: domain.AttemptRunning,
	}
	rawAtt, err := json.Marshal(att)
	if err != nil {
		t.Fatal(err)
	}
	if err := env.entities.Create(ctx, domain.KindAttempt, rawAtt); err != nil {
		t.Fatal(err)
	}
}

func TestCompleteAttemptWithOutputsRedactsProjectsAndReplayFences(t *testing.T) {
	env := newNodeTestEnv(t)
	ctx := context.Background()
	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	attemptID, jobID := env.id(t, domain.KindAttempt), env.id(t, domain.KindJob)
	resolved := &domain.ResolvedJobOutputs{
		Env:   map[string]string{"UPSTREAM_URL": "https://up.example.com"},
		Needs: map[string]string{"build.url": "https://up.example.com"},
	}
	seedOutputTestJobAndAttempt(t, env, poolID, sysID, jobID, attemptID, resolved)

	offerTestAttempt(t, env.store, poolID, sysID, attemptID, jobID)
	claimed, _, _, err := env.svc.ClaimLease(ctx, sysID, "claim-out", []byte(`{"attempt_id":"`+attemptID+`"}`), attemptID)
	if err != nil {
		t.Fatal(err)
	}

	// GetAttemptJob exposes server-attached ResolvedOutputs.
	attJob, err := env.svc.GetAttemptJob(ctx, sysID, attemptID)
	if err != nil {
		t.Fatalf("GetAttemptJob: %v", err)
	}
	if attJob.ResolvedOutputs == nil || attJob.ResolvedOutputs.Env["UPSTREAM_URL"] != "https://up.example.com" {
		t.Fatalf("GetAttemptJob ResolvedOutputs=%#v", attJob.ResolvedOutputs)
	}

	// Oversized outputs fail closed with 422 without corrupting lease fencing.
	oversized := map[string]string{"big": strings.Repeat("x", domainoutputs.MaxValueBytes+1)}
	if _, _, _, err := env.svc.CompleteAttemptWithOutputs(ctx, sysID, attemptID, claimed.FenceToken, 0, "passed", "", nil, nil, nil, oversized, "complete-bad-out", []byte(`{"exit_code":0}`)); !errors.Is(err, ErrUnprocessable) {
		t.Fatalf("oversized outputs err=%v, want ErrUnprocessable", err)
	}

	// Valid outputs with a sensitive key are redacted and persisted atomically.
	outputs := map[string]string{
		"deployment_url": "https://preview.example.com",
		"api_token":      "secret-token-value",
	}
	completeBody := []byte(`{"exit_code":0,"outputs":{"deployment_url":"https://preview.example.com","api_token":"secret-token-value"}}`)
	completed, status, body, err := env.svc.CompleteAttemptWithOutputs(ctx, sysID, attemptID, claimed.FenceToken, 0, "passed", "", nil, nil, nil, outputs, "complete-ok-out", completeBody)
	if err != nil || status != 200 {
		t.Fatalf("CompleteAttemptWithOutputs status=%d err=%v", status, err)
	}
	wantOutputs := map[string]string{
		"deployment_url": "https://preview.example.com",
		"api_token":      redact.RedactedValue,
	}
	if !maps.Equal(completed.Outputs, wantOutputs) {
		t.Fatalf("completed.Outputs=%#v, want %#v", completed.Outputs, wantOutputs)
	}

	// Identical idempotent replay succeeds.
	_, replayStatus, replayBody, err := env.svc.CompleteAttemptWithOutputs(ctx, sysID, attemptID, claimed.FenceToken, 0, "passed", "", nil, nil, nil, outputs, "complete-ok-out", completeBody)
	var replayed Attempt
	if err != nil || replayStatus != 200 || string(replayBody) != string(body) || json.Unmarshal(replayBody, &replayed) != nil || !maps.Equal(replayed.Outputs, wantOutputs) {
		t.Fatalf("replay status=%d err=%v outputs=%#v", replayStatus, err, replayed.Outputs)
	}

	// Conflicting outputs on a new idempotency key fail closed at the Lua layer.
	conflictOutputs := map[string]string{"deployment_url": "https://other.example.com"}
	if _, _, _, err := env.svc.CompleteAttemptWithOutputs(ctx, sysID, attemptID, claimed.FenceToken, 0, "passed", "", nil, nil, nil, conflictOutputs, "complete-conflict-out", []byte(`{"exit_code":0,"outputs":{"deployment_url":"https://other.example.com"}}`)); !errors.Is(err, ErrConflict) {
		t.Fatalf("conflicting replay err=%v, want ErrConflict", err)
	}

	// Reconciliation projects latest succeeded attempt outputs onto canonical Attempt and Job.
	if err := env.svc.reconcileTerminalAttempt(ctx, completed); err != nil {
		t.Fatalf("reconcileTerminalAttempt: %v", err)
	}
	rawAtt, _, err := env.entities.Load(ctx, domain.KindAttempt, attemptID)
	if err != nil {
		t.Fatal(err)
	}
	var gotAtt domain.Attempt
	if err := json.Unmarshal(rawAtt, &gotAtt); err != nil {
		t.Fatal(err)
	}
	if !maps.Equal(gotAtt.Outputs, wantOutputs) {
		t.Fatalf("canonical attempt outputs=%#v, want %#v", gotAtt.Outputs, wantOutputs)
	}
	rawJob, _, err := env.entities.Load(ctx, domain.KindJob, jobID)
	if err != nil {
		t.Fatal(err)
	}
	var gotJob domain.Job
	if err := json.Unmarshal(rawJob, &gotJob); err != nil {
		t.Fatal(err)
	}
	if !maps.Equal(gotJob.Outputs, wantOutputs) {
		t.Fatalf("canonical job outputs=%#v, want %#v", gotJob.Outputs, wantOutputs)
	}
}

func TestCompleteAttemptAndReconciliationRejectInvalidAndSecretKeys(t *testing.T) {
	env := newNodeTestEnv(t)
	ctx := context.Background()
	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	attemptID, jobID := env.id(t, domain.KindAttempt), env.id(t, domain.KindJob)
	seedOutputTestJobAndAttempt(t, env, poolID, sysID, jobID, attemptID, nil)

	offerTestAttempt(t, env.store, poolID, sysID, attemptID, jobID)
	claimed, _, _, err := env.svc.ClaimLease(ctx, sysID, "claim-key-guard", []byte(`{"attempt_id":"`+attemptID+`"}`), attemptID)
	if err != nil {
		t.Fatal(err)
	}

	// Invalid characters and credential patterns in key names must fail closed with 422.
	badKeys := []string{
		"bad key",
		"bad/key",
		"bad:key",
		"café",
		"ghp_" + strings.Repeat("1", 36),
		"AKIA" + "IOSFODNN7EXAMPLE",
	}
	for i, badKey := range badKeys {
		idem := "complete-bad-key-" + strings.Repeat("x", i+1)
		_, _, _, err := env.svc.CompleteAttemptWithOutputs(ctx, sysID, attemptID, claimed.FenceToken, 0, "passed", "", nil, nil, nil, map[string]string{badKey: "ok"}, idem, []byte(`{"exit_code":0}`))
		if !errors.Is(err, ErrUnprocessable) {
			t.Fatalf("CompleteAttemptWithOutputs(%q) err=%v, want ErrUnprocessable", badKey, err)
		}
	}

	// Reconciliation must also fail closed if an attempt carries invalid or credential-pattern output keys.
	outcome := domain.OutcomeClassPassed
	measured := int64(1)
	for _, badKey := range []string{"bad key", "ghp_" + strings.Repeat("2", 36)} {
		badAtt := Attempt{
			ID:            attemptID,
			JobID:         jobID,
			PoolID:        poolID,
			SystemID:      sysID,
			FenceToken:    claimed.FenceToken,
			State:         domain.AttemptSucceeded,
			OutcomeClass:  &outcome,
			MeasuredUsage: &measured,
			Outputs:       map[string]string{badKey: "ok"},
			claimedAtMs:   env.clock.Now().UnixMilli(),
		}
		if err := env.svc.reconcileCanonicalJob(ctx, badAtt); err == nil {
			t.Fatalf("expected reconcileCanonicalJob to reject output key %q", badKey)
		}
		if err := env.svc.reconcileCanonicalAttempt(ctx, badAtt); err == nil {
			t.Fatalf("expected reconcileCanonicalAttempt to reject output key %q", badKey)
		}
	}
}
