package nodeapi

import (
	"context"
	"encoding/json"
	"reflect"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func TestGetAttemptJobExposesReadOnlyTriggerContext(t *testing.T) {
	env := newNodeTestEnv(t)
	ctx := context.Background()
	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	attemptID, jobID := env.id(t, domain.KindAttempt), env.id(t, domain.KindJob)
	profileID := env.id(t, domain.KindExecutionProfile)
	createNodeTestExecutionProfile(t, env, profileID, domain.Resources{
		CPUMillis:   1000,
		MemoryBytes: 256 * 1024 * 1024,
	}, "")

	wantCtx := &domain.TriggerContext{
		Source:    domain.TriggerContextSourceInternalEvent,
		TriggerID: env.id(t, domain.KindEventTrigger),
		EventID:   env.id(t, domain.KindEvent),
		EventType: "job.dependency_failed",
		Subject:   env.id(t, domain.KindJob),
		HopDepth:  1,
		Labels:    map[string]string{"upstream": "build"},
		Bindings: &domain.TriggerContextBindings{
			ExposeCoreFields: true,
			AllowedLabels:    []string{"upstream"},
		},
	}
	now := env.clock.Now().UTC()
	job := domain.Job{
		ID: jobID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now,
		TenantID:       "tenant-a",
		PoolID:         poolID,
		SourceID:       env.id(t, domain.KindSource),
		ProfileID:      profileID,
		Priority:       1,
		TrustTier:      "trusted",
		HandoffMode:    domain.HandoffJITEphemeral,
		EstimatedUnits: 1,
		IdempotencyKey: "job-trigger-ctx",
		State:          domain.JobRunning,
		Impact:         testJobImpact(now),
		TriggerContext: wantCtx,
	}
	raw, err := json.Marshal(job)
	if err != nil {
		t.Fatal(err)
	}
	if err := env.entities.Create(ctx, domain.KindJob, raw); err != nil {
		t.Fatal(err)
	}
	offerTestAttempt(t, env.store, poolID, sysID, attemptID, jobID)
	if _, status, _, err := env.svc.ClaimLease(ctx, sysID, "claim-trigger-ctx", []byte(`{"attempt_id":"`+attemptID+`"}`), attemptID); err != nil || status != 200 {
		t.Fatalf("claim status=%d err=%v", status, err)
	}

	got, err := env.svc.GetAttemptJob(ctx, sysID, attemptID)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got.TriggerContext, wantCtx) {
		t.Fatalf("TriggerContext = %+v, want %+v", got.TriggerContext, wantCtx)
	}
}
