package nodeapi

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func TestHTTPHeartbeatCachedImageDigestsPersistenceAndValidation(t *testing.T) {
	ctx := context.Background()
	env := newNodeTestEnv(t)
	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	h := testHandler(t, env, sysID)

	capBody := map[string]any{"cpu_millis": 4000, "memory_bytes": 4096}
	const (
		d1 = "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
		d2 = "sha256:abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789"
	)

	// 1. Valid cached_image_digests persists into pool telemetry.
	rec := doJSON(t, h, "POST", "/v1/node/"+sysID+"/heartbeat", map[string]any{
		"available_slots":      2,
		"capacity":             capBody,
		"cached_image_digests": []string{d1, d2},
	}, map[string]string{"Idempotency-Key": "hb-cached-1"})
	if rec.Code != 202 {
		t.Fatalf("heartbeat with cached_image_digests status=%d body=%s", rec.Code, rec.Body.String())
	}
	tel, err := env.entities.LoadPoolSystemsTelemetryBatch(ctx, poolID, []string{sysID}, env.clock.Now().UnixMilli())
	if err != nil || len(tel) != 1 {
		t.Fatalf("LoadPoolSystemsTelemetryBatch: tel=%+v err=%v", tel, err)
	}
	if !slices.Equal(tel[0].CachedImageDigests, []string{d1, d2}) {
		t.Fatalf("CachedImageDigests=%v, want [%s %s]", tel[0].CachedImageDigests, d1, d2)
	}

	// 2. Subsequent heartbeat without cached_image_digests clears stale entries.
	rec = doJSON(t, h, "POST", "/v1/node/"+sysID+"/heartbeat", map[string]any{
		"available_slots": 2,
		"capacity":        capBody,
	}, map[string]string{"Idempotency-Key": "hb-cached-clear"})
	if rec.Code != 202 {
		t.Fatalf("heartbeat clear status=%d body=%s", rec.Code, rec.Body.String())
	}
	tel, err = env.entities.LoadPoolSystemsTelemetryBatch(ctx, poolID, []string{sysID}, env.clock.Now().UnixMilli())
	if err != nil || len(tel) != 1 {
		t.Fatalf("LoadPoolSystemsTelemetryBatch clear: tel=%+v err=%v", tel, err)
	}
	if len(tel[0].CachedImageDigests) != 0 {
		t.Fatalf("expected cleared CachedImageDigests, got %v", tel[0].CachedImageDigests)
	}

	// 3. Invalid digest format rejected with 422.
	rec = doJSON(t, h, "POST", "/v1/node/"+sysID+"/heartbeat", map[string]any{
		"available_slots":      2,
		"capacity":             capBody,
		"cached_image_digests": []string{"not-a-sha256-digest"},
	}, map[string]string{"Idempotency-Key": "hb-cached-bad"})
	if rec.Code != 422 {
		t.Fatalf("invalid digest status=%d, want 422; body=%s", rec.Code, rec.Body.String())
	}

	// 4. More than 64 digests rejected with 422.
	tooMany := make([]string, 65)
	for i := range tooMany {
		tooMany[i] = fmt.Sprintf("sha256:%064x", i+1)
	}
	rec = doJSON(t, h, "POST", "/v1/node/"+sysID+"/heartbeat", map[string]any{
		"available_slots":      2,
		"capacity":             capBody,
		"cached_image_digests": tooMany,
	}, map[string]string{"Idempotency-Key": "hb-cached-too-many"})
	if rec.Code != 422 {
		t.Fatalf("too many digests status=%d, want 422; body=%s", rec.Code, rec.Body.String())
	}
}

func TestGetAttemptJobIncludesIsolationSpecAndRunnerImageMaxAgeDays(t *testing.T) {
	env := newNodeTestEnv(t)
	ctx := context.Background()
	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	attemptID, jobID := env.id(t, domain.KindAttempt), env.id(t, domain.KindJob)
	profileID := env.id(t, domain.KindExecutionProfile)
	now := env.clock.Now().UTC()

	const wantImage = "ghcr.io/groeponline/runner@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	profile := domain.ExecutionProfile{
		ID: profileID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now,
		PreferredIsolationOrder: []string{string(domain.AdapterMobyRootless)},
		SpecsByIsolation: map[string]map[string]any{
			string(domain.AdapterMobyRootless): {"image": wantImage},
		},
		DefaultResources:  domain.Resources{CPUMillis: 2000, MemoryBytes: 1 << 30},
		TimeoutSec:        300,
		CachePolicy:       "tiered-local",
		AllowedSecretRefs: []string{},
	}
	rawProfile, err := json.Marshal(profile)
	if err != nil {
		t.Fatal(err)
	}
	if err := env.entities.Create(ctx, domain.KindExecutionProfile, rawProfile); err != nil {
		t.Fatal(err)
	}

	job := domain.Job{
		ID: jobID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now,
		TenantID: "tenant-a", PoolID: poolID, SourceID: env.id(t, domain.KindSource),
		ProfileID: profileID, Priority: 1, TrustTier: "trusted",
		HandoffMode: domain.HandoffJITEphemeral, EstimatedUnits: 1,
		IdempotencyKey: "job-moby-spec", State: domain.JobRunning,
		Impact: testJobImpact(now),
	}
	rawJob, err := json.Marshal(job)
	if err != nil {
		t.Fatal(err)
	}
	if err := env.entities.Create(ctx, domain.KindJob, rawJob); err != nil {
		t.Fatal(err)
	}

	const wantMaxAgeDays int64 = 14
	pol := domain.PlatformPolicy{
		ID: env.id(t, domain.KindPlatformPolicy), SchemaVersion: domain.SchemaV1, Revision: 1,
		CreatedAt: now, UpdatedAt: now,
		RunnerImageMaxAgeDays: wantMaxAgeDays,
	}
	rawPol, err := json.Marshal(pol)
	if err != nil {
		t.Fatal(err)
	}
	if err := env.entities.Create(ctx, domain.KindPlatformPolicy, rawPol); err != nil {
		t.Fatal(err)
	}

	offerTestAttempt(t, env.store, poolID, sysID, attemptID, jobID)
	if _, status, _, err := env.svc.ClaimLease(ctx, sysID, "claim-moby-spec", []byte(`{"attempt_id":"`+attemptID+`"}`), attemptID); err != nil || status != 200 {
		t.Fatalf("claim status=%d err=%v", status, err)
	}

	got, err := env.svc.GetAttemptJob(ctx, sysID, attemptID)
	if err != nil {
		t.Fatalf("GetAttemptJob: %v", err)
	}
	if got.IsolationSpec == nil || got.IsolationSpec["image"] != wantImage {
		t.Fatalf("IsolationSpec=%v, want image=%q", got.IsolationSpec, wantImage)
	}
	if got.RunnerImageMaxAgeDays != wantMaxAgeDays {
		t.Fatalf("RunnerImageMaxAgeDays=%d, want %d", got.RunnerImageMaxAgeDays, wantMaxAgeDays)
	}
}
