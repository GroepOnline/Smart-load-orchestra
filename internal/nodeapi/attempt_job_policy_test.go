package nodeapi

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func createNodeTestExecutionProfile(t *testing.T, env *nodeTestEnv, profileID string, res domain.Resources, cachePolicy string) {
	t.Helper()
	now := env.clock.Now().UTC()
	profile := domain.ExecutionProfile{
		ID: profileID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now,
		PreferredIsolationOrder: []string{string(domain.AdapterLinuxSandbox)},
		SpecsByIsolation:        map[string]map[string]any{string(domain.AdapterLinuxSandbox): {}},
		DefaultResources:        res,
		TimeoutSec:              300,
		CachePolicy:             cachePolicy,
		AllowedSecretRefs:       []string{},
	}
	raw, err := json.Marshal(profile)
	if err != nil {
		t.Fatal(err)
	}
	if err := env.entities.Create(context.Background(), domain.KindExecutionProfile, raw); err != nil {
		t.Fatal(err)
	}
}

func TestGetAttemptJobIncludesAdmittedResourcesAndCachePolicy(t *testing.T) {
	env := newNodeTestEnv(t)
	ctx := context.Background()
	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	attemptID, jobID := env.id(t, domain.KindAttempt), env.id(t, domain.KindJob)
	profileID := env.id(t, domain.KindExecutionProfile)
	diskDefault := int64(2 * 1024 * 1024 * 1024)
	createNodeTestExecutionProfile(t, env, profileID, domain.Resources{
		CPUMillis:   2000,
		MemoryBytes: 512 * 1024 * 1024,
		DiskBytes:   &diskDefault,
	}, "tiered-local")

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
		IdempotencyKey: "job-policy-default",
		State:          domain.JobRunning,
		Impact:         testJobImpact(now),
	}
	raw, err := json.Marshal(job)
	if err != nil {
		t.Fatal(err)
	}
	if err := env.entities.Create(ctx, domain.KindJob, raw); err != nil {
		t.Fatal(err)
	}
	offerTestAttempt(t, env.store, poolID, sysID, attemptID, jobID)
	if _, status, _, err := env.svc.ClaimLease(ctx, sysID, "claim-policy-default", []byte(`{"attempt_id":"`+attemptID+`"}`), attemptID); err != nil || status != 200 {
		t.Fatalf("claim status=%d err=%v", status, err)
	}

	got, err := env.svc.GetAttemptJob(ctx, sysID, attemptID)
	if err != nil {
		t.Fatal(err)
	}
	if got.CachePolicy != "tiered-local" {
		t.Fatalf("cache_policy=%q, want tiered-local", got.CachePolicy)
	}
	if got.Resources == nil || got.Resources.CPUMillis != 2000 || got.Resources.MemoryBytes != 512*1024*1024 || got.Resources.DiskBytes == nil || *got.Resources.DiskBytes != diskDefault {
		t.Fatalf("resources=%+v", got.Resources)
	}
}

func TestGetAttemptJobAppliesJobResourcesOverride(t *testing.T) {
	env := newNodeTestEnv(t)
	ctx := context.Background()
	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	attemptID, jobID := env.id(t, domain.KindAttempt), env.id(t, domain.KindJob)
	profileID := env.id(t, domain.KindExecutionProfile)
	createNodeTestExecutionProfile(t, env, profileID, domain.Resources{
		CPUMillis:   1000,
		MemoryBytes: 256 * 1024 * 1024,
	}, "strict")

	overrideDisk := int64(4 * 1024 * 1024 * 1024)
	now := env.clock.Now().UTC()
	job := domain.Job{
		ID: jobID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now,
		TenantID:       "tenant-a",
		PoolID:         poolID,
		SourceID:       env.id(t, domain.KindSource),
		ProfileID:      profileID,
		Priority:       1,
		TrustTier:      "untrusted",
		HandoffMode:    domain.HandoffJITEphemeral,
		EstimatedUnits: 1,
		ResourcesOverride: &domain.Resources{
			CPUMillis:   4000,
			MemoryBytes: 1024 * 1024 * 1024,
			DiskBytes:   &overrideDisk,
		},
		IdempotencyKey: "job-policy-override",
		State:          domain.JobRunning,
		Impact:         testJobImpact(now),
	}
	raw, err := json.Marshal(job)
	if err != nil {
		t.Fatal(err)
	}
	if err := env.entities.Create(ctx, domain.KindJob, raw); err != nil {
		t.Fatal(err)
	}
	offerTestAttempt(t, env.store, poolID, sysID, attemptID, jobID)
	if _, status, _, err := env.svc.ClaimLease(ctx, sysID, "claim-policy-override", []byte(`{"attempt_id":"`+attemptID+`"}`), attemptID); err != nil || status != 200 {
		t.Fatalf("claim status=%d err=%v", status, err)
	}

	got, err := env.svc.GetAttemptJob(ctx, sysID, attemptID)
	if err != nil {
		t.Fatal(err)
	}
	if got.CachePolicy != "strict" {
		t.Fatalf("cache_policy=%q, want strict", got.CachePolicy)
	}
	if got.Resources == nil || got.Resources.CPUMillis != 4000 || got.Resources.MemoryBytes != 1024*1024*1024 || got.Resources.DiskBytes == nil || *got.Resources.DiskBytes != overrideDisk {
		t.Fatalf("resources=%+v", got.Resources)
	}
}

func TestGetAttemptJobResolvesSelectedServiceTemplates(t *testing.T) {
	env := newNodeTestEnv(t)
	ctx := context.Background()
	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	attemptID, jobID := env.id(t, domain.KindAttempt), env.id(t, domain.KindJob)
	profileID := env.id(t, domain.KindExecutionProfile)
	now := env.clock.Now().UTC()
	pgImg := "ghcr.io/groeponline/postgres@sha256:1111111111111111111111111111111111111111111111111111111111111111"
	vkImg := "ghcr.io/groeponline/valkey@sha256:2222222222222222222222222222222222222222222222222222222222222222"
	profile := domain.ExecutionProfile{
		ID: profileID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now,
		PreferredIsolationOrder: []string{string(domain.AdapterMobyRootless)},
		SpecsByIsolation:        map[string]map[string]any{string(domain.AdapterMobyRootless): {}},
		DefaultResources:        domain.Resources{CPUMillis: 1000, MemoryBytes: 256 << 20},
		TimeoutSec:              300,
		CachePolicy:             "strict",
		AllowedSecretRefs:       []string{},
		ServiceTemplates: map[string]domain.ServiceTemplate{
			"postgres-16": {Image: pgImg, Ports: []int{5432}, Resources: domain.Resources{CPUMillis: 500, MemoryBytes: 256 << 20}},
			"valkey-8":    {Image: vkImg, Ports: []int{6379}, Resources: domain.Resources{CPUMillis: 250, MemoryBytes: 128 << 20}},
		},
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
		TenantID: "tenant-a", PoolID: poolID, SourceID: env.id(t, domain.KindSource), ProfileID: profileID,
		Priority: 1, TrustTier: "trusted", HandoffMode: domain.HandoffJITEphemeral, EstimatedUnits: 1,
		IdempotencyKey: "job-svc-tpl", State: domain.JobRunning, ServiceRefs: []string{"postgres-16"},
		Impact: testJobImpact(now),
	}
	rawJob, err := json.Marshal(job)
	if err != nil {
		t.Fatal(err)
	}
	if err := env.entities.Create(ctx, domain.KindJob, rawJob); err != nil {
		t.Fatal(err)
	}
	offerTestAttempt(t, env.store, poolID, sysID, attemptID, jobID)
	if _, status, _, err := env.svc.ClaimLease(ctx, sysID, "claim-svc-tpl", []byte(`{"attempt_id":"`+attemptID+`"}`), attemptID); err != nil || status != 200 {
		t.Fatalf("claim status=%d err=%v", status, err)
	}
	got, err := env.svc.GetAttemptJob(ctx, sysID, attemptID)
	if err != nil {
		t.Fatal(err)
	}
	if len(got.ServiceRefs) != 1 || got.ServiceRefs[0] != "postgres-16" {
		t.Fatalf("service_refs = %v, want [postgres-16]", got.ServiceRefs)
	}
	if len(got.ServiceTemplates) != 1 || got.ServiceTemplates["postgres-16"].Image != pgImg {
		t.Fatalf("service_templates = %+v, want only postgres-16", got.ServiceTemplates)
	}
}
