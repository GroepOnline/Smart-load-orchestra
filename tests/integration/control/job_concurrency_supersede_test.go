//go:build integration

package control

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/tests/integration/harness"
	"github.com/redis/go-redis/v9"
)

func TestRedisJobAdmissionAtomicSupersedeReleasesPositiveIdentityLegacyOccupancy(t *testing.T) {
	valkeyAddr := startValkey(t)
	client := redis.NewClient(jobConcurrencyRedisOptions(valkeyAddr))
	defer func() { _ = client.Close() }()
	entities, err := redisstore.NewEntityStore(redisstore.NewStandalonePin(client), jobConcurrencyClock{}, redisstore.Pin{})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	repo, group := "GroepOnline/cloudflare", "legacy positive identity supersede"
	legacyID := "job_01ARZ3NDEKTSV4RRFFQ69G5FE3"
	replacementID := "job_01ARZ3NDEKTSV4RRFFQ69G5FE4"
	payload := func(id, state string, revision int) json.RawMessage {
		return json.RawMessage(fmt.Sprintf(`{"id":%q,"revision":%d,"tenant_id":"t1","state":%q,"impact":{"repo":%q,"repository_id":1001,"source_event":{"concurrency":{"group":%q,"cancel_in_progress":true}}}}`, id, revision, state, repo, group))
	}
	if err := entities.Create(ctx, domain.KindJob, payload(legacyID, "queued", 1)); err != nil {
		t.Fatal(err)
	}
	legacySum := sha256.Sum256([]byte(strings.ToLower(repo) + "\x00" + strings.ToLower(group)))
	legacyKey := "{tenant:ctl-job}:conc:" + fmt.Sprintf("%x", legacySum[:])
	if err := client.HSet(ctx, legacyKey, "holder", legacyID).Err(); err != nil {
		t.Fatal(err)
	}
	mutation := redisstore.JobSupersedeMutation{ID: legacyID, IfMatch: 1, TenantID: "t1", Payload: string(payload(legacyID, "cancelled", 2))}
	if err := entities.CreateJobAdmission(ctx, payload(replacementID, "queued", 1), "t1", "queued", 10, 10, []redisstore.JobSupersedeMutation{mutation}); err != nil {
		t.Fatalf("atomic supersede with positive-identity legacy release: %v", err)
	}
	exists, err := client.HExists(ctx, legacyKey, "holder").Result()
	if err != nil {
		t.Fatal(err)
	}
	if exists {
		t.Fatal("positive-identity legacy name-keyed holder survived atomic supersede")
	}
}

func TestRedisJobAdmissionAtomicSupersede(t *testing.T) {
	valkeyAddr := startValkey(t)
	client := redis.NewClient(jobConcurrencyRedisOptions(valkeyAddr))
	defer func() { _ = client.Close() }()
	clock := jobConcurrencyClock{}
	entities, err := redisstore.NewEntityStore(redisstore.NewStandalonePin(client), clock, redisstore.Pin{})
	if err != nil {
		t.Fatal(err)
	}
	ids, err := domain.NewULIDGenerator(clock, rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	newJobID := func() string {
		id, err := ids.NewEntityID(domain.KindJob)
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	payloadWithRepositoryID := func(id, repo string, repositoryID int64, group string, revision int, state string) json.RawMessage {
		return json.RawMessage(fmt.Sprintf(`{"id":%q,"revision":%d,"tenant_id":"t1","state":%q,"impact":{"repository_id":%d,"repo":%q,"source_event":{"concurrency":{"group":%q,"cancel_in_progress":true}}}}`, id, revision, state, repositoryID, repo, group))
	}
	payload := func(id, repo, group string, revision int, state string) json.RawMessage {
		return payloadWithRepositoryID(id, repo, 1001, group, revision, state)
	}
	mutationWithRepositoryID := func(id string, repo string, repositoryID int64, group string) redisstore.JobSupersedeMutation {
		return redisstore.JobSupersedeMutation{
			ID:       id,
			IfMatch:  1,
			TenantID: "t1",
			Payload:  string(payloadWithRepositoryID(id, repo, repositoryID, group, 2, "cancelled")),
		}
	}
	mutation := func(id string, repo, group string) redisstore.JobSupersedeMutation {
		return mutationWithRepositoryID(id, repo, 1001, group)
	}

	ctx := context.Background()
	firstID := newJobID()
	if err := entities.CreateJobAdmission(ctx, payload(firstID, "GroepOnline/cloudflare", "atomic-group", 1, "queued"), "t1", "queued", 10, 10, nil); err != nil {
		t.Fatal(err)
	}
	replacementID := newJobID()
	if err := entities.CreateJobAdmission(ctx, payload(replacementID, "GroepOnline/cloudflare", "atomic-group", 1, "queued"), "t1", "queued", 10, 10, []redisstore.JobSupersedeMutation{mutation(firstID, "GroepOnline/cloudflare", "atomic-group")}); err != nil {
		t.Fatalf("atomic supersede with concurrency release: %v", err)
	}
	oldRaw, oldRev, err := entities.Load(ctx, domain.KindJob, firstID)
	if err != nil {
		t.Fatal(err)
	}
	if oldRev != 2 || !json.Valid(oldRaw) || !strings.Contains(string(oldRaw), `"state":"cancelled"`) {
		t.Fatalf("superseded rev=%d payload=%s", oldRev, oldRaw)
	}
	if _, _, err := entities.Load(ctx, domain.KindJob, replacementID); err != nil {
		t.Fatalf("replacement missing after atomic admission: %v", err)
	}
	queuedCount, err := client.HGet(ctx, redisstore.JobAdmissionCountersKey(), `"t1":queued`).Result()
	if err != nil || queuedCount != "1" {
		t.Fatalf("queued count=%q err=%v, want exactly one replacement", queuedCount, err)
	}
	memberClass, err := client.HGet(ctx, redisstore.JobAdmissionMembersKey(), `"t1":`+firstID).Result()
	if err != redis.Nil || memberClass != "" {
		t.Fatalf("superseded member class=%q err=%v, want released", memberClass, err)
	}
	memberClass, err = client.HGet(ctx, redisstore.JobAdmissionMembersKey(), `"t1":`+replacementID).Result()
	if err != nil || memberClass != "queued" {
		t.Fatalf("replacement member class=%q err=%v, want queued", memberClass, err)
	}

	staleID := newJobID()
	if err := entities.CreateJobAdmission(ctx, payload(staleID, "GroepOnline/cloudflare", "stale-group", 1, "queued"), "t1", "queued", 10, 10, nil); err != nil {
		t.Fatal(err)
	}
	staleMutation := mutation(staleID, "GroepOnline/cloudflare", "stale-group")
	staleMutation.IfMatch = 99
	rejectedReplacementID := newJobID()
	if err := entities.CreateJobAdmission(ctx, payload(rejectedReplacementID, "GroepOnline/cloudflare", "stale-group", 1, "queued"), "t1", "queued", 10, 10, []redisstore.JobSupersedeMutation{staleMutation}); !errors.Is(err, redisstore.ErrRevisionMismatch) {
		t.Fatalf("stale supersede err=%v, want ErrRevisionMismatch", err)
	}
	if _, _, err := entities.Load(ctx, domain.KindJob, rejectedReplacementID); !errors.Is(err, redisstore.ErrNotFound) {
		t.Fatalf("partial replacement exists after stale supersede err=%v", err)
	}
	staleRaw, staleRev, err := entities.Load(ctx, domain.KindJob, staleID)
	if err != nil {
		t.Fatal(err)
	}
	if staleRev != 1 || !strings.Contains(string(staleRaw), `"state":"queued"`) {
		t.Fatalf("stale candidate mutated rev=%d payload=%s", staleRev, staleRaw)
	}
	queuedCount, err = client.HGet(ctx, redisstore.JobAdmissionCountersKey(), `"t1":queued`).Result()
	if err != nil || queuedCount != "2" {
		t.Fatalf("queued count after rejected supersede=%q err=%v, want unchanged two live admissions", queuedCount, err)
	}

	mutatedIdentityID := newJobID()
	if err := entities.CreateJobAdmission(ctx, payload(mutatedIdentityID, "GroepOnline/cloudflare", "identity-group", 1, "queued"), "t1", "queued", 10, 10, nil); err != nil {
		t.Fatal(err)
	}
	mutatedIdentityMutation := mutation(mutatedIdentityID, "GroepOnline/cloudflare", "other-group")
	mutatedReplacementID := newJobID()
	if err := entities.CreateJobAdmission(ctx, payload(mutatedReplacementID, "GroepOnline/cloudflare", "identity-group", 1, "queued"), "t1", "queued", 10, 10, []redisstore.JobSupersedeMutation{mutatedIdentityMutation}); !errors.Is(err, redisstore.ErrRevisionMismatch) {
		t.Fatalf("mutated concurrency identity err=%v, want ErrRevisionMismatch", err)
	}
	if _, _, err := entities.Load(ctx, domain.KindJob, mutatedReplacementID); !errors.Is(err, redisstore.ErrNotFound) {
		t.Fatalf("partial replacement exists after identity mismatch err=%v", err)
	}

	mutatedRepositoryIdentityID := newJobID()
	if err := entities.CreateJobAdmission(ctx, payload(mutatedRepositoryIdentityID, "GroepOnline/cloudflare", "repository-identity-group", 1, "queued"), "t1", "queued", 10, 10, nil); err != nil {
		t.Fatal(err)
	}
	mutatedRepositoryIdentityMutation := mutationWithRepositoryID(mutatedRepositoryIdentityID, "GroepOnline/cloudflare", 2002, "repository-identity-group")
	mutatedRepositoryReplacementID := newJobID()
	if err := entities.CreateJobAdmission(ctx, payload(mutatedRepositoryReplacementID, "GroepOnline/cloudflare", "repository-identity-group", 1, "queued"), "t1", "queued", 10, 10, []redisstore.JobSupersedeMutation{mutatedRepositoryIdentityMutation}); !errors.Is(err, redisstore.ErrRevisionMismatch) {
		t.Fatalf("mutated repository identity err=%v, want ErrRevisionMismatch", err)
	}
	if _, _, err := entities.Load(ctx, domain.KindJob, mutatedRepositoryReplacementID); !errors.Is(err, redisstore.ErrNotFound) {
		t.Fatalf("partial replacement exists after repository identity mismatch err=%v", err)
	}
}

func TestRedisJobAdmissionAtomicSupersedeRejectsRepositoryMutationWithoutConcurrency(t *testing.T) {
	valkeyAddr := startValkey(t)
	client := redis.NewClient(jobConcurrencyRedisOptions(valkeyAddr))
	defer func() { _ = client.Close() }()
	clock := jobConcurrencyClock{}
	entities, err := redisstore.NewEntityStore(redisstore.NewStandalonePin(client), clock, redisstore.Pin{})
	if err != nil {
		t.Fatal(err)
	}
	ids, err := domain.NewULIDGenerator(clock, rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	newJobID := func() string {
		id, err := ids.NewEntityID(domain.KindJob)
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	payload := func(id, repo string, revision int, state string) json.RawMessage {
		return json.RawMessage(fmt.Sprintf(`{"id":%q,"revision":%d,"tenant_id":"t1","state":%q,"impact":{"repo":%q}}`, id, revision, state, repo))
	}

	ctx := context.Background()
	unchangedID := newJobID()
	if err := entities.CreateJobAdmission(ctx, payload(unchangedID, "GroepOnline/cloudflare", 1, "queued"), "t1", "queued", 10, 10, nil); err != nil {
		t.Fatal(err)
	}
	unchangedMutation := redisstore.JobSupersedeMutation{
		ID:       unchangedID,
		IfMatch:  1,
		TenantID: "t1",
		Payload:  string(payload(unchangedID, "GroepOnline/cloudflare", 2, "cancelled")),
	}
	unchangedReplacementID := newJobID()
	if err := entities.CreateJobAdmission(ctx, payload(unchangedReplacementID, "GroepOnline/cloudflare", 1, "queued"), "t1", "queued", 10, 10, []redisstore.JobSupersedeMutation{unchangedMutation}); err != nil {
		t.Fatalf("unchanged repository without concurrency: %v", err)
	}

	oldID := newJobID()
	if err := entities.CreateJobAdmission(ctx, payload(oldID, "GroepOnline/cloudflare", 1, "queued"), "t1", "queued", 10, 10, nil); err != nil {
		t.Fatal(err)
	}
	mutation := redisstore.JobSupersedeMutation{
		ID:       oldID,
		IfMatch:  1,
		TenantID: "t1",
		Payload:  string(payload(oldID, "GroepOnline/other-repository", 2, "cancelled")),
	}
	replacementID := newJobID()
	if err := entities.CreateJobAdmission(ctx, payload(replacementID, "GroepOnline/cloudflare", 1, "queued"), "t1", "queued", 10, 10, []redisstore.JobSupersedeMutation{mutation}); !errors.Is(err, redisstore.ErrRevisionMismatch) {
		t.Fatalf("mutated repository without concurrency err=%v, want ErrRevisionMismatch", err)
	}
	if _, _, err := entities.Load(ctx, domain.KindJob, replacementID); !errors.Is(err, redisstore.ErrNotFound) {
		t.Fatalf("partial replacement exists after repository mutation err=%v", err)
	}
}

func TestRedisJobAdmissionAtomicSupersedeMultiple(t *testing.T) {
	valkeyAddr := startValkey(t)
	client := redis.NewClient(jobConcurrencyRedisOptions(valkeyAddr))
	defer func() { _ = client.Close() }()
	clock := jobConcurrencyClock{}
	entities, err := redisstore.NewEntityStore(redisstore.NewStandalonePin(client), clock, redisstore.Pin{})
	if err != nil {
		t.Fatal(err)
	}
	ids, err := domain.NewULIDGenerator(clock, rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	newJobID := func() string {
		id, err := ids.NewEntityID(domain.KindJob)
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	payload := func(id string, revision int, state string) json.RawMessage {
		return json.RawMessage(fmt.Sprintf(`{"id":%q,"revision":%d,"tenant_id":"t1","state":%q}`, id, revision, state))
	}
	mutation := func(id string) redisstore.JobSupersedeMutation {
		return redisstore.JobSupersedeMutation{ID: id, IfMatch: 1, TenantID: "t1", Payload: string(payload(id, 2, "cancelled"))}
	}

	ctx := context.Background()
	firstID, secondID := newJobID(), newJobID()
	for _, id := range []string{firstID, secondID} {
		if err := entities.CreateJobAdmission(ctx, payload(id, 1, "queued"), "t1", "queued", 10, 10, nil); err != nil {
			t.Fatal(err)
		}
	}
	replacementID := newJobID()
	if err := entities.CreateJobAdmission(ctx, payload(replacementID, 1, "queued"), "t1", "queued", 10, 10, []redisstore.JobSupersedeMutation{mutation(firstID), mutation(secondID)}); err != nil {
		t.Fatalf("multiple atomic supersede: %v", err)
	}
	for _, id := range []string{firstID, secondID} {
		raw, rev, err := entities.Load(ctx, domain.KindJob, id)
		if err != nil {
			t.Fatal(err)
		}
		if rev != 2 || !strings.Contains(string(raw), `"state":"cancelled"`) {
			t.Fatalf("superseded %s rev=%d payload=%s", id, rev, raw)
		}
	}
	queuedCount, err := client.HGet(ctx, redisstore.JobAdmissionCountersKey(), `"t1":queued`).Result()
	if err != nil || queuedCount != "1" {
		t.Fatalf("queued count after multiple supersede=%q err=%v, want exactly one replacement", queuedCount, err)
	}
}

func seedJobConcurrencyRuntimeEntities(t *testing.T, valkeyAddr string) (poolID, systemID, profileID, sourceID string) {
	t.Helper()
	client := redis.NewClient(jobConcurrencyRedisOptions(valkeyAddr))
	defer func() { _ = client.Close() }()
	clock := jobConcurrencyClock{}
	entities, err := redisstore.NewEntityStore(redisstore.NewStandalonePin(client), clock, redisstore.Pin{})
	if err != nil {
		t.Fatal(err)
	}
	ids, err := domain.NewULIDGenerator(clock, rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	newID := func(kind domain.EntityKind) string {
		id, err := ids.NewEntityID(kind)
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	poolID, systemID, profileID, sourceID = newID(domain.KindPool), newID(domain.KindSystem), newID(domain.KindExecutionProfile), newID(domain.KindSource)
	adapterID, rateCardID, secretID := newID(domain.KindAdapterType), newID(domain.KindRateCard), newID(domain.KindSecretRef)
	now := clock.Now()
	env := func(id string) domain.Envelope {
		return domain.Envelope{ID: id, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now}
	}
	disk := int64(1 << 30)
	docs := []struct {
		kind domain.EntityKind
		v    any
	}{
		{domain.KindPlatformPolicy, domain.PlatformPolicy{
			Envelope: env(newID(domain.KindPlatformPolicy)), HeartbeatIntervalMs: 100, AcceptTTLMs: 5000,
			RunningLeaseTTLMs: 1000, ReaperIntervalMs: 100, FailoverBudgetMs: 100, SelfFenceMarginMs: 20,
			OfflineLogBufferBytes: 65536, NodeJWTMaxTTLSec: 600, RunnerImageMaxAgeDays: 63,
			Limits: []domain.Limit{{Name: "node_response_body", Value: 65536, Unit: "bytes"}}, ControlEndpoints: []string{"https://exec-control.chefgroep.online"},
			DispatchMode: domain.DispatchLive, DedupePolicy: domain.DedupeNone,
		}},
		{domain.KindAdapterType, domain.AdapterType{Envelope: env(adapterID), Name: domain.AdapterNodeDaemon, ConfigSchema: map[string]any{}}},
		{domain.KindRateCard, domain.RateCard{Envelope: env(rateCardID), Unit: domain.UnitCredits, UnitMultiplier: 1.5, FreeAllowance: 10, Source: domain.RateCardManual, EffectiveAt: now}},
		{domain.KindSecretRef, domain.SecretRef{Envelope: env(secretID), Provider: domain.SecretEnv, ExternalURI: "env://S", RotationVersion: 1, AllowedBindings: []string{"src"}}},
		{domain.KindPool, domain.Pool{Envelope: env(poolID), Name: "workflow-concurrency-integration", Tiers: []domain.PoolTier{{Tier: 1, Placement: domain.PlacementSpread}}}},
		{domain.KindExecutionProfile, domain.ExecutionProfile{
			Envelope: env(profileID), PreferredIsolationOrder: []string{"moby-rootless"},
			SpecsByIsolation: map[string]map[string]any{"moby-rootless": {}}, DefaultResources: domain.Resources{CPUMillis: 100, MemoryBytes: 64 << 20, DiskBytes: &disk},
			TimeoutSec: 60, CachePolicy: "none", AllowedSecretRefs: []string{},
		}},
		{domain.KindSystem, domain.System{
			Envelope: env(systemID), AdapterTypeID: adapterID, PoolID: poolID, Tier: 1,
			Resources:          domain.Resources{CPUMillis: 1000, MemoryBytes: 512 << 20, DiskBytes: &disk},
			SupportedIsolation: []string{"moby-rootless"}, HandoffModes: []domain.HandoffMode{domain.HandoffJITEphemeral},
			Capabilities: []string{"linux"}, Labels: []string{"m4"}, TrustPolicy: "trusted", RateCardRef: &rateCardID, MaxConcurrency: 4, Status: domain.SystemOnline,
		}},
		{domain.KindRule, domain.Rule{
			Envelope: env(newID(domain.KindRule)), When: map[string]any{}, Then: map[string]any{}, PoolID: poolID, ApplyProfile: profileID,
			AllowedIsolation: []string{"moby-rootless"}, Weights: map[string]float64{"fit": 1, "load": 1, "pressure": 1, "latency": 1, "health": 1, "cost": 1},
			PsiThresholds: map[string]float64{"cpu_avg10_micro_pct": 0, "memory_avg10_micro_pct": 0, "io_avg10_micro_pct": 0, "max_age_ms": 0}, TierHysteresis: 0, Preemption: false,
		}},
		{domain.KindSource, domain.Source{Envelope: env(sourceID), TrustTier: "trusted", SecretRef: secretID, CronPriorityCap: 100, LabelMapping: map[string]string{}}},
		{domain.KindTenantQuota, domain.TenantQuota{Envelope: env(newID(domain.KindTenantQuota)), TenantID: "m4-integration", MaxConcurrentJobs: 4, MaxQueuedJobs: 4, MaxBurstSpendUSD24h: 0, MaxAPIRPS: 100, MaxActiveWSStreams: 4}},
	}
	for _, doc := range docs {
		raw, err := json.Marshal(doc.v)
		if err != nil {
			t.Fatal(err)
		}
		if err := entities.Create(context.Background(), doc.kind, raw); err != nil {
			t.Fatalf("seed %s: %v", doc.kind, err)
		}
	}
	sysRaw, _, err := entities.Load(context.Background(), domain.KindSystem, systemID)
	if err != nil {
		t.Fatal(err)
	}
	var system domain.System
	if err := json.Unmarshal(sysRaw, &system); err != nil {
		t.Fatal(err)
	}
	if err := entities.SyncPoolSystem(context.Background(), system, system.Revision); err != nil {
		t.Fatalf("project system: %v", err)
	}
	return poolID, systemID, profileID, sourceID
}

func workflowConcurrencyJobPayload(t *testing.T, poolID, sourceID, profileID, key, group string, cancelInProgress bool) string {
	t.Helper()
	now := time.Now().UTC()
	sha := strings.Repeat("a", 40)
	digest := "sha256:" + strings.Repeat("b", 64)
	job := domain.Job{
		TenantID: "m4-integration", PoolID: poolID, SourceID: sourceID, ProfileID: profileID,
		Priority: 1, TrustTier: "trusted", HandoffMode: domain.HandoffJITEphemeral,
		EstimatedUnits: 1, IdempotencyKey: key,
		Impact: &domain.JobImpact{
			WorkloadID: "workflow-concurrency:test", WorkloadVersion: "1", Repo: "GroepOnline/cloudflare", RepositoryID: 1001,
			HeadSHA: sha, TreeSHA: sha, Command: "npm test", LockfileDigest: digest,
			Platform: "linux/amd64", PolicyDigest: digest, ScanFreshnessSec: 300, ScannedAt: now,
			DependencyClosure: []domain.ImpactDependency{{Name: "node", Digest: digest}},
			SourceEvent: &domain.ImpactSourceEvent{
				EventType: "push", Ref: "refs/heads/main", WorkflowPath: ".github/workflows/ci.yml", WorkflowJobID: "test",
				WorkflowBlobSHA: sha, TriggerEvents: []string{"push"}, ExecutionSemantics: "EXACT_SOURCE_EVENT",
				SelectorState: "STATIC", Selectors: []domain.ImpactWorkflowSelector{{Labels: []string{"m4"}}}, TargetUntrustedEphemeral: true,
				Concurrency:  &domain.ImpactWorkflowConcurrency{Group: group, CancelInProgress: cancelInProgress},
				Capabilities: &domain.ImpactWorkflowCapabilities{WritePermissions: []string{}, PermissionResolution: "JOB_EXPLICIT", SecretReferences: []string{}},
				FindingCodes: []string{}, ClassificationMode: domain.ImpactWorkflowClassificationMode,
				ClassificationSchemaVersion: domain.ImpactWorkflowClassificationSchemaVersion, ClassificationObservedAt: now,
			},
		},
	}
	admission := map[string]any{
		"tenant_id": job.TenantID, "pool_id": job.PoolID, "source_id": job.SourceID, "profile_id": job.ProfileID,
		"priority": job.Priority, "trust_tier": job.TrustTier, "handoff_mode": job.HandoffMode,
		"estimated_units": job.EstimatedUnits, "idempotency_key": job.IdempotencyKey, "impact": job.Impact,
	}
	raw, err := json.Marshal(admission)
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}

func TestControlWorkflowConcurrencyEndToEnd(t *testing.T) {
	valkeyAddr := startValkey(t)
	jwks, key, _ := startJWKS(t)
	poolID, _, profileID, sourceID := seedJobConcurrencyRuntimeEntities(t, valkeyAddr)
	base := startControl(t, valkeyAddr, jwks.URL, jwks.URL+"/jwks.json", "")
	operator := controlToken(t, key, jwks.URL, "control:read control:write")
	group := "end-to-end workflow concurrency"
	createJob := func(name string, cancel bool) string {
		t.Helper()
		payload := workflowConcurrencyJobPayload(t, poolID, sourceID, profileID, "job-"+name, group, cancel)
		status, body, _ := request(t, http.MethodPost, base+"/v1/control/jobs", operator, payload, http.Header{"Idempotency-Key": {"create-" + name}})
		if status != http.StatusCreated {
			t.Fatalf("create %s status=%d body=%s", name, status, body)
		}
		var created struct {
			ID string `json:"id"`
		}
		if err := json.Unmarshal(body, &created); err != nil || created.ID == "" {
			t.Fatalf("decode %s err=%v body=%s", name, err, body)
		}
		return created.ID
	}

	client := redis.NewClient(jobConcurrencyRedisOptions(valkeyAddr))
	defer func() { _ = client.Close() }()
	// A fresh environment has no pre-identity occupancy, so the exact-id
	// cutover is drained by definition.
	activateJobConcurrencyIdentityCutover(t, client)
	entities, err := redisstore.NewEntityStore(redisstore.NewStandalonePin(client), jobConcurrencyClock{}, redisstore.Pin{})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	firstID := createJob("first", false)
	firstAttemptID := domain.DeterministicEntityID(domain.KindAttempt, "dispatch", "attempt", firstID)
	if _, _, err := entities.Load(ctx, domain.KindAttempt, firstAttemptID); err != nil {
		t.Fatalf("first holder did not dispatch exact attempt: %v", err)
	}
	state, err := entities.LoadJobConcurrencyState(ctx, 1001, group)
	if err != nil || state.Holder != firstID || len(state.Pending) != 0 {
		t.Fatalf("first occupancy=%+v err=%v", state, err)
	}

	secondID := createJob("second", false)
	secondAttemptID := domain.DeterministicEntityID(domain.KindAttempt, "dispatch", "attempt", secondID)
	if _, _, err := entities.Load(ctx, domain.KindAttempt, secondAttemptID); !errors.Is(err, redisstore.ErrNotFound) {
		t.Fatalf("pending second attempt err=%v, want not found", err)
	}
	state, err = entities.LoadJobConcurrencyState(ctx, 1001, group)
	if err != nil || state.Holder != firstID || len(state.Pending) != 1 || state.Pending[0].ID != secondID {
		t.Fatalf("second occupancy=%+v err=%v", state, err)
	}

	thirdID := createJob("third", true)
	for _, id := range []string{firstID, secondID} {
		raw, _, err := entities.Load(ctx, domain.KindJob, id)
		if err != nil {
			t.Fatal(err)
		}
		var job struct {
			State string `json:"state"`
		}
		if err := json.Unmarshal(raw, &job); err != nil {
			t.Fatal(err)
		}
		if job.State != string(domain.JobCancelled) {
			t.Fatalf("occupant %s state=%q, want cancelled", id, job.State)
		}
	}
	thirdAttemptID := domain.DeterministicEntityID(domain.KindAttempt, "dispatch", "attempt", thirdID)
	deadline := harness.TestDeadline(12 * time.Second)
	for {
		_, _, err := entities.Load(ctx, domain.KindAttempt, thirdAttemptID)
		if err == nil {
			break
		}
		if !errors.Is(err, redisstore.ErrNotFound) {
			t.Fatalf("third attempt load: %v", err)
		}
		if time.Now().After(deadline) {
			state, stateErr := entities.LoadJobConcurrencyState(ctx, 1001, group)
			t.Fatalf("replacement was not promoted and dispatched; state=%+v stateErr=%v attemptErr=%v", state, stateErr, err)
		}
		time.Sleep(25 * time.Millisecond)
	}
	state, err = entities.LoadJobConcurrencyState(ctx, 1001, group)
	if err != nil || state.Holder != thirdID || len(state.Pending) != 0 {
		t.Fatalf("post-reconcile occupancy=%+v err=%v, want replacement holder", state, err)
	}
}

// activateJobConcurrencyIdentityCutover marks the drained exact-repository-id
// occupancy cutover. Dispatch stays closed until the marker exists, so an
// environment without pre-identity occupancy has to activate it explicitly.
