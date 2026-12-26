package redisstore_test

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/control"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

type jobIndexE2EEnv struct {
	svc      *control.Service
	entities *redisstore.EntityStore
	client   *redis.Client
	cmds     *atomic.Int64
	clock    fixedClock
	pool     domain.Pool
	profile  domain.ExecutionProfile
	source   domain.Source
}

type controlServiceE2EOptions struct {
	clock        fixedClock
	wPin         redisstore.Pin
	entities     *redisstore.EntityStore
	leases       *redisstore.ExclusiveLeaseStore
	outbox       *redisstore.OutboxStore
	idem         *redisstore.IdempotencyStore
	ids          *domain.ULIDGenerator
	attemptStore *redisstore.Store
	dispatchMode domain.DispatchMode
	dedupePolicy domain.DedupePolicy
}

func newControlServiceForE2E(tb testing.TB, opts controlServiceE2EOptions) (*control.Service, error) {
	tb.Helper()
	return control.NewService(control.Config{
		Planes:                     []string{domain.Control},
		SchemaCount:                20,
		IdemInflightTTL:            30 * time.Second,
		IdemDoneTTL:                24 * time.Hour,
		MutationJournalTTL:         48 * time.Hour,
		DefaultPageLimit:           20,
		MaxPageLimit:               100,
		EventShardCount:            16,
		DefaultDispatchMode:        opts.dispatchMode,
		DefaultDedupePolicy:        opts.dedupePolicy,
		JobCancellationMaxAttempts: 3,
		ApprovalPolicy:             control.ApprovalPolicy{ReviewerScopes: []string{"control:approve"}},
		ILBPolicy: ilb.PolicyConfig{
			EWMADecay: 0.85, PeakDecay: 0.95, UCB1Mu: 0.5, DiscountGamma: 0.95,
			Weights:        ilb.Weights{Fit: 1, Load: 1, Pressure: 1, Latency: 1, Health: 1, Cost: 1},
			MaxErrorStreak: 3, FitSaturation: 2, MinEstimatedUnits: 1,
		},
	}, control.Dependencies{
		Entities:    opts.entities,
		Aux:         opts.entities,
		Leases:      opts.leases,
		Outbox:      opts.outbox,
		Idempotency: opts.idem,
		Validator:   newRealValidatorTB(tb),
		Clock:       opts.clock,
		IDs:         opts.ids,
		Attempts:    opts.attemptStore,
		AttemptPin:  opts.wPin,
	})
}

func setupJobIndexE2E(tb testing.TB) *jobIndexE2EEnv {
	tb.Helper()
	addr, cmds := redisstore.TrackFakeServerCommandsForTest(tb)
	client := redis.NewClient(&redis.Options{Addr: addr})
	tb.Cleanup(func() { _ = client.Close() })

	pin := redisstore.NewStandalonePin(client)
	clock := fixedClock{t: time.Date(2026, 11, 27, 15, 0, 0, 0, time.UTC)}
	wPin := redisstore.Pin{Local: 1, Timeout: time.Second}

	entities, err := redisstore.NewEntityStore(pin, clock, wPin)
	if err != nil {
		tb.Fatal(err)
	}
	leases, err := redisstore.NewExclusiveLeaseStore(pin, clock, wPin)
	if err != nil {
		tb.Fatal(err)
	}
	outbox, err := redisstore.NewOutboxStore(pin, clock, 16, wPin)
	if err != nil {
		tb.Fatal(err)
	}
	idem, err := redisstore.NewIdempotencyStore(pin, clock, wPin)
	if err != nil {
		tb.Fatal(err)
	}
	ids, err := domain.NewULIDGenerator(clock, rand.Reader)
	if err != nil {
		tb.Fatal(err)
	}
	attemptStore, err := redisstore.NewStore(pin, clock)
	if err != nil {
		tb.Fatal(err)
	}

	svc, err := newControlServiceForE2E(tb, controlServiceE2EOptions{
		clock:        clock,
		wPin:         wPin,
		entities:     entities,
		leases:       leases,
		outbox:       outbox,
		idem:         idem,
		ids:          ids,
		attemptStore: attemptStore,
		dispatchMode: domain.DispatchShadow,
		dedupePolicy: domain.DedupeDropIfQueued,
	})
	if err != nil {
		tb.Fatal(err)
	}

	ctx := context.Background()
	if _, err := entities.MigrateLegacyJobConcurrency(ctx, 100); err != nil {
		tb.Fatal(err)
	}

	pool, _, err := svc.CreatePool(ctx, control.MutateOptions{IdempotencyKey: "seed-pool"}, domain.Pool{
		Name:  "scale-pool",
		Tiers: []domain.PoolTier{{Tier: 1, Placement: domain.PlacementSpread}},
	})
	if err != nil {
		tb.Fatal(err)
	}
	sec, _, err := svc.CreateSecretRef(ctx, control.MutateOptions{IdempotencyKey: "seed-sec"}, domain.SecretRef{
		Provider: domain.SecretEnv, ExternalURI: "env://X", RotationVersion: 1, AllowedBindings: []string{"src"},
	})
	if err != nil {
		tb.Fatal(err)
	}
	source, _, err := svc.CreateSource(ctx, control.MutateOptions{IdempotencyKey: "seed-src"}, domain.Source{
		TrustTier: "trusted", SecretRef: sec.ID, CronPriorityCap: 5, LabelMapping: map[string]string{},
	})
	if err != nil {
		tb.Fatal(err)
	}
	profile, _, err := svc.CreateExecutionProfile(ctx, control.MutateOptions{IdempotencyKey: "seed-prf"}, domain.ExecutionProfile{
		PreferredIsolationOrder: []string{"moby-rootless"},
		SpecsByIsolation:        map[string]map[string]any{"moby-rootless": {}},
		DefaultResources:        domain.Resources{CPUMillis: 500, MemoryBytes: 512},
		TimeoutSec:              60, CachePolicy: "none", AllowedSecretRefs: []string{},
	})
	if err != nil {
		tb.Fatal(err)
	}
	now := clock.Now().UTC()
	adtID, err := ids.NewEntityID(domain.KindAdapterType)
	if err != nil {
		tb.Fatal(err)
	}
	adtRaw, err := json.Marshal(domain.AdapterType{Envelope: domain.Envelope{ID: adtID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now}, Name: domain.AdapterNodeDaemon, ConfigSchema: map[string]any{}})
	if err != nil {
		tb.Fatal(err)
	}
	if err := entities.Create(ctx, domain.KindAdapterType, adtRaw); err != nil {
		tb.Fatal(err)
	}
	prcID, err := ids.NewEntityID(domain.KindRateCard)
	if err != nil {
		tb.Fatal(err)
	}
	prcRaw, err := json.Marshal(domain.RateCard{Envelope: domain.Envelope{ID: prcID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now}, Unit: domain.UnitCredits, UnitMultiplier: 1, Source: domain.RateCardManual, EffectiveAt: now})
	if err != nil {
		tb.Fatal(err)
	}
	if err := entities.Create(ctx, domain.KindRateCard, prcRaw); err != nil {
		tb.Fatal(err)
	}
	if _, _, err := svc.CreateSystem(ctx, control.MutateOptions{IdempotencyKey: "seed-sys"}, domain.System{
		AdapterTypeID: adtID, PoolID: pool.ID, Tier: 1,
		Resources:          domain.Resources{CPUMillis: 4000, MemoryBytes: 4096},
		SupportedIsolation: []string{"moby-rootless"}, HandoffModes: []domain.HandoffMode{domain.HandoffJITEphemeral},
		Capabilities: []string{"linux"}, Labels: []string{"amd64"}, TrustPolicy: "trusted", RateCardRef: &prcID,
		MaxConcurrency: 10, Status: domain.SystemOnline,
	}); err != nil {
		tb.Fatal(err)
	}
	policyID, err := ids.NewEntityID(domain.KindPlatformPolicy)
	if err != nil {
		tb.Fatal(err)
	}
	policyRaw, err := json.Marshal(domain.PlatformPolicy{
		Envelope:              domain.Envelope{ID: policyID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		HeartbeatIntervalMs:   5000,
		AcceptTTLMs:           20000,
		RunningLeaseTTLMs:     45000,
		ReaperIntervalMs:      5000,
		FailoverBudgetMs:      15000,
		SelfFenceMarginMs:     5000,
		OfflineLogBufferBytes: 1048576,
		NodeJWTMaxTTLSec:      600,
		RunnerImageMaxAgeDays: 63,
		Limits:                []domain.Limit{{Name: "burst_body", Value: 104857600, Unit: "bytes"}},
		ControlEndpoints:      []string{"https://exec-control.chefgroep.online"},
		DispatchMode:          domain.DispatchShadow,
		DedupePolicy:          domain.DedupeDropIfQueued,
	})
	if err != nil {
		tb.Fatal(err)
	}
	if err := entities.Create(ctx, domain.KindPlatformPolicy, policyRaw); err != nil {
		tb.Fatal(err)
	}

	return &jobIndexE2EEnv{
		svc:      svc,
		entities: entities,
		client:   client,
		cmds:     cmds,
		clock:    clock,
		pool:     pool,
		profile:  profile,
		source:   source,
	}
}

func newRealValidatorTB(tb testing.TB) *realSchemaValidator {
	tb.Helper()
	if t, ok := tb.(*testing.T); ok {
		return newRealValidator(t)
	}
	t := &testing.T{}
	v := newRealValidator(t)
	if t.Failed() {
		tb.Fatal("failed to load schemas for benchmark")
	}
	return v
}

func seedTerminalJobsFast(tb testing.TB, env *jobIndexE2EEnv, count int) {
	tb.Helper()
	ctx := context.Background()
	idxKey, err := redisstore.EntityIndexKey(domain.KindJob)
	if err != nil {
		tb.Fatal(err)
	}
	now := env.clock.Now()
	const chunkSize = 250
	for start := 0; start < count; start += chunkSize {
		end := start + chunkSize
		if end > count {
			end = count
		}
		pipe := env.client.Pipeline()
		for i := start; i < end; i++ {
			id := fmt.Sprintf("job_01J000000000000000%08d", i)
			entKey, err := redisstore.EntitySlotKey(domain.KindJob, id)
			if err != nil {
				tb.Fatal(err)
			}
			job := domain.Job{
				Envelope: domain.Envelope{
					ID:            id,
					SchemaVersion: domain.SchemaV1,
					Revision:      2,
					CreatedAt:     now,
					UpdatedAt:     now,
				},
				TenantID:       "t-scale",
				SourceID:       env.source.ID,
				PoolID:         env.pool.ID,
				ProfileID:      env.profile.ID,
				HandoffMode:    domain.HandoffJITEphemeral,
				Priority:       1,
				TrustTier:      "trusted",
				State:          domain.JobSucceeded,
				IdempotencyKey: fmt.Sprintf("hist-%d", i),
				EstimatedUnits: 1,
			}
			raw, err := json.Marshal(job)
			if err != nil {
				tb.Fatal(err)
			}
			pipe.HSet(ctx, entKey, "rev", "2", "payload", string(raw), "lifecycle", "1")
			pipe.ZAdd(ctx, idxKey, redis.Z{Score: 0, Member: id})
		}
		if _, err := pipe.Exec(ctx); err != nil {
			tb.Fatal(err)
		}
	}
}

func e2ePRConcurrencyJob(env *jobIndexE2EEnv, idemKey string, repoID int64, pullNum int, group string) domain.Job {
	now := env.clock.Now()
	return domain.Job{
		TenantID:       "t-scale",
		SourceID:       env.source.ID,
		PoolID:         env.pool.ID,
		ProfileID:      env.profile.ID,
		HandoffMode:    domain.HandoffJITEphemeral,
		Priority:       10,
		TrustTier:      "trusted",
		State:          domain.JobQueued,
		IdempotencyKey: idemKey,
		EstimatedUnits: 1,
		Impact: &domain.JobImpact{
			WorkloadID:       "org/scale:test",
			WorkloadVersion:  "1",
			Repo:             "org/scale",
			RepositoryID:     repoID,
			HeadSHA:          strings.Repeat("a", 40),
			TreeSHA:          strings.Repeat("b", 40),
			Command:          "go test ./...",
			LockfileDigest:   "sha256:" + strings.Repeat("c", 64),
			Platform:         "linux/amd64",
			PolicyDigest:     "sha256:" + strings.Repeat("d", 64),
			ScanFreshnessSec: 300,
			ScannedAt:        now,
			DependencyClosure: []domain.ImpactDependency{
				{Name: "go", Digest: "sha256:" + strings.Repeat("e", 64)},
			},
			SourceEvent: &domain.ImpactSourceEvent{
				EventType:                   "pull_request",
				Ref:                         "feature",
				PullNumber:                  pullNum,
				WorkflowPath:                ".github/workflows/ci.yml",
				WorkflowJobID:               "test",
				WorkflowBlobSHA:             strings.Repeat("c", 40),
				TriggerEvents:               []string{"pull_request"},
				ExecutionSemantics:          "CANDIDATE_MERGE_EVENT",
				SelectorState:               "STATIC",
				Selectors:                   []domain.ImpactWorkflowSelector{{Labels: []string{"amd64"}}},
				TargetUntrustedEphemeral:    true,
				Capabilities:                &domain.ImpactWorkflowCapabilities{WritePermissions: []string{}, PermissionResolution: "JOB_EXPLICIT", SecretReferences: []string{}},
				FindingCodes:                []string{},
				ClassificationMode:          domain.ImpactWorkflowClassificationMode,
				ClassificationSchemaVersion: domain.ImpactWorkflowClassificationSchemaVersion,
				ClassificationObservedAt:    now,
				Concurrency: &domain.ImpactWorkflowConcurrency{
					Group:            group,
					CancelInProgress: false,
				},
			},
		},
	}
}

func TestJobSecondaryIndexesConstantRPCWith5000TerminalJobs(t *testing.T) {
	env := setupJobIndexE2E(t)
	ctx := context.Background()

	const terminalCount = 5000
	seedTerminalJobsFast(t, env, terminalCount)

	// Confirm historical ListJobs remains completely intact.
	page, err := env.svc.ListJobs(ctx, control.JobListFilter{}, "", 20)
	if err != nil {
		t.Fatal(err)
	}
	if len(page.Items) != 20 || page.NextCursor == "" {
		t.Fatalf("ListJobs broken with terminal history: len=%d, next=%q", len(page.Items), page.NextCursor)
	}

	// Admit active jobs across PR, workflow concurrency, and dedupe paths.
	prJob := e2ePRConcurrencyJob(env, "logical-pr-1", 1001, 7, "scale-group")
	createdPR, _, err := env.svc.CreateJob(ctx, control.MutateOptions{IdempotencyKey: "http-pr-1", TenantID: "t-scale"}, prJob)
	if err != nil {
		t.Fatal(err)
	}
	nonImpactJob := domain.Job{
		TenantID:       "t-scale",
		SourceID:       env.source.ID,
		PoolID:         env.pool.ID,
		ProfileID:      env.profile.ID,
		HandoffMode:    domain.HandoffJITEphemeral,
		Priority:       10,
		TrustTier:      "trusted",
		State:          domain.JobQueued,
		IdempotencyKey: "logical-non-impact-1",
		EstimatedUnits: 1,
	}
	createdNonImpact, _, err := env.svc.CreateJob(ctx, control.MutateOptions{IdempotencyKey: "http-non-impact-1", TenantID: "t-scale"}, nonImpactJob)
	if err != nil {
		t.Fatal(err)
	}

	// 1. ReconcileWorkflowConcurrency: O(active groups), NOT O(5000).
	before := env.cmds.Load()
	_, err = env.svc.ReconcileWorkflowConcurrency(ctx, 10)
	reconcileRPCs := env.cmds.Load() - before
	if err != nil {
		t.Fatal(err)
	}
	if reconcileRPCs > 40 {
		t.Fatalf("ReconcileWorkflowConcurrency issued %d Valkey RPCs with %d terminal jobs, expected O(active) <= 40", reconcileRPCs, terminalCount)
	}

	// 2. CreateJob dedupe (DedupeDropIfQueued, non-impact): O(matching dedupe entries).
	before = env.cmds.Load()
	dupResult, _, err := env.svc.CreateJob(ctx, control.MutateOptions{IdempotencyKey: "http-non-impact-dup", TenantID: "t-scale"}, nonImpactJob)
	dedupeRPCs := env.cmds.Load() - before
	if err != nil {
		t.Fatal(err)
	}
	if dupResult.ID != createdNonImpact.ID {
		t.Fatalf("dedupe drop returned %s, want %s", dupResult.ID, createdNonImpact.ID)
	}
	if dedupeRPCs > 40 {
		t.Fatalf("CreateJob dedupe issued %d Valkey RPCs with %d terminal jobs, expected O(active) <= 40", dedupeRPCs, terminalCount)
	}

	// 3. Dry-run admission (countTenantJobs via LoadTenantJobCounts): O(1).
	dryJob := nonImpactJob
	dryJob.IdempotencyKey = "logical-dry-run-unique"
	before = env.cmds.Load()
	if _, _, err := env.svc.CreateJob(ctx, control.MutateOptions{IdempotencyKey: "http-dry-run-1", TenantID: "t-scale", DryRun: true}, dryJob); err != nil {
		t.Fatal(err)
	}
	dryRunRPCs := env.cmds.Load() - before
	if dryRunRPCs > 40 {
		t.Fatalf("DryRun CreateJob issued %d Valkey RPCs with %d terminal jobs, expected O(1) <= 40", dryRunRPCs, terminalCount)
	}

	// 4. CancelPullRequestJobsMutation: O(matching active PR jobs).
	before = env.cmds.Load()
	report, err := env.svc.CancelPullRequestJobsMutation(ctx, control.MutateOptions{IdempotencyKey: "http-cancel-pr-7", TenantID: "t-scale"}, 1001, 7)
	cancelRPCs := env.cmds.Load() - before
	if err != nil {
		t.Fatal(err)
	}
	if report.Scanned != 1 || report.Matched != 1 || report.Cancelled != 1 || len(report.JobIDs) != 1 || report.JobIDs[0] != createdPR.ID {
		t.Fatalf("unexpected PR cancellation report: %+v", report)
	}
	if cancelRPCs > 50 {
		t.Fatalf("CancelPullRequestJobsMutation issued %d Valkey RPCs with %d terminal jobs, expected O(active) <= 50", cancelRPCs, terminalCount)
	}

	// 5. Lazy stale-entry pruning on read for all 3 indexes.
	staleConcMember, _ := redisstore.JobConcurrencyQueuedMember(1001, "stale-group")
	if err := env.client.ZAdd(ctx, redisstore.JobConcurrencyQueuedIndexKey(), redis.Z{Score: 0, Member: staleConcMember}).Err(); err != nil {
		t.Fatal(err)
	}
	if _, err := env.svc.ReconcileWorkflowConcurrency(ctx, 10); err != nil {
		t.Fatal(err)
	}
	if groups, _, err := env.entities.ScanQueuedJobConcurrencyGroups(ctx, "", 10); err != nil || len(groups) != 0 {
		t.Fatalf("stale concurrency group was not lazily pruned: %+v, err=%v", groups, err)
	}

	prKey, _ := redisstore.JobPullRequestIndexKey(1001, 99)
	if err := env.client.ZAdd(ctx, prKey, redis.Z{Score: 0, Member: "job_01J00000000000000000009999"}).Err(); err != nil {
		t.Fatal(err)
	}
	if _, err := env.svc.CancelPullRequestJobs(ctx, 1001, 99); err != nil {
		t.Fatal(err)
	}
	if ids, _, err := env.entities.ListPullRequestJobIDs(ctx, 1001, 99, "", 10); err != nil || len(ids) != 0 {
		t.Fatalf("stale PR job ID was not lazily pruned: %+v, err=%v", ids, err)
	}

	dedupeKey, _ := redisstore.JobDedupeIdempotencyIndexKey("t-scale", "logical-stale-dedupe")
	if err := env.client.ZAdd(ctx, dedupeKey, redis.Z{Score: 0, Member: "job_01J00000000000000000009998"}).Err(); err != nil {
		t.Fatal(err)
	}
	staleDedupeCandidate := nonImpactJob
	staleDedupeCandidate.IdempotencyKey = "logical-stale-dedupe"
	if _, _, err := env.svc.CreateJob(ctx, control.MutateOptions{IdempotencyKey: "http-stale-dedupe-dry", TenantID: "t-scale", DryRun: true}, staleDedupeCandidate); err != nil {
		t.Fatal(err)
	}
	if ids, _, err := env.entities.ListJobDedupeIDs(ctx, "t-scale", "", "logical-stale-dedupe", false, "", 10); err != nil || len(ids) != 1 || ids[0] != "job_01J00000000000000000009998" {
		t.Fatalf("dry run changed the stale dedupe index: %+v, err=%v", ids, err)
	}
	if _, _, err := env.svc.CreateJob(ctx, control.MutateOptions{IdempotencyKey: "http-stale-dedupe-real", TenantID: "t-scale"}, staleDedupeCandidate); err != nil {
		t.Fatal(err)
	}
	if scoreErr := env.client.ZScore(ctx, dedupeKey, "job_01J00000000000000000009998").Err(); scoreErr != redis.Nil {
		t.Fatalf("stale dedupe job ID survived real admission: %v", scoreErr)
	}

}

func BenchmarkReconcileWorkflowConcurrency_10kTerminalJobs(b *testing.B) {
	env := setupJobIndexE2E(b)
	ctx := context.Background()
	seedTerminalJobsFast(b, env, 10000)

	b.ResetTimer()
	startCmds := env.cmds.Load()
	for i := 0; i < b.N; i++ {
		if _, err := env.svc.ReconcileWorkflowConcurrency(ctx, 10); err != nil {
			b.Fatal(err)
		}
	}
	totalCmds := env.cmds.Load() - startCmds
	b.ReportMetric(float64(totalCmds)/float64(b.N), "rpcs/op")
}

func BenchmarkCancelPullRequestJobs_10kTerminalJobs(b *testing.B) {
	env := setupJobIndexE2E(b)
	ctx := context.Background()
	seedTerminalJobsFast(b, env, 10000)

	b.ResetTimer()
	startCmds := env.cmds.Load()
	for i := 0; i < b.N; i++ {
		if _, err := env.svc.CancelPullRequestJobs(ctx, 1001, 77); err != nil {
			b.Fatal(err)
		}
	}
	totalCmds := env.cmds.Load() - startCmds
	b.ReportMetric(float64(totalCmds)/float64(b.N), "rpcs/op")
}

func seedPullRequestCancellationBenchJobs(tb testing.TB, env *jobIndexE2EEnv, repoID, pullNum int64, activeCount, staleCount, iter int) {
	tb.Helper()
	ctx := context.Background()
	idxKey, err := redisstore.EntityIndexKey(domain.KindJob)
	if err != nil {
		tb.Fatal(err)
	}
	prKey, err := redisstore.JobPullRequestIndexKey(repoID, pullNum)
	if err != nil {
		tb.Fatal(err)
	}
	now := env.clock.Now().UTC()
	pipe := env.client.Pipeline()
	for i := 0; i < activeCount; i++ {
		id := fmt.Sprintf("job_01J0000000000000%04dA%05d", iter%10000, i)
		entKey, err := redisstore.EntitySlotKey(domain.KindJob, id)
		if err != nil {
			tb.Fatal(err)
		}
		job := e2ePRConcurrencyJob(env, fmt.Sprintf("bench-pr-active-%d-%d", iter, i), repoID, int(pullNum), "")
		job.Envelope = domain.Envelope{
			ID:            id,
			SchemaVersion: domain.SchemaV1,
			Revision:      1,
			CreatedAt:     now,
			UpdatedAt:     now,
		}
		job.State = domain.JobQueued
		job.Impact.SourceEvent.Concurrency = nil
		raw, err := json.Marshal(job)
		if err != nil {
			tb.Fatal(err)
		}
		pipe.HSet(ctx, entKey, "rev", "1", "payload", string(raw), "lifecycle", "0")
		pipe.ZAdd(ctx, idxKey, redis.Z{Score: 0, Member: id})
		pipe.ZAdd(ctx, prKey, redis.Z{Score: 0, Member: id})
	}
	for i := 0; i < staleCount; i++ {
		id := fmt.Sprintf("job_01J0000000000000%04dS%05d", iter%10000, i)
		if i%2 == 0 {
			entKey, err := redisstore.EntitySlotKey(domain.KindJob, id)
			if err != nil {
				tb.Fatal(err)
			}
			job := e2ePRConcurrencyJob(env, fmt.Sprintf("bench-pr-stale-%d-%d", iter, i), repoID, int(pullNum), "")
			job.Envelope = domain.Envelope{
				ID:            id,
				SchemaVersion: domain.SchemaV1,
				Revision:      2,
				CreatedAt:     now,
				UpdatedAt:     now,
			}
			job.State = domain.JobSucceeded
			job.Impact.SourceEvent.Concurrency = nil
			raw, err := json.Marshal(job)
			if err != nil {
				tb.Fatal(err)
			}
			pipe.HSet(ctx, entKey, "rev", "2", "payload", string(raw), "lifecycle", "1")
			pipe.ZAdd(ctx, idxKey, redis.Z{Score: 0, Member: id})
		}
		pipe.ZAdd(ctx, prKey, redis.Z{Score: 0, Member: id})
	}
	if _, err := pipe.Exec(ctx); err != nil {
		tb.Fatal(err)
	}
}

func BenchmarkCancelPullRequestJobs_100Active100Stale(b *testing.B) {
	env := setupJobIndexE2E(b)
	ctx := context.Background()
	const repoID = int64(1001)

	var totalCmds int64
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		pullNum := int64(100 + i)
		seedPullRequestCancellationBenchJobs(b, env, repoID, pullNum, 100, 100, i)
		startCmds := env.cmds.Load()
		b.StartTimer()

		report, err := env.svc.CancelPullRequestJobs(ctx, repoID, pullNum)
		if err != nil {
			b.Fatal(err)
		}

		b.StopTimer()
		totalCmds += env.cmds.Load() - startCmds
		if report.Scanned != 200 || report.Matched != 100 || report.Cancelled != 100 {
			b.Fatalf("unexpected report: %+v", report)
		}
	}
	b.ReportMetric(float64(totalCmds)/float64(b.N), "rpcs/op")
}

func BenchmarkCreateJobDedupe_10kTerminalJobs(b *testing.B) {
	env := setupJobIndexE2E(b)
	ctx := context.Background()
	seedTerminalJobsFast(b, env, 10000)

	job := domain.Job{
		TenantID:       "t-scale",
		SourceID:       env.source.ID,
		PoolID:         env.pool.ID,
		ProfileID:      env.profile.ID,
		HandoffMode:    domain.HandoffJITEphemeral,
		Priority:       10,
		TrustTier:      "trusted",
		State:          domain.JobQueued,
		IdempotencyKey: "bench-dedupe-key",
		EstimatedUnits: 1,
	}
	if _, _, err := env.svc.CreateJob(ctx, control.MutateOptions{IdempotencyKey: "bench-dedupe-seed", TenantID: "t-scale"}, job); err != nil {
		b.Fatal(err)
	}

	b.ResetTimer()
	startCmds := env.cmds.Load()
	for i := 0; i < b.N; i++ {
		opts := control.MutateOptions{IdempotencyKey: fmt.Sprintf("bench-dedupe-run-%d", i), TenantID: "t-scale", DryRun: true}
		if _, _, err := env.svc.CreateJob(ctx, opts, job); err != nil {
			b.Fatal(err)
		}
	}
	totalCmds := env.cmds.Load() - startCmds
	b.ReportMetric(float64(totalCmds)/float64(b.N), "rpcs/op")
}

func BenchmarkDryRunAdmissionCount_10kTerminalJobs(b *testing.B) {
	env := setupJobIndexE2E(b)
	ctx := context.Background()
	seedTerminalJobsFast(b, env, 10000)

	job := domain.Job{
		TenantID:       "t-scale",
		SourceID:       env.source.ID,
		PoolID:         env.pool.ID,
		ProfileID:      env.profile.ID,
		HandoffMode:    domain.HandoffJITEphemeral,
		Priority:       10,
		TrustTier:      "trusted",
		State:          domain.JobQueued,
		IdempotencyKey: "bench-dry-unique",
		EstimatedUnits: 1,
	}

	b.ResetTimer()
	startCmds := env.cmds.Load()
	for i := 0; i < b.N; i++ {
		opts := control.MutateOptions{IdempotencyKey: fmt.Sprintf("bench-dry-run-%d", i), TenantID: "t-scale", DryRun: true}
		if _, _, err := env.svc.CreateJob(ctx, opts, job); err != nil {
			b.Fatal(err)
		}
	}
	totalCmds := env.cmds.Load() - startCmds
	b.ReportMetric(float64(totalCmds)/float64(b.N), "rpcs/op")
}
