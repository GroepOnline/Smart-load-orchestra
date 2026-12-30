//go:build integration

package integration

import (
	"crypto/rand"
	"encoding/json"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/bootstrap"
	"github.com/GroepOnline/Smart-load-orchestra/internal/control"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

func newClusterJobDepsService(t *testing.T) (*control.Service, *redisstore.EntityStore, *domain.ULIDGenerator) {
	t.Helper()
	cluster := sharedA14Cluster.Start(t)
	controlClient := a14Client(t, cluster, "acl_control", cluster.Password(t, "acl_control"))
	clock := &integrationClock{now: time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)}
	writePin := a14Pin()

	entities, err := redisstore.NewEntityStore(redisstore.NewClusterPin(controlClient), clock, writePin)
	if err != nil {
		t.Fatal(err)
	}
	leases, err := redisstore.NewExclusiveLeaseStore(redisstore.NewClusterPin(controlClient), clock, writePin)
	if err != nil {
		t.Fatal(err)
	}
	outbox, err := redisstore.NewOutboxStore(redisstore.NewClusterPin(controlClient), clock, 16, writePin)
	if err != nil {
		t.Fatal(err)
	}
	idem, err := redisstore.NewIdempotencyStore(redisstore.NewClusterPin(controlClient), clock, writePin)
	if err != nil {
		t.Fatal(err)
	}
	attempts := a14Store(t, controlClient, clock)
	ids, err := domain.NewULIDGenerator(clock, rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	validator, err := bootstrap.CompileSchemas("../../schemas")
	if err != nil {
		t.Fatal(err)
	}
	svc, err := control.NewService(control.Config{
		Planes:                     []string{domain.Control},
		SchemaCount:                20,
		IdemInflightTTL:            30 * time.Second,
		IdemDoneTTL:                10 * time.Second,
		MutationJournalTTL:         time.Minute,
		DefaultPageLimit:           20,
		MaxPageLimit:               100,
		EventShardCount:            16,
		DefaultDispatchMode:        domain.DispatchLive,
		DefaultDedupePolicy:        domain.DedupeNone,
		JobCancellationMaxAttempts: 3,
		ApprovalPolicy:             control.ApprovalPolicy{ReviewerScopes: []string{"control:approve"}},
		ILBPolicy: ilb.PolicyConfig{
			EWMADecay: 0.85, PeakDecay: 0.95, UCB1Mu: 0.5, DiscountGamma: 0.95,
			Weights:        ilb.Weights{Fit: 1, Load: 1, Pressure: 1, Latency: 1, Health: 1, Cost: 1},
			MaxErrorStreak: 3, FitSaturation: 2, MinEstimatedUnits: 1,
		},
	}, control.Dependencies{
		Entities: entities, Aux: entities, Leases: leases, Outbox: outbox,
		Idempotency: idem, Validator: validator, Clock: clock, IDs: ids,
		Attempts: attempts, AttemptPin: writePin,
	})
	if err != nil {
		t.Fatal(err)
	}
	return svc, entities, ids
}

func TestValkeyClusterJobDependenciesLuaAndReconcile(t *testing.T) {
	ctx := t.Context()
	svc, entities, ids := newClusterJobDepsService(t)

	// 1. Direct embedded Lua execution on Valkey Cluster with WAITAOF pin and acl_control.
	upID, err := ids.NewEntityID(domain.KindJob)
	if err != nil {
		t.Fatal(err)
	}
	childID, err := ids.NewEntityID(domain.KindJob)
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{upID, childID} {
		raw, err := json.Marshal(map[string]any{"id": id, "tenant_id": "t-cluster-deps", "state": "queued"})
		if err != nil {
			t.Fatal(err)
		}
		if err := entities.Create(ctx, domain.KindJob, raw); err != nil {
			t.Fatalf("create raw job %s: %v", id, err)
		}
	}
	if err := entities.RegisterJobDependencies(ctx, childID, []string{upID}); err != nil {
		requireNoCrossSlot(t, err)
		t.Fatalf("RegisterJobDependencies on cluster: %v", err)
	}
	waiting, _, err := entities.ScanWaitingDependentJobIDs(ctx, "", 50)
	if err != nil || len(waiting) == 0 {
		t.Fatalf("ScanWaitingDependentJobIDs = (%v, %v), want %s present", waiting, err, childID)
	}
	down, _, err := entities.ListDependentJobIDs(ctx, upID, "", 10)
	if err != nil || len(down) != 1 || down[0] != childID {
		t.Fatalf("ListDependentJobIDs = (%v, %v), want [%s]", down, err, childID)
	}
	pruned, err := entities.PruneWaitingDependentJob(ctx, childID, []string{upID}, false)
	if err != nil || pruned {
		t.Fatalf("non-forced prune of queued job = (%v, %v), want (false, nil)", pruned, err)
	}
	pruned, err = entities.PruneWaitingDependentJob(ctx, childID, []string{upID}, true)
	if err != nil || !pruned {
		t.Fatalf("forced prune on cluster = (%v, %v), want (true, nil)", pruned, err)
	}
	down, _, err = entities.ListDependentJobIDs(ctx, upID, "", 10)
	if err != nil || len(down) != 0 {
		t.Fatalf("ListDependentJobIDs after prune = (%v, %v), want empty", down, err)
	}

	// 2. End-to-end control.Service ReconcileJobDependencies failure propagation on Valkey Cluster.
	if _, _, err := svc.GetPlatformPolicy(ctx); err != nil {
		polID, err := ids.NewEntityID(domain.KindPlatformPolicy)
		if err != nil {
			t.Fatal(err)
		}
		now := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)
		rawPol, err := json.Marshal(domain.PlatformPolicy{
			ID: polID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now,
			HeartbeatIntervalMs: 5000, AcceptTTLMs: 20000, RunningLeaseTTLMs: 45000,
			ReaperIntervalMs: 5000, FailoverBudgetMs: 15000, SelfFenceMarginMs: 5000,
			OfflineLogBufferBytes: 1048576, NodeJWTMaxTTLSec: 600, RunnerImageMaxAgeDays: 63,
			Limits:           []domain.Limit{{Name: "burst_body", Value: 104857600, Unit: "bytes"}},
			ControlEndpoints: []string{"https://exec-control.chefgroep.online"},
			DispatchMode:     domain.DispatchLive, DedupePolicy: domain.DedupeNone,
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := entities.Create(ctx, domain.KindPlatformPolicy, rawPol); err != nil {
			t.Fatalf("seed PlatformPolicy: %v", err)
		}
	}
	pool, _, err := svc.CreatePool(ctx, control.MutateOptions{IdempotencyKey: "cluster-deps-pool"}, domain.Pool{
		Name: "cluster-deps-pool", Tiers: []domain.PoolTier{{Tier: 1, Placement: domain.PlacementSpread}},
	})
	if err != nil {
		t.Fatalf("CreatePool: %v", err)
	}
	sec, _, err := svc.CreateSecretRef(ctx, control.MutateOptions{IdempotencyKey: "cluster-deps-sec"}, domain.SecretRef{
		Provider: domain.SecretEnv, ExternalURI: "env://CLUSTER_DEPS_SRC", RotationVersion: 1, AllowedBindings: []string{"src"},
	})
	if err != nil {
		t.Fatalf("CreateSecretRef: %v", err)
	}
	prf, _, err := svc.CreateExecutionProfile(ctx, control.MutateOptions{IdempotencyKey: "cluster-deps-prf"}, domain.ExecutionProfile{
		PreferredIsolationOrder: []string{"moby-rootless"},
		SpecsByIsolation:        map[string]map[string]any{"moby-rootless": {}},
		DefaultResources:        domain.Resources{CPUMillis: 500, MemoryBytes: 512},
		TimeoutSec:              60, CachePolicy: "none", AllowedSecretRefs: []string{},
	})
	if err != nil {
		t.Fatalf("CreateExecutionProfile: %v", err)
	}
	src, _, err := svc.CreateSource(ctx, control.MutateOptions{IdempotencyKey: "cluster-deps-src"}, domain.Source{
		TrustTier: "trusted", SecretRef: sec.ID, CronPriorityCap: 5, LabelMapping: map[string]string{},
	})
	if err != nil {
		t.Fatalf("CreateSource: %v", err)
	}

	adtID, err := ids.NewEntityID(domain.KindAdapterType)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)
	rawAdt, _ := json.Marshal(domain.AdapterType{
		ID: adtID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now,
		Name: domain.AdapterNodeDaemon, ConfigSchema: map[string]any{},
	})
	if err := entities.Create(ctx, domain.KindAdapterType, rawAdt); err != nil {
		t.Fatalf("seed AdapterType: %v", err)
	}
	prcID, err := ids.NewEntityID(domain.KindRateCard)
	if err != nil {
		t.Fatal(err)
	}
	rawPrc, _ := json.Marshal(domain.RateCard{
		ID: prcID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now,
		Unit: domain.UnitCredits, UnitMultiplier: 1.5, FreeAllowance: 10, Source: domain.RateCardManual, EffectiveAt: now,
	})
	if err := entities.Create(ctx, domain.KindRateCard, rawPrc); err != nil {
		t.Fatalf("seed RateCard: %v", err)
	}
	if _, _, err := svc.CreateSystem(ctx, control.MutateOptions{IdempotencyKey: "cluster-deps-sys"}, domain.System{
		AdapterTypeID: adtID, PoolID: pool.ID, Tier: 1,
		Resources:          domain.Resources{CPUMillis: 4000, MemoryBytes: 4096},
		SupportedIsolation: []string{"moby-rootless"},
		HandoffModes:       []domain.HandoffMode{domain.HandoffJITEphemeral},
		Capabilities:       []string{"linux"}, Labels: []string{"amd64"},
		TrustPolicy: "trusted", RateCardRef: &prcID, MaxConcurrency: 4, Status: domain.SystemOnline,
	}); err != nil {
		t.Fatalf("CreateSystem: %v", err)
	}

	mkJob := func(idem string, deps []domain.JobDependency) domain.Job {
		return domain.Job{
			TenantID: "t-cluster-deps", PoolID: pool.ID, SourceID: src.ID, ProfileID: prf.ID,
			TrustTier: "trusted", HandoffMode: domain.HandoffJITEphemeral,
			EstimatedUnits: 1, IdempotencyKey: idem, DependsOn: deps,
		}
	}
	upstream, _, err := svc.CreateJob(ctx, control.MutateOptions{IdempotencyKey: "cluster-deps-up", TenantID: "t-cluster-deps"}, mkJob("cluster-deps-up", nil))
	if err != nil {
		t.Fatalf("CreateJob upstream: %v", err)
	}
	dependent, _, err := svc.CreateJob(ctx, control.MutateOptions{IdempotencyKey: "cluster-deps-child", TenantID: "t-cluster-deps"},
		mkJob("cluster-deps-child", []domain.JobDependency{{JobID: upstream.ID}}))
	if err != nil {
		t.Fatalf("CreateJob dependent: %v", err)
	}
	if _, _, err := svc.CancelJob(ctx, control.MutateOptions{IdempotencyKey: "cluster-deps-cancel-up", TenantID: "t-cluster-deps"}, upstream.ID); err != nil {
		t.Fatalf("CancelJob upstream: %v", err)
	}
	processed, err := svc.ReconcileJobDependencies(ctx, 20)
	if err != nil || processed < 1 {
		t.Fatalf("ReconcileJobDependencies = (%d, %v), want >= 1, nil", processed, err)
	}
	gotDep, _, err := svc.GetJob(ctx, dependent.ID)
	if err != nil || gotDep.State != domain.JobCancelled {
		t.Fatalf("dependent state after upstream cancel = (%q, %v), want cancelled", gotDep.State, err)
	}
	downAfter, _, err := entities.ListDependentJobIDs(ctx, upstream.ID, "", 10)
	if err != nil || len(downAfter) != 0 {
		t.Fatalf("reverse index after reconcile cancel = (%v, %v), want empty", downAfter, err)
	}
	assertClusterWaitingAndLineageAfterReconcile(t, entities, upstream.ID, dependent.ID)
}

func assertClusterWaitingAndLineageAfterReconcile(t *testing.T, entities *redisstore.EntityStore, upstreamID, dependentID string) {
	t.Helper()
	ctx := t.Context()
	waitingAfter, _, err := entities.ScanWaitingDependentJobIDs(ctx, "", 10)
	if err != nil || len(waitingAfter) != 0 {
		t.Fatalf("waiting index after reconcile cancel = (%v, %v), want empty", waitingAfter, err)
	}
	lineageAfter, _, err := entities.ListJobDependencyLineage(ctx, upstreamID, "", 10)
	if err != nil || len(lineageAfter) != 1 || lineageAfter[0] != dependentID {
		t.Fatalf("lineage index after reconcile cancel = (%v, %v), want [%s]", lineageAfter, err, dependentID)
	}
}
