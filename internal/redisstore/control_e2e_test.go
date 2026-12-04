package redisstore_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/santhosh-tekuri/jsonschema/v6"

	"github.com/GroepOnline/Smart-load-orchestra/internal/control"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

type fixedClock struct{ t time.Time }

func (c fixedClock) Now() time.Time { return c.t }

type realSchemaValidator struct {
	byKind map[domain.EntityKind]*jsonschema.Schema
}

func newRealValidator(t *testing.T) *realSchemaValidator {
	t.Helper()
	paths, err := filepath.Glob("../../schemas/*.schema.json")
	if err != nil {
		t.Fatal(err)
	}
	compiler := jsonschema.NewCompiler()
	compiler.DefaultDraft(jsonschema.Draft2020)
	compiler.AssertFormat()
	byKind := make(map[domain.EntityKind]*jsonschema.Schema, len(paths))
	for _, p := range paths {
		raw, err := os.ReadFile(p)
		if err != nil {
			t.Fatal(err)
		}
		var meta struct {
			ID string `json:"$id"`
		}
		if err := json.Unmarshal(raw, &meta); err != nil {
			t.Fatal(err)
		}
		doc, err := jsonschema.UnmarshalJSON(bytes.NewReader(raw))
		if err != nil {
			t.Fatal(err)
		}
		if err := compiler.AddResource(meta.ID, doc); err != nil {
			t.Fatal(err)
		}
		stem := strings.TrimSuffix(filepath.Base(p), ".schema.json")
		compiled, err := compiler.Compile(meta.ID)
		if err != nil {
			t.Fatal(err)
		}
		byKind[domain.EntityKind(stem)] = compiled
	}
	return &realSchemaValidator{byKind: byKind}
}

func (v *realSchemaValidator) Validate(_ context.Context, kind domain.EntityKind, payload json.RawMessage) error {
	doc, err := jsonschema.UnmarshalJSON(bytes.NewReader(payload))
	if err != nil {
		return err
	}
	return v.byKind[kind].Validate(doc)
}

func seedLivePlatformPolicy(ctx context.Context, t *testing.T, entities *redisstore.EntityStore, ids *domain.ULIDGenerator, clock fixedClock) {
	t.Helper()
	id, err := ids.NewEntityID(domain.KindPlatformPolicy)
	if err != nil {
		t.Fatal(err)
	}
	now := clock.Now().UTC()
	pol := domain.PlatformPolicy{
		Envelope: domain.Envelope{
			ID:            id,
			SchemaVersion: domain.SchemaV1,
			Revision:      1,
			CreatedAt:     now,
			UpdatedAt:     now,
		},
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
		DispatchMode:          domain.DispatchLive,
		DedupePolicy:          domain.DedupeNone,
	}
	raw, err := json.Marshal(pol)
	if err != nil {
		t.Fatal(err)
	}
	if err := entities.Create(ctx, domain.KindPlatformPolicy, raw); err != nil {
		t.Fatal(err)
	}
}

func assertLiveDispatchArtifacts(ctx context.Context, t *testing.T, client *redis.Client, entities *redisstore.EntityStore, attempts *redisstore.Store, wPin redisstore.Pin, poolID, sysID, budID, jobID string) {
	t.Helper()
	has, err := entities.HasPoolJobMeta(ctx, poolID, jobID)
	if err != nil || !has {
		t.Fatalf("Phase 2 job meta missing: has=%v err=%v", has, err)
	}
	traceRaws, _, err := entities.Scan(ctx, domain.KindDecisionTrace, "", 10)
	if err != nil || len(traceRaws) != 1 {
		t.Fatalf("expected 1 DecisionTrace, got %d err=%v", len(traceRaws), err)
	}
	var trace domain.DecisionTrace
	if err := json.Unmarshal(traceRaws[0], &trace); err != nil {
		t.Fatal(err)
	}
	if trace.JobID != jobID || trace.ToSystemID == nil || *trace.ToSystemID != sysID {
		t.Fatalf("unexpected trace: job=%s to=%v want job=%s sys=%s", trace.JobID, trace.ToSystemID, jobID, sysID)
	}
	attRaws, _, err := entities.Scan(ctx, domain.KindAttempt, "", 10)
	if err != nil || len(attRaws) != 1 {
		t.Fatalf("expected 1 Attempt, got %d err=%v", len(attRaws), err)
	}
	var att domain.Attempt
	if err := json.Unmarshal(attRaws[0], &att); err != nil {
		t.Fatal(err)
	}
	if att.JobID != jobID || att.SystemID != sysID || att.State != domain.AttemptOffered {
		t.Fatalf("unexpected attempt: %+v", att)
	}
	budKey, err := redisstore.BudgetKey(budID)
	if err != nil {
		t.Fatal(err)
	}
	reserved, err := client.HGet(ctx, budKey, "reserved").Int64()
	if err != nil || reserved != 3 {
		t.Fatalf("budget reserved=%d err=%v, want 3", reserved, err)
	}
	fence, _, err := attempts.ClaimAttempt(ctx, poolID, sysID, att.ID, 30*time.Second, wPin)
	if err != nil || fence != 1 {
		t.Fatalf("ClaimAttempt fence=%d err=%v, want fence=1 nil", fence, err)
	}
}

func TestControlServiceBackedByRedisStoreEndToEnd(t *testing.T) {
	addr, writes := redisstore.TrackFakeServerWritesForTest(t)
	client := redis.NewClient(&redis.Options{Addr: addr})
	t.Cleanup(func() { _ = client.Close() })

	pin := redisstore.NewStandalonePin(client)
	clock := fixedClock{t: time.Date(2026, 11, 27, 15, 0, 0, 0, time.UTC)}
	wPin := redisstore.Pin{Local: 1, Timeout: time.Second}

	entities, err := redisstore.NewEntityStore(pin, clock, wPin)
	if err != nil {
		t.Fatal(err)
	}
	leases, err := redisstore.NewExclusiveLeaseStore(pin, clock, wPin)
	if err != nil {
		t.Fatal(err)
	}
	outbox, err := redisstore.NewOutboxStore(pin, clock, 16, wPin)
	if err != nil {
		t.Fatal(err)
	}
	idem, err := redisstore.NewIdempotencyStore(pin, clock, wPin)
	if err != nil {
		t.Fatal(err)
	}
	attempts, err := redisstore.NewStore(pin, clock)
	if err != nil {
		t.Fatal(err)
	}
	ids, err := domain.NewULIDGenerator(clock, rand.Reader)
	if err != nil {
		t.Fatal(err)
	}

	svc, err := control.NewService(control.Config{
		Planes:              []string{domain.Control},
		SchemaCount:         20,
		IdemInflightTTL:     30 * time.Second,
		IdemDoneTTL:         24 * time.Hour,
		MutationJournalTTL:  48 * time.Hour,
		DefaultPageLimit:    20,
		MaxPageLimit:        100,
		EventShardCount:     16,
		DefaultDispatchMode: domain.DispatchLive,
		DefaultDedupePolicy: domain.DedupeNone,
		ApprovalPolicy:      control.ApprovalPolicy{ReviewerScopes: []string{"control:approve"}},
		ILBPolicy: ilb.PolicyConfig{
			EWMADecay: 0.2, PeakDecay: 0.1, UCB1Mu: 0.5, DiscountGamma: 0.95,
			Weights:        ilb.Weights{Fit: 1, Load: 1, Pressure: 1, Latency: 1, Health: 1, Cost: 1},
			MaxErrorStreak: 3, FitSaturation: 2, MinEstimatedUnits: 1,
		},
	}, control.Dependencies{
		Entities: entities, Aux: entities, Leases: leases, Outbox: outbox,
		Idempotency: idem, Validator: newRealValidator(t), Clock: clock, IDs: ids,
		Attempts: attempts, AttemptPin: wPin,
	})
	if err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	pool, _, err := svc.CreatePool(ctx, control.MutateOptions{IdempotencyKey: "e2e-p1"}, domain.Pool{
		Name: "e2e-pool", Tiers: []domain.PoolTier{{Tier: 1, Placement: domain.PlacementSpread}},
	})
	if err != nil {
		t.Fatal(err)
	}

	// Dry-run must cause ZERO mutating commands on fakeServer!
	beforeWrites := writes.Load()
	_, _, err = svc.CreateSecretRef(ctx, control.MutateOptions{IdempotencyKey: "e2e-dry-sec", DryRun: true}, domain.SecretRef{
		Provider: domain.SecretEnv, ExternalURI: "env://X", RotationVersion: 1, AllowedBindings: []string{"src"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if gotWrites := writes.Load(); gotWrites != beforeWrites {
		t.Fatalf("dry_run executed %d mutating Redis commands, want 0", gotWrites-beforeWrites)
	}

	seedLivePlatformPolicy(ctx, t, entities, ids, clock)

	// Live job creation writes Phase 2 marker {pool:<pid>}:job:<jid>:meta,
	// dispatches via ILB, reserves budget, and offers the Attempt in Valkey.
	bud, _, err := svc.CreateBudget(ctx, control.MutateOptions{IdempotencyKey: "e2e-bud"}, domain.Budget{
		Unit: domain.UnitCredits, Window: domain.WindowTotal, Limit: 10,
	})
	if err != nil {
		t.Fatal(err)
	}
	adtID, err := ids.NewEntityID(domain.KindAdapterType)
	if err != nil {
		t.Fatal(err)
	}
	sys, _, err := svc.CreateSystem(ctx, control.MutateOptions{IdempotencyKey: "e2e-sys"}, domain.System{
		AdapterTypeID: adtID, PoolID: pool.ID, Tier: 1,
		Resources:          domain.Resources{CPUMillis: 4000, MemoryBytes: 4096},
		SupportedIsolation: []string{"moby-rootless"},
		HandoffModes:       []domain.HandoffMode{domain.HandoffJITEphemeral},
		Capabilities:       []string{"linux"}, Labels: []string{"amd64"},
		TrustPolicy: "trusted", MaxConcurrency: 4, Status: domain.SystemOnline,
		BudgetRef: &bud.ID,
	})
	if err != nil {
		t.Fatal(err)
	}
	sec, _, err := svc.CreateSecretRef(ctx, control.MutateOptions{IdempotencyKey: "e2e-sec"}, domain.SecretRef{
		Provider: domain.SecretEnv, ExternalURI: "env://X", RotationVersion: 1, AllowedBindings: []string{"src"},
	})
	if err != nil {
		t.Fatal(err)
	}
	src, _, err := svc.CreateSource(ctx, control.MutateOptions{IdempotencyKey: "e2e-src"}, domain.Source{
		TrustTier: "trusted", SecretRef: sec.ID, CronPriorityCap: 5, LabelMapping: map[string]string{},
	})
	if err != nil {
		t.Fatal(err)
	}
	prf, _, err := svc.CreateExecutionProfile(ctx, control.MutateOptions{IdempotencyKey: "e2e-prf"}, domain.ExecutionProfile{
		PreferredIsolationOrder: []string{"moby-rootless"},
		SpecsByIsolation:        map[string]map[string]any{"moby-rootless": {}},
		DefaultResources:        domain.Resources{CPUMillis: 500, MemoryBytes: 512},
		TimeoutSec:              60, CachePolicy: "none", AllowedSecretRefs: []string{},
	})
	if err != nil {
		t.Fatal(err)
	}
	job, _, err := svc.CreateJob(ctx, control.MutateOptions{IdempotencyKey: "e2e-job", TenantID: "t1"}, domain.Job{
		TenantID: "t1", PoolID: pool.ID, SourceID: src.ID, ProfileID: prf.ID,
		Priority: 1, TrustTier: "trusted", HandoffMode: domain.HandoffJITEphemeral,
		EstimatedUnits: 3, IdempotencyKey: "e2e-j1", BudgetID: &bud.ID,
	})
	if err != nil {
		t.Fatal(err)
	}
	assertLiveDispatchArtifacts(ctx, t, client, entities, attempts, wPin, pool.ID, sys.ID, bud.ID, job.ID)
}
