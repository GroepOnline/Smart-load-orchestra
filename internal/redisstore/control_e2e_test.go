package redisstore_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/santhosh-tekuri/jsonschema/v6"

	"github.com/GroepOnline/Smart-load-orchestra/internal/control"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore/redistest"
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

func TestControlServiceBackedByRedisStoreEndToEnd(t *testing.T) {
	srv := redistest.NewServer(t)
	var writeCount atomic.Int64
	srv.SetOnCommand(func(_ *redistest.State, args []string) {
		switch args[0] {
		case "SET", "DEL", "HSET", "HDEL", "HINCRBY", "ZADD", "ZREM", "EVALSHA", "EVAL", "PEXPIRE":
			writeCount.Add(1)
		}
	})
	addr, writes := srv.Addr(), &writeCount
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
	ids, err := domain.NewULIDGenerator(clock, rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	attemptStore, err := redisstore.NewStore(pin, clock)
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
		Attempts: attemptStore, AttemptPin: wPin,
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

	// Live job creation writes Phase 2 marker {pool:<pid>}:job:<jid>:meta and emits outbox event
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
	now := clock.Now().UTC()
	adtID, err := ids.NewEntityID(domain.KindAdapterType)
	if err != nil {
		t.Fatal(err)
	}
	adtRaw, err := json.Marshal(domain.AdapterType{Envelope: domain.Envelope{ID: adtID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now}, Name: domain.AdapterNodeDaemon, ConfigSchema: map[string]any{}})
	if err != nil {
		t.Fatal(err)
	}
	if err := entities.Create(ctx, domain.KindAdapterType, adtRaw); err != nil {
		t.Fatal(err)
	}
	prcID, err := ids.NewEntityID(domain.KindRateCard)
	if err != nil {
		t.Fatal(err)
	}
	prcRaw, err := json.Marshal(domain.RateCard{Envelope: domain.Envelope{ID: prcID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now}, Unit: domain.UnitCredits, UnitMultiplier: 1, Source: domain.RateCardManual, EffectiveAt: now})
	if err != nil {
		t.Fatal(err)
	}
	if err := entities.Create(ctx, domain.KindRateCard, prcRaw); err != nil {
		t.Fatal(err)
	}
	sys, _, err := svc.CreateSystem(ctx, control.MutateOptions{IdempotencyKey: "e2e-sys"}, domain.System{
		AdapterTypeID: adtID, PoolID: pool.ID, Tier: 1,
		Resources:          domain.Resources{CPUMillis: 4000, MemoryBytes: 4096},
		SupportedIsolation: []string{"moby-rootless"}, HandoffModes: []domain.HandoffMode{domain.HandoffJITEphemeral},
		Capabilities: []string{"linux"}, Labels: []string{"amd64"}, TrustPolicy: "trusted", RateCardRef: &prcID,
		MaxConcurrency: 1, Status: domain.SystemOnline,
	})
	if err != nil {
		t.Fatal(err)
	}
	bud, _, err := svc.CreateBudget(ctx, control.MutateOptions{IdempotencyKey: "e2e-bud"}, domain.Budget{
		Unit: domain.UnitCredits, Window: domain.WindowTotal, Limit: 10,
	})
	if err != nil {
		t.Fatal(err)
	}
	policyID, err := ids.NewEntityID(domain.KindPlatformPolicy)
	if err != nil {
		t.Fatal(err)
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
		DispatchMode:          domain.DispatchLive,
		DedupePolicy:          domain.DedupeNone,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := entities.Create(ctx, domain.KindPlatformPolicy, policyRaw); err != nil {
		t.Fatal(err)
	}
	job, _, err := svc.CreateJob(ctx, control.MutateOptions{IdempotencyKey: "e2e-job", TenantID: "t1"}, domain.Job{
		TenantID: "t1", PoolID: pool.ID, SourceID: src.ID, ProfileID: prf.ID, BudgetID: &bud.ID,
		Priority: 1, TrustTier: "trusted", HandoffMode: domain.HandoffJITEphemeral, EstimatedUnits: 1, IdempotencyKey: "e2e-j1",
	})
	if err != nil {
		t.Fatal(err)
	}
	has, err := entities.HasPoolJobMeta(ctx, pool.ID, job.ID)
	if err != nil || !has {
		t.Fatalf("Phase 2 job meta missing: has=%v err=%v", has, err)
	}
	attempts, _, err := entities.Scan(ctx, domain.KindAttempt, "", 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(attempts) != 1 {
		t.Fatalf("live dispatch created %d attempts, want 1", len(attempts))
	}
	var attempt domain.Attempt
	if err := json.Unmarshal(attempts[0], &attempt); err != nil {
		t.Fatal(err)
	}
	if attempt.JobID != job.ID || attempt.SystemID != sys.ID || attempt.State != domain.AttemptOffered {
		t.Fatalf("unexpected live attempt %+v", attempt)
	}
	traces, _, err := entities.Scan(ctx, domain.KindDecisionTrace, "", 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(traces) != 1 {
		t.Fatalf("live dispatch created %d decision traces, want 1", len(traces))
	}
	var trace domain.DecisionTrace
	if err := json.Unmarshal(traces[0], &trace); err != nil {
		t.Fatal(err)
	}
	if trace.JobID != job.ID || trace.ToSystemID == nil || *trace.ToSystemID != sys.ID {
		t.Fatalf("unexpected decision trace %+v", trace)
	}
	attemptKey, err := redisstore.PoolAttemptKey(pool.ID, attempt.ID)
	if err != nil {
		t.Fatal(err)
	}
	poolAttempt, err := client.HGetAll(ctx, attemptKey).Result()
	if err != nil {
		t.Fatal(err)
	}
	if poolAttempt["job"] != job.ID || poolAttempt["sys"] != sys.ID || poolAttempt["state"] != "offered" {
		t.Fatalf("unexpected pool attempt projection %+v", poolAttempt)
	}
	if poolAttempt["fence"] != "1" || poolAttempt["lease_exp"] == "" || poolAttempt["capacity_reserved"] != "1" {
		t.Fatalf("pool attempt missing initialized fence/lease/capacity %+v", poolAttempt)
	}
	if attempt.FenceToken != 1 || attempt.LeaseExpiresAtMs == 0 || poolAttempt["lease_exp"] != fmt.Sprint(attempt.LeaseExpiresAtMs) {
		t.Fatalf("control attempt lease/fence diverges from pool projection: entity=%+v pool=%+v", attempt, poolAttempt)
	}
	ctrKey, err := redisstore.PoolCtrKey(pool.ID)
	if err != nil {
		t.Fatal(err)
	}
	reservedSlots, err := client.HGet(ctx, ctrKey, "reserved:"+sys.ID).Result()
	if err != nil || reservedSlots != "1" {
		t.Fatalf("reserved slots=%q err=%v, want 1", reservedSlots, err)
	}
	reservationsKey, err := redisstore.BudgetReservationsKey(bud.ID)
	if err != nil {
		t.Fatal(err)
	}
	reserved, err := client.HGet(ctx, reservationsKey, attempt.ID).Result()
	if err != nil {
		t.Fatalf("budget reservation for attempt missing: %v", err)
	}
	if reserved != "1" {
		t.Fatalf("budget reservation units=%q, want 1", reserved)
	}
}
