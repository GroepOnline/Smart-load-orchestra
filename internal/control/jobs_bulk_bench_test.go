package control

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

type bulkJobSpyStore struct {
	*batchLoadSpyStore
	bulkMu                sync.Mutex
	scanCalls             map[domain.EntityKind]int
	loadedJobIDs          map[string]int
	loadWithLifecycleHook func(ctx context.Context, kind domain.EntityKind, id string) (json.RawMessage, int64, string, error)
}

func newBulkJobSpyStore(clock domain.Clock) *bulkJobSpyStore {
	return &bulkJobSpyStore{
		batchLoadSpyStore: newBatchLoadSpyStore(clock),
		scanCalls:         make(map[domain.EntityKind]int),
		loadedJobIDs:      make(map[string]int),
	}
}

func (s *bulkJobSpyStore) resetBulkCounts() {
	s.resetCounts()
	s.bulkMu.Lock()
	s.scanCalls = make(map[domain.EntityKind]int)
	s.loadedJobIDs = make(map[string]int)
	s.bulkMu.Unlock()
}

func (s *bulkJobSpyStore) Load(ctx context.Context, kind domain.EntityKind, id string) (json.RawMessage, int64, error) {
	if kind == domain.KindJob {
		s.bulkMu.Lock()
		s.loadedJobIDs[id]++
		s.bulkMu.Unlock()
	}
	return s.batchLoadSpyStore.Load(ctx, kind, id)
}

func (s *bulkJobSpyStore) Scan(ctx context.Context, kind domain.EntityKind, cursor string, limit int) ([]json.RawMessage, string, error) {
	s.bulkMu.Lock()
	s.scanCalls[kind]++
	s.bulkMu.Unlock()
	return s.memStore.Scan(ctx, kind, cursor, limit)
}

func (s *bulkJobSpyStore) LoadWithLifecycle(ctx context.Context, kind domain.EntityKind, id string) (json.RawMessage, int64, string, error) {
	s.bulkMu.Lock()
	hook := s.loadWithLifecycleHook
	s.bulkMu.Unlock()
	if hook != nil {
		return hook(ctx, kind, id)
	}
	return s.memStore.LoadWithLifecycle(ctx, kind, id)
}

func (s *bulkJobSpyStore) jobLoadCount(id string) int {
	s.bulkMu.Lock()
	defer s.bulkMu.Unlock()
	return s.loadedJobIDs[id]
}

func (s *bulkJobSpyStore) snapshotCounts() (jobLoads, attemptLoads, jobsBatch, policyScans int) {
	s.spyMu.Lock()
	jobLoads = s.loadCalls[domain.KindJob]
	attemptLoads = s.loadCalls[domain.KindAttempt]
	jobsBatch = s.jobsBatchCalls
	s.spyMu.Unlock()
	s.bulkMu.Lock()
	policyScans = s.scanCalls[domain.KindPlatformPolicy]
	s.bulkMu.Unlock()
	return jobLoads, attemptLoads, jobsBatch, policyScans
}

func newBulkJobBenchService(tb testing.TB) (*Service, *bulkJobSpyStore, *testClock, *domain.ULIDGenerator) {
	tb.Helper()
	_, _, clock, ids := newBatchBenchService(tb)
	spy := newBulkJobSpyStore(clock)
	cfg := defaultTestConfig()
	cfg.DefaultPageLimit = 100
	cfg.MaxPageLimit = 100
	svc, err := NewService(cfg, Dependencies{
		Entities:    spy,
		Aux:         spy,
		Leases:      spy,
		Outbox:      spy,
		Idempotency: spy,
		Validator:   noopValidator{},
		Clock:       clock,
		IDs:         ids,
		Attempts:    spy,
	})
	if err != nil {
		tb.Fatal(err)
	}
	return svc, spy, clock, ids
}

func seedBulkBenchDeps(tb testing.TB, svc *Service, spy *bulkJobSpyStore, clock *testClock, ids *domain.ULIDGenerator) (poolID, srcID, prfID string) {
	tb.Helper()
	now := clock.Now().UTC()
	var err error
	if poolID, err = ids.NewEntityID(domain.KindPool); err != nil {
		tb.Fatal(err)
	}
	if srcID, err = ids.NewEntityID(domain.KindSource); err != nil {
		tb.Fatal(err)
	}
	if prfID, err = ids.NewEntityID(domain.KindExecutionProfile); err != nil {
		tb.Fatal(err)
	}
	polID, err := ids.NewEntityID(domain.KindPlatformPolicy)
	if err != nil {
		tb.Fatal(err)
	}
	seedBatchEntity(tb, spy.batchLoadSpyStore, domain.KindPlatformPolicy, domain.PlatformPolicy{
		Envelope:              domain.Envelope{ID: polID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		HeartbeatIntervalMs:   5000,
		AcceptTTLMs:           20000,
		RunningLeaseTTLMs:     45000,
		ReaperIntervalMs:      5000,
		FailoverBudgetMs:      15000,
		SelfFenceMarginMs:     5000,
		OfflineLogBufferBytes: 1048576,
		NodeJWTMaxTTLSec:      600,
		RunnerImageMaxAgeDays: 63,
		Limits: []domain.Limit{
			{Name: "job_cancellation_max_attempts", Unit: "attempts", Value: 3},
		},
		DispatchMode: domain.DispatchLive,
		DedupePolicy: domain.DedupeNone,
	})
	seedBatchEntity(tb, spy.batchLoadSpyStore, domain.KindPool, domain.Pool{
		Envelope: domain.Envelope{ID: poolID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		Name:     "bench-pool",
		Tiers:    []domain.PoolTier{{Tier: 1, Placement: domain.PlacementSpread}},
	})
	secID, err := ids.NewEntityID(domain.KindSecretRef)
	if err != nil {
		tb.Fatal(err)
	}
	seedBatchEntity(tb, spy.batchLoadSpyStore, domain.KindSecretRef, domain.SecretRef{
		Envelope:        domain.Envelope{ID: secID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		Provider:        domain.SecretEnv,
		ExternalURI:     "env://BENCH_SECRET",
		RotationVersion: 1,
		AllowedBindings: []string{"src"},
	})
	seedBatchEntity(tb, spy.batchLoadSpyStore, domain.KindSource, domain.Source{
		Envelope:        domain.Envelope{ID: srcID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		TrustTier:       "trusted",
		SecretRef:       secID,
		CronPriorityCap: 100,
		LabelMapping:    map[string]string{},
	})
	seedBatchEntity(tb, spy.batchLoadSpyStore, domain.KindExecutionProfile, domain.ExecutionProfile{
		Envelope:                domain.Envelope{ID: prfID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		PreferredIsolationOrder: []string{"moby-rootless"},
		SpecsByIsolation:        map[string]map[string]any{"moby-rootless": {}},
		DefaultResources:        domain.Resources{CPUMillis: 1000, MemoryBytes: 1 << 30},
		TimeoutSec:              600,
		CachePolicy:             "none",
		AllowedSecretRefs:       []string{},
	})
	adtID, err := ids.NewEntityID(domain.KindAdapterType)
	if err != nil {
		tb.Fatal(err)
	}
	seedBatchEntity(tb, spy.batchLoadSpyStore, domain.KindAdapterType, domain.AdapterType{
		Envelope:     domain.Envelope{ID: adtID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		Name:         domain.AdapterNodeDaemon,
		ConfigSchema: map[string]any{},
	})
	prcID, err := ids.NewEntityID(domain.KindRateCard)
	if err != nil {
		tb.Fatal(err)
	}
	seedBatchEntity(tb, spy.batchLoadSpyStore, domain.KindRateCard, domain.RateCard{
		Envelope:       domain.Envelope{ID: prcID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		Unit:           domain.UnitCredits,
		UnitMultiplier: 1.5,
		FreeAllowance:  10,
		Source:         domain.RateCardManual,
		EffectiveAt:    now,
	})
	if _, _, err := svc.CreateSystem(context.Background(), MutateOptions{IdempotencyKey: "seed-bench-sys"}, domain.System{
		AdapterTypeID:      adtID,
		PoolID:             poolID,
		Tier:               1,
		Resources:          domain.Resources{CPUMillis: 4000, MemoryBytes: 4 << 30},
		SupportedIsolation: []string{"moby-rootless"},
		HandoffModes:       []domain.HandoffMode{domain.HandoffJITEphemeral},
		Capabilities:       []string{"linux"},
		Labels:             []string{"amd64"},
		TrustPolicy:        "trusted",
		RateCardRef:        &prcID,
		MaxConcurrency:     4,
		Status:             domain.SystemOnline,
	}); err != nil {
		tb.Fatal(err)
	}
	return poolID, srcID, prfID
}

func resetBulkBenchJobs(tb testing.TB, spy *bulkJobSpyStore, rawJobs map[string]json.RawMessage, tenantID string, activeCount int64) {
	tb.Helper()
	spy.mu.Lock()
	defer spy.mu.Unlock()
	jobsMap := make(map[string]memEntry, len(rawJobs))
	for id, raw := range rawJobs {
		cp := make(json.RawMessage, len(raw))
		copy(cp, raw)
		jobsMap[id] = memEntry{rev: 1, payload: cp, lifecycle: "active"}
	}
	spy.entities[domain.KindJob] = jobsMap
	spy.entities[domain.KindEvent] = make(map[string]memEntry)
	spy.outbox = spy.outbox[:0]
	spy.idem = make(map[string]memIdemEntry)
	spy.jobAdm = map[string]map[string]int64{
		tenantID: {"active": activeCount, "queued": 0},
	}
	spy.jobFilterIdx = make(map[string]map[string]struct{})
	spy.jobDedupeIdx = make(map[string]map[string]struct{})
}

func BenchmarkBulkCancelJobs100(b *testing.B) {
	const batchSize = 100
	svc, spy, clock, ids := newBulkJobBenchService(b)
	ctx := context.Background()
	now := clock.Now().UTC()
	poolID, srcID, prfID := seedBulkBenchDeps(b, svc, spy, clock, ids)

	jobIDs := make([]string, batchSize)
	rawJobs := make(map[string]json.RawMessage, batchSize)
	for i := range batchSize {
		jid, err := ids.NewEntityID(domain.KindJob)
		if err != nil {
			b.Fatal(err)
		}
		jobIDs[i] = jid
		raw, err := json.Marshal(domain.Job{
			Envelope:       domain.Envelope{ID: jid, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
			TenantID:       "t-bench",
			PoolID:         poolID,
			SourceID:       srcID,
			ProfileID:      prfID,
			Priority:       1,
			TrustTier:      "trusted",
			HandoffMode:    domain.HandoffJITEphemeral,
			EstimatedUnits: 1,
			IdempotencyKey: fmt.Sprintf("bench-cancel-%d", i),
			State:          domain.JobRunning,
		})
		if err != nil {
			b.Fatal(err)
		}
		rawJobs[jid] = raw
	}

	req := BulkJobRequest{JobIDs: jobIDs, Reason: "bench"}
	spy.resetBulkCounts()
	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		b.StopTimer()
		resetBulkBenchJobs(b, spy, rawJobs, "t-bench", batchSize)
		b.StartTimer()
		report, err := svc.BulkCancelJobs(ctx, MutateOptions{IdempotencyKey: fmt.Sprintf("bulk-cancel-bench-%d", i)}, req)
		if err != nil || report.Succeeded != batchSize {
			b.Fatalf("BulkCancelJobs succeeded=%d err=%v", report.Succeeded, err)
		}
	}
	b.StopTimer()
	jobLoads, attemptLoads, jobsBatch, policyScans := spy.snapshotCounts()
	totalReads := jobLoads + attemptLoads + jobsBatch + policyScans
	b.ReportMetric(float64(jobsBatch)/float64(b.N), "batch_loads/op")
	b.ReportMetric(float64(jobLoads)/float64(b.N), "job_loads/op")
	b.ReportMetric(float64(attemptLoads)/float64(b.N), "attempt_loads/op")
	b.ReportMetric(float64(policyScans)/float64(b.N), "policy_scans/op")
	b.ReportMetric(float64(totalReads)/float64(b.N), "read_roundtrips/op")
}

func BenchmarkBulkRetryJobs100(b *testing.B) {
	const batchSize = 100
	svc, spy, clock, ids := newBulkJobBenchService(b)
	ctx := context.Background()
	now := clock.Now().UTC()
	poolID, srcID, prfID := seedBulkBenchDeps(b, svc, spy, clock, ids)

	jobIDs := make([]string, batchSize)
	rawJobs := make(map[string]json.RawMessage, batchSize)
	for i := range batchSize {
		jid, err := ids.NewEntityID(domain.KindJob)
		if err != nil {
			b.Fatal(err)
		}
		jobIDs[i] = jid
		raw, err := json.Marshal(domain.Job{
			Envelope:       domain.Envelope{ID: jid, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
			TenantID:       "t-bench",
			PoolID:         poolID,
			SourceID:       srcID,
			ProfileID:      prfID,
			Priority:       1,
			TrustTier:      "trusted",
			HandoffMode:    domain.HandoffJITEphemeral,
			EstimatedUnits: 1,
			IdempotencyKey: fmt.Sprintf("bench-retry-%d", i),
			State:          domain.JobFailed,
		})
		if err != nil {
			b.Fatal(err)
		}
		rawJobs[jid] = raw
	}

	req := BulkJobRequest{JobIDs: jobIDs, Reason: "bench"}
	spy.resetBulkCounts()
	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		b.StopTimer()
		resetBulkBenchJobs(b, spy, rawJobs, "t-bench", 0)
		b.StartTimer()
		report, err := svc.BulkRetryJobs(ctx, MutateOptions{IdempotencyKey: fmt.Sprintf("bulk-retry-bench-%d", i)}, req)
		if err != nil || report.Succeeded != batchSize {
			var first BulkJobResult
			if len(report.Results) > 0 {
				first = report.Results[0]
			}
			b.Fatalf("BulkRetryJobs succeeded=%d err=%v first=%+v", report.Succeeded, err, first)
		}
	}
	b.StopTimer()
	jobLoads, attemptLoads, jobsBatch, policyScans := spy.snapshotCounts()
	totalReads := jobLoads + attemptLoads + jobsBatch + policyScans
	b.ReportMetric(float64(jobsBatch)/float64(b.N), "batch_loads/op")
	b.ReportMetric(float64(jobLoads)/float64(b.N), "job_loads/op")
	b.ReportMetric(float64(attemptLoads)/float64(b.N), "attempt_loads/op")
	b.ReportMetric(float64(policyScans)/float64(b.N), "policy_scans/op")
	b.ReportMetric(float64(totalReads)/float64(b.N), "read_roundtrips/op")
}
