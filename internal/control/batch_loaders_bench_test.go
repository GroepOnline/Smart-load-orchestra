package control

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

type batchLoadSpyStore struct {
	*memStore
	spyMu               sync.Mutex
	loadCalls           map[domain.EntityKind]int
	scanCalls           map[domain.EntityKind]int
	jobsBatchCalls      int
	sysBatchCalls       int
	rulesBatchCalls     int
	dedupeListCalls     int
	pruneDedupeCalls    int
	syncOrder           []string
	offerOrder          []string
	recordOrders        bool
	failOfferBefore     string
	failOfferErr        error
	jobsBatchHook       func(ctx context.Context, ids []string) ([]redisstore.LoadedEntity, error)
	systemsBatchHook    func(ctx context.Context, ids []string) ([]redisstore.LoadedEntity, error)
	rulesBatchHook      func(ctx context.Context, ids []string) ([]redisstore.LoadedEntity, error)
	concurrencyHook     func(ctx context.Context, repositoryID int64, group string) (redisstore.JobConcurrencyState, error)
	createAdmissionHook func(ctx context.Context, payload json.RawMessage, tenantID, admissionClass string, maxQueued, maxActive int64, superseded []redisstore.JobSupersedeMutation) error
}

func newBatchLoadSpyStore(clock domain.Clock) *batchLoadSpyStore {
	return &batchLoadSpyStore{
		memStore:  newMemStore(clock),
		loadCalls: make(map[domain.EntityKind]int),
		scanCalls: make(map[domain.EntityKind]int),
	}
}

func (s *batchLoadSpyStore) resetCounts() {
	s.spyMu.Lock()
	defer s.spyMu.Unlock()
	s.loadCalls = make(map[domain.EntityKind]int)
	s.scanCalls = make(map[domain.EntityKind]int)
	s.jobsBatchCalls = 0
	s.sysBatchCalls = 0
	s.rulesBatchCalls = 0
	s.dedupeListCalls = 0
	s.pruneDedupeCalls = 0
	s.syncOrder = nil
	s.offerOrder = nil
}

func (s *batchLoadSpyStore) Load(ctx context.Context, kind domain.EntityKind, id string) (json.RawMessage, int64, error) {
	s.spyMu.Lock()
	s.loadCalls[kind]++
	s.spyMu.Unlock()
	return s.memStore.Load(ctx, kind, id)
}

func (s *batchLoadSpyStore) Scan(ctx context.Context, kind domain.EntityKind, cursor string, limit int) ([]json.RawMessage, string, error) {
	s.spyMu.Lock()
	s.scanCalls[kind]++
	s.spyMu.Unlock()
	return s.memStore.Scan(ctx, kind, cursor, limit)
}

func (s *batchLoadSpyStore) LoadJobsBatch(ctx context.Context, ids []string) ([]redisstore.LoadedEntity, error) {
	s.spyMu.Lock()
	s.jobsBatchCalls++
	hook := s.jobsBatchHook
	s.spyMu.Unlock()
	if hook != nil {
		return hook(ctx, ids)
	}
	return s.memStore.LoadJobsBatch(ctx, ids)
}

func (s *batchLoadSpyStore) LoadSystemsBatch(ctx context.Context, ids []string) ([]redisstore.LoadedEntity, error) {
	s.spyMu.Lock()
	s.sysBatchCalls++
	hook := s.systemsBatchHook
	s.spyMu.Unlock()
	if hook != nil {
		return hook(ctx, ids)
	}
	return s.memStore.LoadSystemsBatch(ctx, ids)
}

func (s *batchLoadSpyStore) LoadRulesBatch(ctx context.Context, ids []string) ([]redisstore.LoadedEntity, error) {
	s.spyMu.Lock()
	s.rulesBatchCalls++
	hook := s.rulesBatchHook
	s.spyMu.Unlock()
	if hook != nil {
		return hook(ctx, ids)
	}
	return s.memStore.LoadRulesBatch(ctx, ids)
}

func (s *batchLoadSpyStore) LoadJobConcurrencyState(ctx context.Context, repositoryID int64, group string) (redisstore.JobConcurrencyState, error) {
	s.spyMu.Lock()
	hook := s.concurrencyHook
	s.spyMu.Unlock()
	if hook != nil {
		return hook(ctx, repositoryID, group)
	}
	return s.memStore.LoadJobConcurrencyState(ctx, repositoryID, group)
}

func (s *batchLoadSpyStore) ListJobDedupeIDs(ctx context.Context, tenantID, impactIdentitySHA256, idempotencyKey string, isImpact bool, cursor string, limit int) ([]string, string, error) {
	s.spyMu.Lock()
	s.dedupeListCalls++
	s.spyMu.Unlock()
	return s.memStore.ListJobDedupeIDs(ctx, tenantID, impactIdentitySHA256, idempotencyKey, isImpact, cursor, limit)
}

func (s *batchLoadSpyStore) PruneJobDedupeIDs(ctx context.Context, tenantID, impactIdentitySHA256, idempotencyKey string, isImpact bool, jobIDs ...string) error {
	s.spyMu.Lock()
	s.pruneDedupeCalls++
	s.spyMu.Unlock()
	return s.memStore.PruneJobDedupeIDs(ctx, tenantID, impactIdentitySHA256, idempotencyKey, isImpact, jobIDs...)
}

func (s *batchLoadSpyStore) CreateJobAdmission(ctx context.Context, payload json.RawMessage, tenantID, admissionClass string, maxQueued, maxActive int64, superseded []redisstore.JobSupersedeMutation) error {
	s.spyMu.Lock()
	hook := s.createAdmissionHook
	s.spyMu.Unlock()
	if hook != nil {
		return hook(ctx, payload, tenantID, admissionClass, maxQueued, maxActive, superseded)
	}
	return s.memStore.CreateJobAdmission(ctx, payload, tenantID, admissionClass, maxQueued, maxActive, superseded)
}

func (s *batchLoadSpyStore) SyncPoolSystem(ctx context.Context, sys domain.System, rev int64) error {
	s.spyMu.Lock()
	if s.recordOrders {
		s.syncOrder = append(s.syncOrder, sys.ID)
	}
	s.spyMu.Unlock()
	return s.memStore.SyncPoolSystem(ctx, sys, rev)
}

func (s *batchLoadSpyStore) OfferAttempt(ctx context.Context, in redisstore.OfferAttemptInput, pin redisstore.Pin) (redisstore.OfferedAttempt, error) {
	s.spyMu.Lock()
	if s.recordOrders {
		s.offerOrder = append(s.offerOrder, in.SystemID)
	}
	failBefore := s.failOfferBefore
	failErr := s.failOfferErr
	s.spyMu.Unlock()
	if failBefore != "" && in.SystemID != failBefore {
		if failErr == nil {
			failErr = redisstore.ErrSystemAtCapacity
		}
		return redisstore.OfferedAttempt{}, failErr
	}
	return redisstore.OfferedAttempt{
		SystemID:         in.SystemID,
		FenceToken:       1,
		LeaseExpiresAtMs: in.AcceptDeadlineMs,
	}, nil
}

type noopValidator struct{}

func (noopValidator) Validate(_ context.Context, _ domain.EntityKind, _ json.RawMessage) error {
	return nil
}

func newBatchBenchService(tb testing.TB) (*Service, *batchLoadSpyStore, *testClock, *domain.ULIDGenerator) {
	tb.Helper()
	clock := newTestClock()
	ids, err := domain.NewULIDGenerator(clock, rand.Reader)
	if err != nil {
		tb.Fatal(err)
	}
	spy := newBatchLoadSpyStore(clock)
	svc, err := NewService(defaultTestConfig(), Dependencies{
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

func seedBatchEntity[T any](tb testing.TB, store *batchLoadSpyStore, kind domain.EntityKind, entity T) {
	tb.Helper()
	raw, err := json.Marshal(entity)
	if err != nil {
		tb.Fatal(err)
	}
	if err := store.Create(context.Background(), kind, raw); err != nil {
		tb.Fatal(err)
	}
}

func BenchmarkPrepareWorkflowConcurrencySuperseded(b *testing.B) {
	svc, spy, clock, ids := newBatchBenchService(b)
	ctx := context.Background()
	now := clock.Now().UTC()
	poolID, _ := ids.NewEntityID(domain.KindPool)
	srcID, _ := ids.NewEntityID(domain.KindSource)
	prfID, _ := ids.NewEntityID(domain.KindExecutionProfile)

	const pendingCount = 16
	pending := make([]redisstore.JobConcurrencyPendingEntry, pendingCount)
	for i := range pendingCount {
		jid, err := ids.NewEntityID(domain.KindJob)
		if err != nil {
			b.Fatal(err)
		}
		seedBatchEntity(b, spy, domain.KindJob, domain.Job{
			ID: jid, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now,
			TenantID:       "t-bench",
			PoolID:         poolID,
			SourceID:       srcID,
			ProfileID:      prfID,
			Priority:       1,
			TrustTier:      "trusted",
			HandoffMode:    domain.HandoffJITEphemeral,
			EstimatedUnits: 1,
			IdempotencyKey: fmt.Sprintf("pending-%d", i),
			State:          domain.JobQueued,
		})
		pending[i] = redisstore.JobConcurrencyPendingEntry{ID: jid}
	}
	holderID, err := ids.NewEntityID(domain.KindJob)
	if err != nil {
		b.Fatal(err)
	}
	seedBatchEntity(b, spy, domain.KindJob, domain.Job{
		ID: holderID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now,
		TenantID:       "t-bench",
		PoolID:         poolID,
		SourceID:       srcID,
		ProfileID:      prfID,
		Priority:       1,
		TrustTier:      "trusted",
		HandoffMode:    domain.HandoffJITEphemeral,
		EstimatedUnits: 1,
		IdempotencyKey: "holder",
		State:          domain.JobRunning,
	})
	spy.concurrencyHook = func(_ context.Context, _ int64, _ string) (redisstore.JobConcurrencyState, error) {
		return redisstore.JobConcurrencyState{Holder: holderID, Pending: pending}, nil
	}

	admittedID, err := ids.NewEntityID(domain.KindJob)
	if err != nil {
		b.Fatal(err)
	}
	admitted := domain.Job{
		ID: admittedID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now,
		TenantID: "t-bench",
		PoolID:   poolID,
		Impact:   controlConcurrencyImpact(now, "bench-group", true),
	}

	spy.resetCounts()
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		got, err := svc.prepareWorkflowConcurrencySuperseded(ctx, admitted, nil)
		if err != nil || len(got) != pendingCount+1 {
			b.Fatalf("prepareWorkflowConcurrencySuperseded len=%d err=%v", len(got), err)
		}
	}
	b.StopTimer()
	b.ReportMetric(float64(spy.loadCalls[domain.KindJob])/float64(b.N), "entity_loads/op")
	b.ReportMetric(float64(spy.jobsBatchCalls)/float64(b.N), "batch_loads/op")
}

func BenchmarkOfferDispatchCandidatesFailover(b *testing.B) {
	svc, spy, clock, ids := newBatchBenchService(b)
	ctx := context.Background()
	now := clock.Now().UTC()
	poolID, _ := ids.NewEntityID(domain.KindPool)
	jobID, _ := ids.NewEntityID(domain.KindJob)
	traceID := dispatchTraceID(jobID)
	attemptID := dispatchAttemptID(jobID)

	const candCount = 16
	candidates := make([]domain.TraceCandidate, candCount)
	var lastSysID string
	for i := range candCount {
		sysID, err := ids.NewEntityID(domain.KindSystem)
		if err != nil {
			b.Fatal(err)
		}
		lastSysID = sysID
		seedBatchEntity(b, spy, domain.KindSystem, domain.System{
			ID: sysID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now,
			PoolID:             poolID,
			Tier:               1,
			Status:             domain.SystemOnline,
			Resources:          domain.Resources{CPUMillis: 4000, MemoryBytes: 4 << 30},
			MaxConcurrency:     4,
			SupportedIsolation: []string{"container"},
			HandoffModes:       []domain.HandoffMode{domain.HandoffJITEphemeral},
		})
		candidates[i] = domain.TraceCandidate{SystemID: sysID, ScoreMicro: int64(1_000_000 - i)}
	}
	spy.failOfferBefore = lastSysID
	spy.failOfferErr = redisstore.ErrSystemAtCapacity

	job := domain.Job{
		ID: jobID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now,
		PoolID:         poolID,
		HandoffMode:    domain.HandoffJITEphemeral,
		EstimatedUnits: 1,
	}
	plan := dispatchPlan{
		trace: domain.DecisionTrace{
			Envelope:   domain.Envelope{ID: traceID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
			JobID:      jobID,
			Candidates: candidates,
		},
		attempt: domain.Attempt{
			Envelope:         domain.Envelope{ID: attemptID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
			JobID:            jobID,
			IsolationClass:   "container",
			LeaseExpiresAtMs: now.Add(30 * time.Second).UnixMilli(),
		},
		resources: domain.Resources{CPUMillis: 1000, MemoryBytes: 1 << 30},
		acceptTTL: 30 * time.Second,
	}

	spy.resetCounts()
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		offer, err := svc.offerDispatchCandidates(ctx, job, plan)
		if err != nil || offer.SystemID != lastSysID {
			b.Fatalf("offerDispatchCandidates offer=%+v err=%v", offer, err)
		}
	}
	b.StopTimer()
	b.ReportMetric(float64(spy.loadCalls[domain.KindSystem])/float64(b.N), "entity_loads/op")
	b.ReportMetric(float64(spy.sysBatchCalls)/float64(b.N), "batch_loads/op")
}

func BenchmarkValidateRuleOrderIDs(b *testing.B) {
	svc, spy, clock, ids := newBatchBenchService(b)
	ctx := context.Background()
	now := clock.Now().UTC()
	poolID, _ := ids.NewEntityID(domain.KindPool)

	const ruleCount = 64
	ruleIDs := make([]string, ruleCount)
	for i := range ruleCount {
		rid, err := ids.NewEntityID(domain.KindRule)
		if err != nil {
			b.Fatal(err)
		}
		ruleIDs[i] = rid
		seedBatchEntity(b, spy, domain.KindRule, domain.Rule{
			ID: rid, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now,
			PoolID:           poolID,
			AllowedIsolation: []string{"container"},
		})
	}

	spy.resetCounts()
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if err := svc.validateRuleOrderIDs(ctx, ruleIDs); err != nil {
			b.Fatalf("validateRuleOrderIDs: %v", err)
		}
	}
	b.StopTimer()
	b.ReportMetric(float64(spy.loadCalls[domain.KindRule])/float64(b.N), "entity_loads/op")
	b.ReportMetric(float64(spy.rulesBatchCalls)/float64(b.N), "batch_loads/op")
}

func BenchmarkScanJobDedupe(b *testing.B) {
	for _, tc := range []struct {
		name       string
		candidates int
		pageLimit  int
		policy     domain.DedupePolicy
	}{
		{name: "drop_50", candidates: 50, pageLimit: 25, policy: domain.DedupeDropIfQueued},
		{name: "drop_256", candidates: 256, pageLimit: 64, policy: domain.DedupeDropIfQueued},
		{name: "supersede_50", candidates: 50, pageLimit: 25, policy: domain.DedupeSupersedeQueue},
		{name: "supersede_256", candidates: 256, pageLimit: 64, policy: domain.DedupeSupersedeQueue},
	} {
		b.Run(tc.name, func(b *testing.B) {
			svc, spy, clock, ids := newBatchBenchService(b)
			svc.cfg.DefaultPageLimit = tc.pageLimit
			svc.cfg.MaxPageLimit = tc.pageLimit
			ctx := context.Background()
			now := clock.Now().UTC()
			poolID, _ := ids.NewEntityID(domain.KindPool)
			srcID, _ := ids.NewEntityID(domain.KindSource)
			prfID, _ := ids.NewEntityID(domain.KindExecutionProfile)
			const tenantID = "t-bench-dedupe"
			const logicalKey = "logical-dedupe-bench"
			dedupeKey, err := redisstore.JobDedupeIdempotencyIndexKey(tenantID, logicalKey)
			if err != nil {
				b.Fatal(err)
			}
			for range tc.candidates {
				jid, err := ids.NewEntityID(domain.KindJob)
				if err != nil {
					b.Fatal(err)
				}
				seedBatchEntity(b, spy, domain.KindJob, domain.Job{
					ID: jid, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now,
					TenantID:       tenantID,
					PoolID:         poolID,
					SourceID:       srcID,
					ProfileID:      prfID,
					Priority:       1,
					TrustTier:      "trusted",
					HandoffMode:    domain.HandoffJITEphemeral,
					EstimatedUnits: 1,
					IdempotencyKey: logicalKey,
					State:          domain.JobQueued,
				})
				spy.mu.Lock()
				spy.addSetMemberLocked(spy.jobDedupeIdx, dedupeKey, jid)
				spy.mu.Unlock()
			}
			admittedID, err := ids.NewEntityID(domain.KindJob)
			if err != nil {
				b.Fatal(err)
			}
			admitted := domain.Job{
				ID: admittedID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now,
				TenantID:       tenantID,
				PoolID:         poolID,
				SourceID:       srcID,
				ProfileID:      prfID,
				Priority:       1,
				TrustTier:      "trusted",
				HandoffMode:    domain.HandoffJITEphemeral,
				EstimatedUnits: 1,
				IdempotencyKey: logicalKey,
				State:          domain.JobQueued,
			}

			spy.resetCounts()
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				_, drop, superseded, err := svc.scanJobDedupe(ctx, admitted, tc.policy, nil, true)
				if err != nil {
					b.Fatalf("scanJobDedupe: %v", err)
				}
				if tc.policy == domain.DedupeDropIfQueued && !drop {
					b.Fatal("expected drop match")
				}
				if tc.policy == domain.DedupeSupersedeQueue && len(superseded) != tc.candidates {
					b.Fatalf("superseded=%d, want %d", len(superseded), tc.candidates)
				}
			}
			b.StopTimer()
			b.ReportMetric(float64(spy.loadCalls[domain.KindJob])/float64(b.N), "entity_loads/op")
			b.ReportMetric(float64(spy.jobsBatchCalls)/float64(b.N), "batch_loads/op")
			b.ReportMetric(float64(spy.dedupeListCalls)/float64(b.N), "list_calls/op")
		})
	}
}
