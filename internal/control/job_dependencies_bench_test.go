package control

import (
	"context"
	"encoding/json"
	"fmt"
	"sync/atomic"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

type spyDepEntities struct {
	domain.EntityStore
	mutationJournalEntityStore
	policyScans atomic.Int64
}

func (s *spyDepEntities) Scan(ctx context.Context, kind domain.EntityKind, cursor string, limit int) ([]json.RawMessage, string, error) {
	if kind == domain.KindPlatformPolicy {
		s.policyScans.Add(1)
	}
	return s.EntityStore.Scan(ctx, kind, cursor, limit)
}

type spyDepAux struct {
	AuxStore
	jobMutationJournalStore
	loadJobsBatchCalls atomic.Int64
	loadJobsBatchIDs   atomic.Int64
	scanWaitingCalls   atomic.Int64
	listDependentCalls atomic.Int64
}

func (s *spyDepAux) LoadJobsBatch(ctx context.Context, ids []string) ([]redisstore.LoadedEntity, error) {
	s.loadJobsBatchCalls.Add(1)
	s.loadJobsBatchIDs.Add(int64(len(ids)))
	return s.AuxStore.LoadJobsBatch(ctx, ids)
}

func (s *spyDepAux) ScanWaitingDependentJobIDs(ctx context.Context, cursor string, limit int) ([]string, string, error) {
	s.scanWaitingCalls.Add(1)
	return s.AuxStore.ScanWaitingDependentJobIDs(ctx, cursor, limit)
}

func (s *spyDepAux) ListDependentJobIDs(ctx context.Context, upstreamJobID, cursor string, limit int) ([]string, string, error) {
	s.listDependentCalls.Add(1)
	return s.AuxStore.ListDependentJobIDs(ctx, upstreamJobID, cursor, limit)
}

func (s *spyDepAux) reset(ent *spyDepEntities) {
	s.loadJobsBatchCalls.Store(0)
	s.loadJobsBatchIDs.Store(0)
	s.scanWaitingCalls.Store(0)
	s.listDependentCalls.Store(0)
	if ent != nil {
		ent.policyScans.Store(0)
	}
}

func newSpyDepHarness(tb testing.TB, mutate ...func(*Config, *Dependencies)) (*testControlHarness, *spyDepEntities, *spyDepAux) {
	tb.Helper()
	var entSpy *spyDepEntities
	var auxSpy *spyDepAux
	opts := append([]func(*Config, *Dependencies){}, mutate...)
	opts = append(opts, func(_ *Config, deps *Dependencies) {
		em, _ := deps.Entities.(mutationJournalEntityStore)
		entSpy = &spyDepEntities{EntityStore: deps.Entities, mutationJournalEntityStore: em}
		deps.Entities = entSpy
		jm, _ := deps.Aux.(jobMutationJournalStore)
		auxSpy = &spyDepAux{AuxStore: deps.Aux, jobMutationJournalStore: jm}
		deps.Aux = auxSpy
	})
	h := newTestControlHarness(tb, opts...)
	return h, entSpy, auxSpy
}

func seedDepBenchInfra(tb testing.TB, h *testControlHarness) (poolID, sourceID, profileID string) {
	tb.Helper()
	ctx := context.Background()
	seedPolicy(tb, h, domain.DispatchLive, domain.DedupeNone)
	pool, sys, prf, src, _ := seedBasicInfra(tb, h)
	sys.MaxConcurrency = 1_000_000
	etag := domain.ETag(sys.Revision)
	if _, _, err := h.svc.PutSystem(ctx, sys.ID, MutateOptions{Precondition: Precondition{IfMatch: &etag}}, sys); err != nil {
		tb.Fatalf("raise system max_slots: %v", err)
	}
	return pool.ID, src.ID, prf.ID
}

func seedWaitingDepFanout(tb testing.TB, h *testControlHarness, poolID, sourceID, profileID, prefix string, count int) string {
	tb.Helper()
	ctx := context.Background()
	blocker, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "k-blk-" + prefix, TenantID: "t1"},
		makeDepJob(poolID, sourceID, profileID, "t1", "blk-"+prefix, nil))
	if err != nil {
		tb.Fatalf("create blocker: %v", err)
	}
	for i := 0; i < count; i++ {
		key := fmt.Sprintf("%s-wait-%04d", prefix, i)
		if _, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "k-" + key, TenantID: "t1"},
			makeDepJob(poolID, sourceID, profileID, "t1", key, []domain.JobDependency{{JobID: blocker.ID}})); err != nil {
			tb.Fatalf("create waiting job %d: %v", i, err)
		}
	}
	return blocker.ID
}

func BenchmarkReconcileJobDependenciesIdleTick500Waiting(b *testing.B) {
	ctx := context.Background()
	h, entSpy, auxSpy := newSpyDepHarness(b)
	poolID, sourceID, profileID := seedDepBenchInfra(b, h)
	seedWaitingDepFanout(b, h, poolID, sourceID, profileID, "idle", 500)

	// Warm up any one-time initialization.
	if _, err := h.svc.ReconcileJobDependencies(ctx, 100); err != nil {
		b.Fatalf("warmup: %v", err)
	}
	auxSpy.reset(entSpy)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		n, err := h.svc.ReconcileJobDependencies(ctx, 100)
		if err != nil || n != 0 {
			b.Fatalf("idle reconcile = (%d, %v), want (0, nil)", n, err)
		}
	}
	b.StopTimer()
	b.ReportMetric(float64(auxSpy.loadJobsBatchCalls.Load())/float64(b.N), "batch_loads/op")
	b.ReportMetric(float64(auxSpy.loadJobsBatchIDs.Load())/float64(b.N), "batch_ids/op")
	b.ReportMetric(float64(entSpy.policyScans.Load())/float64(b.N), "policy_loads/op")
}

func BenchmarkReconcileJobDependenciesMultiHopCascadeWith500Unrelated(b *testing.B) {
	ctx := context.Background()
	h, entSpy, auxSpy := newSpyDepHarness(b)
	poolID, sourceID, profileID := seedDepBenchInfra(b, h)
	seedWaitingDepFanout(b, h, poolID, sourceID, profileID, "unrel", 500)

	// Warm up once before timing.
	if _, err := h.svc.ReconcileJobDependencies(ctx, 100); err != nil {
		b.Fatalf("warmup: %v", err)
	}

	var totalBatchCalls, totalBatchIDs, totalPolicyLoads int64
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		prefix := fmt.Sprintf("cas-%d", i)
		root, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "k-root-" + prefix, TenantID: "t1"},
			makeDepJob(poolID, sourceID, profileID, "t1", "root-"+prefix, nil))
		if err != nil {
			b.Fatalf("create root: %v", err)
		}
		prevID := root.ID
		const depth = 5
		for hop := 0; hop < depth; hop++ {
			k := fmt.Sprintf("%s-h%d", prefix, hop)
			child, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "k-" + k, TenantID: "t1"},
				makeDepJob(poolID, sourceID, profileID, "t1", k, []domain.JobDependency{{JobID: prevID}}))
			if err != nil {
				b.Fatalf("create hop %d: %v", hop, err)
			}
			prevID = child.ID
		}
		cur, rev, err := h.svc.GetJob(ctx, root.ID)
		if err != nil {
			b.Fatalf("get root: %v", err)
		}
		cur.State = domain.JobFailed
		etag := domain.ETag(rev)
		if _, _, err := h.svc.PutJob(ctx, root.ID, MutateOptions{Precondition: Precondition{IfMatch: &etag}}, cur); err != nil {
			b.Fatalf("fail root: %v", err)
		}
		auxSpy.reset(entSpy)
		b.StartTimer()

		n, err := h.svc.ReconcileJobDependencies(ctx, 100)
		if err != nil || n != depth {
			b.Fatalf("cascade reconcile = (%d, %v), want (%d, nil)", n, err, depth)
		}

		b.StopTimer()
		totalBatchCalls += auxSpy.loadJobsBatchCalls.Load()
		totalBatchIDs += auxSpy.loadJobsBatchIDs.Load()
		totalPolicyLoads += entSpy.policyScans.Load()
	}
	b.ReportMetric(float64(totalBatchCalls)/float64(b.N), "batch_loads/op")
	b.ReportMetric(float64(totalBatchIDs)/float64(b.N), "batch_ids/op")
	b.ReportMetric(float64(totalPolicyLoads)/float64(b.N), "policy_loads/op")
}

func BenchmarkReconcileJobDependenciesBatchDispatch50Ready(b *testing.B) {
	ctx := context.Background()
	h, entSpy, auxSpy := newSpyDepHarness(b)
	poolID, sourceID, profileID := seedDepBenchInfra(b, h)

	if _, err := h.svc.ReconcileJobDependencies(ctx, 100); err != nil {
		b.Fatalf("warmup: %v", err)
	}

	var totalBatchCalls, totalBatchIDs, totalPolicyLoads int64
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		const fanout = 50
		rootID := seedWaitingDepFanout(b, h, poolID, sourceID, profileID, fmt.Sprintf("rdy-%d", i), fanout)
		cur, rev, err := h.svc.GetJob(ctx, rootID)
		if err != nil {
			b.Fatalf("get root: %v", err)
		}
		cur.State = domain.JobSucceeded
		etag := domain.ETag(rev)
		if _, _, err := h.svc.PutJob(ctx, rootID, MutateOptions{Precondition: Precondition{IfMatch: &etag}}, cur); err != nil {
			b.Fatalf("succeed root: %v", err)
		}
		auxSpy.reset(entSpy)
		b.StartTimer()

		n, err := h.svc.ReconcileJobDependencies(ctx, 100)
		if err != nil || n != fanout {
			b.Fatalf("dispatch reconcile = (%d, %v), want (%d, nil)", n, err, fanout)
		}

		b.StopTimer()
		totalBatchCalls += auxSpy.loadJobsBatchCalls.Load()
		totalBatchIDs += auxSpy.loadJobsBatchIDs.Load()
		totalPolicyLoads += entSpy.policyScans.Load()
	}
	b.ReportMetric(float64(totalBatchCalls)/float64(b.N), "batch_loads/op")
	b.ReportMetric(float64(totalBatchIDs)/float64(b.N), "batch_ids/op")
	b.ReportMetric(float64(totalPolicyLoads)/float64(b.N), "policy_loads/op")
}
