package control

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

type tenantQuotaSpyStore struct {
	*memStore
	spyMu          sync.Mutex
	scanCounts     map[domain.EntityKind]int
	listIndexCalls int
	batchQuotaIDs  []string
	pruneErr       error
}

func newTenantQuotaSpyStore(base *memStore) *tenantQuotaSpyStore {
	return &tenantQuotaSpyStore{
		memStore:   base,
		scanCounts: make(map[domain.EntityKind]int),
	}
}

func (s *tenantQuotaSpyStore) resetCounts() {
	s.spyMu.Lock()
	defer s.spyMu.Unlock()
	s.scanCounts = make(map[domain.EntityKind]int)
	s.listIndexCalls = 0
	s.batchQuotaIDs = nil
}

func (s *tenantQuotaSpyStore) Scan(ctx context.Context, kind domain.EntityKind, cursor string, limit int) ([]json.RawMessage, string, error) {
	s.spyMu.Lock()
	s.scanCounts[kind]++
	s.spyMu.Unlock()
	return s.memStore.Scan(ctx, kind, cursor, limit)
}

func (s *tenantQuotaSpyStore) ListTenantQuotaIDs(ctx context.Context, tenantID, cursor string, limit int) ([]string, string, error) {
	s.spyMu.Lock()
	s.listIndexCalls++
	s.spyMu.Unlock()
	return s.memStore.ListTenantQuotaIDs(ctx, tenantID, cursor, limit)
}

func (s *tenantQuotaSpyStore) LoadTenantQuotasBatch(ctx context.Context, ids []string) ([]redisstore.LoadedEntity, error) {
	s.spyMu.Lock()
	s.batchQuotaIDs = append(s.batchQuotaIDs, ids...)
	s.spyMu.Unlock()
	return s.memStore.LoadTenantQuotasBatch(ctx, ids)
}

func (s *tenantQuotaSpyStore) PruneTenantQuotaIDs(ctx context.Context, tenantID string, quotaIDs ...string) error {
	s.spyMu.Lock()
	err := s.pruneErr
	s.spyMu.Unlock()
	if err != nil {
		return err
	}
	return s.memStore.PruneTenantQuotaIDs(ctx, tenantID, quotaIDs...)
}

func TestCreateAndRetryJobUseTenantQuotaIndexWithoutScanning(t *testing.T) {
	var spy *tenantQuotaSpyStore
	h := newTestControlHarness(t, func(_ *Config, d *Dependencies) {
		spy = newTenantQuotaSpyStore(d.Entities.(*memStore))
		d.Entities = spy
		d.Aux = spy
	})
	ctx := context.Background()

	seedPolicy(t, h, domain.DispatchShadow, domain.DedupeDropIfQueued)
	pool, _, prf, src, _ := seedBasicInfra(t, h)

	// Seed quotas for multiple tenants.
	otherQuota, _, err := h.svc.CreateTenantQuota(ctx, MutateOptions{IdempotencyKey: "q-other"}, domain.TenantQuota{
		TenantID: "tenant-other", MaxConcurrentJobs: 1, MaxQueuedJobs: 1, MaxBurstSpendUSD24h: 10, MaxAPIRPS: 10, MaxActiveWSStreams: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	targetQuota, _, err := h.svc.CreateTenantQuota(ctx, MutateOptions{IdempotencyKey: "q-target"}, domain.TenantQuota{
		TenantID: "tenant-target", MaxConcurrentJobs: 2, MaxQueuedJobs: 1, MaxBurstSpendUSD24h: 10, MaxAPIRPS: 10, MaxActiveWSStreams: 1,
	})
	if err != nil {
		t.Fatal(err)
	}

	// 1. CreateJob for configured tenant: zero Scan(KindTenantQuota), loads only targetQuota.
	spy.resetCounts()
	job1, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "job-target-1"}, domain.Job{
		TenantID: "tenant-target", PoolID: pool.ID, SourceID: src.ID, ProfileID: prf.ID,
		Priority: 1, TrustTier: "trusted", HandoffMode: domain.HandoffJITEphemeral, EstimatedUnits: 1, IdempotencyKey: "j-t-1",
	})
	if err != nil {
		t.Fatalf("CreateJob configured: %v", err)
	}
	if spy.scanCounts[domain.KindTenantQuota] != 0 {
		t.Fatalf("CreateJob scanned KindTenantQuota %d times, want 0", spy.scanCounts[domain.KindTenantQuota])
	}
	if spy.listIndexCalls != 1 || !slices.Equal(spy.batchQuotaIDs, []string{targetQuota.ID}) {
		t.Fatalf("CreateJob configured indexCalls=%d batchQuotaIDs=%v, want 1 and [%s] (must not touch %s)",
			spy.listIndexCalls, spy.batchQuotaIDs, targetQuota.ID, otherQuota.ID)
	}

	// Second CreateJob for same tenant hits MaxQueuedJobs=1 enforcement without scanning.
	spy.resetCounts()
	_, _, err = h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "job-target-2"}, domain.Job{
		TenantID: "tenant-target", PoolID: pool.ID, SourceID: src.ID, ProfileID: prf.ID,
		Priority: 1, TrustTier: "trusted", HandoffMode: domain.HandoffJITEphemeral, EstimatedUnits: 1, IdempotencyKey: "j-t-2",
	})
	if ce, ok := AsControlError(err); !ok || ce.StatusHint != 429 || ce.Code != ErrCodeQuotaExceeded {
		t.Fatalf("second CreateJob err=%v, want 429 %s", err, ErrCodeQuotaExceeded)
	}
	if spy.scanCounts[domain.KindTenantQuota] != 0 {
		t.Fatalf("quota-exceeded CreateJob scanned KindTenantQuota %d times, want 0", spy.scanCounts[domain.KindTenantQuota])
	}

	// 2. CreateJob for unconfigured tenant: 1 empty index lookup, 0 entity loads, 0 scans.
	spy.resetCounts()
	unconfJob, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "job-unconf-1"}, domain.Job{
		TenantID: "tenant-unconfigured", PoolID: pool.ID, SourceID: src.ID, ProfileID: prf.ID,
		Priority: 1, TrustTier: "trusted", HandoffMode: domain.HandoffJITEphemeral, EstimatedUnits: 1, IdempotencyKey: "j-u-1",
	})
	if err != nil {
		t.Fatalf("CreateJob unconfigured: %v", err)
	}
	if spy.scanCounts[domain.KindTenantQuota] != 0 || spy.listIndexCalls != 1 || len(spy.batchQuotaIDs) != 0 {
		t.Fatalf("CreateJob unconfigured scan=%d listCalls=%d batchQuotaIDs=%v, want 0/1/[]",
			spy.scanCounts[domain.KindTenantQuota], spy.listIndexCalls, spy.batchQuotaIDs)
	}

	// 3. Cancel both jobs and RetryJob: zero Scan(KindTenantQuota) and scoped loads.
	if _, _, err := h.svc.CancelJob(ctx, MutateOptions{IdempotencyKey: "cancel-t-1"}, job1.ID); err != nil {
		t.Fatal(err)
	}
	if _, _, err := h.svc.CancelJob(ctx, MutateOptions{IdempotencyKey: "cancel-u-1"}, unconfJob.ID); err != nil {
		t.Fatal(err)
	}

	spy.resetCounts()
	if _, _, err := h.svc.RetryJob(ctx, MutateOptions{IdempotencyKey: "retry-t-1"}, job1.ID); err != nil {
		t.Fatalf("RetryJob configured: %v", err)
	}
	if spy.scanCounts[domain.KindTenantQuota] != 0 || spy.listIndexCalls != 1 || !slices.Equal(spy.batchQuotaIDs, []string{targetQuota.ID}) {
		t.Fatalf("RetryJob configured scan=%d listCalls=%d batchQuotaIDs=%v, want 0/1/[%s]",
			spy.scanCounts[domain.KindTenantQuota], spy.listIndexCalls, spy.batchQuotaIDs, targetQuota.ID)
	}

	spy.resetCounts()
	if _, _, err := h.svc.RetryJob(ctx, MutateOptions{IdempotencyKey: "retry-u-1"}, unconfJob.ID); err != nil {
		t.Fatalf("RetryJob unconfigured: %v", err)
	}
	if spy.scanCounts[domain.KindTenantQuota] != 0 || spy.listIndexCalls != 1 || len(spy.batchQuotaIDs) != 0 {
		t.Fatalf("RetryJob unconfigured scan=%d listCalls=%d batchQuotaIDs=%v, want 0/1/[]",
			spy.scanCounts[domain.KindTenantQuota], spy.listIndexCalls, spy.batchQuotaIDs)
	}
}

func TestFindTenantQuotaPreservesFirstMatchByIDOrder(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()

	q1, _, err := h.svc.CreateTenantQuota(ctx, MutateOptions{IdempotencyKey: "dup-1"}, domain.TenantQuota{
		TenantID: "tenant-dup", MaxConcurrentJobs: 3, MaxQueuedJobs: 7, MaxBurstSpendUSD24h: 10, MaxAPIRPS: 10, MaxActiveWSStreams: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	q2, _, err := h.svc.CreateTenantQuota(ctx, MutateOptions{IdempotencyKey: "dup-2"}, domain.TenantQuota{
		TenantID: "tenant-dup", MaxConcurrentJobs: 9, MaxQueuedJobs: 99, MaxBurstSpendUSD24h: 10, MaxAPIRPS: 10, MaxActiveWSStreams: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	wantFirst := q1
	if q2.ID < q1.ID {
		wantFirst = q2
	}

	got, found, err := h.svc.findTenantQuota(ctx, "tenant-dup")
	if err != nil || !found || got.ID != wantFirst.ID {
		t.Fatalf("findTenantQuota=(%+v, %v, %v), want %s", got, found, err, wantFirst.ID)
	}
}

func TestTenantQuotaIndexLifecycleImportJournalAndLazyPrune(t *testing.T) {
	var spy *tenantQuotaSpyStore
	h := newTestControlHarness(t, func(_ *Config, d *Dependencies) {
		spy = newTenantQuotaSpyStore(d.Entities.(*memStore))
		d.Entities = spy
		d.Aux = spy
	})
	ctx := context.Background()
	seedPolicy(t, h, domain.DispatchShadow, domain.DedupeDropIfQueued)

	// 1. Create -> Put (reassign tenant_id) -> Delete.
	q, _, err := h.svc.CreateTenantQuota(ctx, MutateOptions{IdempotencyKey: "q-life"}, domain.TenantQuota{
		TenantID: "tenant-a", MaxConcurrentJobs: 2, MaxQueuedJobs: 4, MaxBurstSpendUSD24h: 10, MaxAPIRPS: 10, MaxActiveWSStreams: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	moved := q
	moved.TenantID = "tenant-b"
	qRev2, rev, err := h.svc.PutTenantQuota(ctx, q.ID, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}, moved)
	if err != nil || rev != 2 {
		t.Fatalf("PutTenantQuota move: rev=%d err=%v", rev, err)
	}
	if _, found, err := h.svc.findTenantQuota(ctx, "tenant-a"); err != nil || found {
		t.Fatalf("tenant-a after move: found=%v err=%v, want false", found, err)
	}
	if got, found, err := h.svc.findTenantQuota(ctx, "tenant-b"); err != nil || !found || got.ID != q.ID {
		t.Fatalf("tenant-b after move: got=%+v found=%v err=%v", got, found, err)
	}

	// 2. Config bundle import reassigns tenant-b -> tenant-c and creates a new quota.
	qImport := qRev2
	qImport.TenantID = "tenant-c"
	qImportRaw, err := json.Marshal(qImport)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := h.svc.ImportConfig(ctx, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}, ConfigBundle{
		Resources: []json.RawMessage{qImportRaw},
	}); err != nil {
		t.Fatalf("ImportConfig: %v", err)
	}
	if _, found, err := h.svc.findTenantQuota(ctx, "tenant-b"); err != nil || found {
		t.Fatalf("tenant-b after ImportConfig: found=%v err=%v, want false", found, err)
	}
	if got, found, err := h.svc.findTenantQuota(ctx, "tenant-c"); err != nil || !found || got.ID != q.ID {
		t.Fatalf("tenant-c after ImportConfig: got=%+v found=%v err=%v", got, found, err)
	}

	// 3. Mutation journal replay for PUT and DELETE.
	qC, revC, err := h.svc.GetTenantQuota(ctx, q.ID)
	if err != nil {
		t.Fatal(err)
	}
	prevRaw, _ := json.Marshal(qRev2)
	nextRaw, _ := json.Marshal(qC)
	// Corrupt index by pointing q.ID back to tenant-b, then replay PUT journal.
	if err := h.store.SyncTenantQuotaTenantIndex(ctx, q.ID, "tenant-c", "tenant-b"); err != nil {
		t.Fatal(err)
	}
	putJournal := entityMutationJournal{
		Op: "put", Kind: string(domain.KindTenantQuota), EntityID: q.ID,
		PreviousPayload: prevRaw, ResponsePayload: nextRaw,
	}
	if !journalProjectionPayloadValid(putJournal) {
		t.Fatal("expected tenantQuotaPutProjection payload to be valid")
	}
	if err := replayMutationProjection(ctx, h.svc, putJournal, true); err != nil {
		t.Fatalf("replay PUT journal: %v", err)
	}
	if ids, _, _ := h.store.ListTenantQuotaIDs(ctx, "tenant-c", "", 10); !slices.Equal(ids, []string{q.ID}) {
		t.Fatalf("tenant-c after PUT journal replay=%v, want [%s]", ids, q.ID)
	}
	if ids, _, _ := h.store.ListTenantQuotaIDs(ctx, "tenant-b", "", 10); len(ids) != 0 {
		t.Fatalf("tenant-b after PUT journal replay=%v, want empty", ids)
	}

	// Replay DELETE journal removes q.ID from tenant-c.
	delJournal := entityMutationJournal{
		Op: "delete", Kind: string(domain.KindTenantQuota), EntityID: q.ID,
		PreviousPayload: nextRaw,
	}
	if !journalProjectionPayloadValid(delJournal) {
		t.Fatal("expected tenantQuotaDeleteProjection payload to be valid")
	}
	if err := replayMutationProjection(ctx, h.svc, delJournal, true); err != nil {
		t.Fatalf("replay DELETE journal: %v", err)
	}
	if ids, _, _ := h.store.ListTenantQuotaIDs(ctx, "tenant-c", "", 10); len(ids) != 0 {
		t.Fatalf("tenant-c after DELETE journal replay=%v, want empty", ids)
	}

	// Restore index and delete via CRUD API.
	if err := h.store.SyncTenantQuotaTenantIndex(ctx, q.ID, "", "tenant-c"); err != nil {
		t.Fatal(err)
	}
	if err := h.svc.DeleteTenantQuota(ctx, q.ID, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(fmt.Sprintf(`"rev-%d"`, revC))}}); err != nil {
		t.Fatalf("DeleteTenantQuota: %v", err)
	}
	if ids, _, _ := h.store.ListTenantQuotaIDs(ctx, "tenant-c", "", 10); len(ids) != 0 {
		t.Fatalf("tenant-c after DeleteTenantQuota=%v, want empty", ids)
	}

	// 4. Lazy pruning removes ghost and reassigned IDs; prune error does not fail admission.
	live, _, err := h.svc.CreateTenantQuota(ctx, MutateOptions{IdempotencyKey: "q-live"}, domain.TenantQuota{
		TenantID: "tenant-prune", MaxConcurrentJobs: 5, MaxQueuedJobs: 5, MaxBurstSpendUSD24h: 10, MaxAPIRPS: 10, MaxActiveWSStreams: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	other, _, err := h.svc.CreateTenantQuota(ctx, MutateOptions{IdempotencyKey: "q-other-p"}, domain.TenantQuota{
		TenantID: "tenant-other-p", MaxConcurrentJobs: 5, MaxQueuedJobs: 5, MaxBurstSpendUSD24h: 10, MaxAPIRPS: 10, MaxActiveWSStreams: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	ghostID := "qta_00000000000000000000000001"
	if err := h.store.SyncTenantQuotaTenantIndex(ctx, ghostID, "", "tenant-prune"); err != nil {
		t.Fatal(err)
	}
	if err := h.store.SyncTenantQuotaTenantIndex(ctx, other.ID, "", "tenant-prune"); err != nil {
		t.Fatal(err)
	}

	// Inject transient prune failure: lookup must still succeed and return live.
	spy.pruneErr = errors.New("transient prune error")
	got, found, err := h.svc.findTenantQuota(ctx, "tenant-prune")
	if err != nil || !found || got.ID != live.ID {
		t.Fatalf("findTenantQuota under prune error=(%+v, %v, %v), want %s", got, found, err, live.ID)
	}

	// Clear prune failure: next lookup lazily prunes ghostID (which sorts before live.ID).
	spy.pruneErr = nil
	got, found, err = h.svc.findTenantQuota(ctx, "tenant-prune")
	if err != nil || !found || got.ID != live.ID {
		t.Fatalf("findTenantQuota after prune clear=(%+v, %v, %v), want %s", got, found, err, live.ID)
	}
	idsAfterPrune, _, err := h.store.ListTenantQuotaIDs(ctx, "tenant-prune", "", 10)
	if err != nil || slices.Contains(idsAfterPrune, ghostID) || !slices.Contains(idsAfterPrune, live.ID) {
		t.Fatalf("idsAfterPrune=%v err=%v, want ghostID pruned and liveID retained", idsAfterPrune, err)
	}
}

func BenchmarkFindTenantQuotaAndCreateJob500(b *testing.B) {
	ctx := context.Background()
	h := newTestControlHarness(b)
	seedPolicy(b, h, domain.DispatchShadow, domain.DedupeDropIfQueued)
	pool, _, prf, src, _ := seedBasicInfra(b, h)
	svc := h.svc

	const totalQuotas = 500
	var targetTenant string
	for i := range totalQuotas {
		tenant := fmt.Sprintf("tenant-%04d", i)
		if i == totalQuotas-1 {
			targetTenant = tenant
		}
		_, _, err := svc.CreateTenantQuota(ctx, MutateOptions{IdempotencyKey: fmt.Sprintf("bench-q-%d", i)}, domain.TenantQuota{
			TenantID: tenant, MaxConcurrentJobs: 1000000, MaxQueuedJobs: 1000000, MaxBurstSpendUSD24h: 1000, MaxAPIRPS: 100, MaxActiveWSStreams: 10,
		})
		if err != nil {
			b.Fatal(err)
		}
	}

	b.Run("Before_ScanFindTenantQuota_Configured_500", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			cursor := ""
			found := false
			for {
				page, err := listEntities[domain.TenantQuota](ctx, svc, domain.KindTenantQuota, cursor, svc.cfg.MaxPageLimit)
				if err != nil {
					b.Fatal(err)
				}
				for _, q := range page.Items {
					if q.TenantID == targetTenant {
						found = true
						break
					}
				}
				if found || page.NextCursor == "" {
					break
				}
				cursor = page.NextCursor
			}
			if !found {
				b.Fatal("expected quota")
			}
		}
	})

	b.Run("After_IndexedFindTenantQuota_Configured_500", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			_, found, err := svc.findTenantQuota(ctx, targetTenant)
			if err != nil || !found {
				b.Fatalf("findTenantQuota=(%v, %v)", found, err)
			}
		}
	})

	b.Run("After_IndexedFindTenantQuota_Unconfigured_500", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			_, found, err := svc.findTenantQuota(ctx, "tenant-unconfigured")
			if err != nil || found {
				b.Fatalf("findTenantQuota=(%v, %v)", found, err)
			}
		}
	})

	b.Run("After_CreateJob_DryRun_Configured_500", func(b *testing.B) {
		job := domain.Job{
			TenantID: targetTenant, PoolID: pool.ID, SourceID: src.ID, ProfileID: prf.ID,
			Priority: 1, TrustTier: "trusted", HandoffMode: domain.HandoffJITEphemeral, EstimatedUnits: 1, IdempotencyKey: "bench-cj-c",
		}
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			if _, _, err := svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "bench-cj-c", DryRun: true}, job); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("After_CreateJob_DryRun_Unconfigured_500", func(b *testing.B) {
		job := domain.Job{
			TenantID: "tenant-unconfigured", PoolID: pool.ID, SourceID: src.ID, ProfileID: prf.ID,
			Priority: 1, TrustTier: "trusted", HandoffMode: domain.HandoffJITEphemeral, EstimatedUnits: 1, IdempotencyKey: "bench-cj-u",
		}
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			if _, _, err := svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "bench-cj-u", DryRun: true}, job); err != nil {
				b.Fatal(err)
			}
		}
	})
}
