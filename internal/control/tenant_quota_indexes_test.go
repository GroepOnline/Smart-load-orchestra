package control

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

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
	syncIndexErr   error
	createQuotaErr error
	saveQuotaErr   error
	removeQuotaErr error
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

func (s *tenantQuotaSpyStore) SyncTenantQuotaTenantIndex(ctx context.Context, id, prevTenantID, nextTenantID string) error {
	s.spyMu.Lock()
	err := s.syncIndexErr
	s.spyMu.Unlock()
	if err != nil {
		return err
	}
	return s.memStore.SyncTenantQuotaTenantIndex(ctx, id, prevTenantID, nextTenantID)
}

func (s *tenantQuotaSpyStore) CreateTenantQuota(ctx context.Context, payload json.RawMessage, tenantID string) error {
	s.spyMu.Lock()
	err := s.createQuotaErr
	s.spyMu.Unlock()
	if err != nil {
		return err
	}
	return s.memStore.CreateTenantQuota(ctx, payload, tenantID)
}

func (s *tenantQuotaSpyStore) SaveTenantQuotaWithJournal(ctx context.Context, payload json.RawMessage, ifMatch int64, prevTenantID, nextTenantID, mutationID string, journal json.RawMessage, journalTTL time.Duration, lifecycle string) (int64, error) {
	s.spyMu.Lock()
	err := s.saveQuotaErr
	s.spyMu.Unlock()
	if err != nil {
		return 0, err
	}
	return s.memStore.SaveTenantQuotaWithJournal(ctx, payload, ifMatch, prevTenantID, nextTenantID, mutationID, journal, journalTTL, lifecycle)
}

func (s *tenantQuotaSpyStore) RemoveTenantQuotaWithJournal(ctx context.Context, id string, ifMatch int64, prevTenantID, mutationID string, journal json.RawMessage, journalTTL time.Duration, lifecycle string) error {
	s.spyMu.Lock()
	err := s.removeQuotaErr
	s.spyMu.Unlock()
	if err != nil {
		return err
	}
	return s.memStore.RemoveTenantQuotaWithJournal(ctx, id, ifMatch, prevTenantID, mutationID, journal, journalTTL, lifecycle)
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

func TestTenantQuotaMutationsAreAtomicAndDoNotDriftOnError(t *testing.T) {
	var spy *tenantQuotaSpyStore
	h := newTestControlHarness(t, func(_ *Config, d *Dependencies) {
		spy = newTenantQuotaSpyStore(d.Entities.(*memStore))
		d.Entities = spy
		d.Aux = spy
	})
	ctx := context.Background()

	// Even if standalone SyncTenantQuotaTenantIndex would fail, atomic CRUD
	// updates entity and tenant index in one operation without calling it.
	spy.syncIndexErr = errors.New("standalone index sync must not be called by CRUD")

	// 1. Failed Create leaves neither entity nor tenant index mutated.
	spy.createQuotaErr = errors.New("injected create failure")
	_, _, err := h.svc.CreateTenantQuota(ctx, MutateOptions{IdempotencyKey: "atomic-create-fail"}, domain.TenantQuota{
		TenantID: "tenant-atomic-a", MaxConcurrentJobs: 2, MaxQueuedJobs: 5, MaxBurstSpendUSD24h: 10, MaxAPIRPS: 10, MaxActiveWSStreams: 1,
	})
	if err == nil {
		t.Fatal("CreateTenantQuota succeeded despite injected error")
	}
	if page, listErr := h.svc.ListTenantQuotas(ctx, "", 10); listErr != nil || len(page.Items) != 0 {
		t.Fatalf("ListTenantQuotas after failed create=(%v, %v), want empty", page.Items, listErr)
	}
	if _, found, findErr := h.svc.findTenantQuota(ctx, "tenant-atomic-a"); findErr != nil || found {
		t.Fatalf("findTenantQuota after failed create=(%v, %v), want false", found, findErr)
	}

	// 2. Successful Create commits both entity and tenant index atomically.
	spy.createQuotaErr = nil
	q, rev, err := h.svc.CreateTenantQuota(ctx, MutateOptions{IdempotencyKey: "atomic-create-ok"}, domain.TenantQuota{
		TenantID: "tenant-atomic-a", MaxConcurrentJobs: 2, MaxQueuedJobs: 5, MaxBurstSpendUSD24h: 10, MaxAPIRPS: 10, MaxActiveWSStreams: 1,
	})
	if err != nil || rev != 1 {
		t.Fatalf("CreateTenantQuota=(rev=%d, err=%v), want rev=1 nil", rev, err)
	}
	if got, found, err := h.svc.findTenantQuota(ctx, "tenant-atomic-a"); err != nil || !found || got.ID != q.ID {
		t.Fatalf("findTenantQuota after create=(%+v, %v, %v), want %s", got, found, err, q.ID)
	}

	// 3. Failed Put leaves entity at rev 1 and index on tenant-atomic-a.
	spy.saveQuotaErr = errors.New("injected save failure")
	moved := q
	moved.TenantID = "tenant-atomic-b"
	if _, _, err := h.svc.PutTenantQuota(ctx, q.ID, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}, moved); err == nil {
		t.Fatal("PutTenantQuota succeeded despite injected error")
	}
	if got, gotRev, err := h.svc.GetTenantQuota(ctx, q.ID); err != nil || gotRev != 1 || got.TenantID != "tenant-atomic-a" {
		t.Fatalf("GetTenantQuota after failed put=(%+v, rev=%d, err=%v), want tenant-atomic-a rev=1", got, gotRev, err)
	}
	if _, found, err := h.svc.findTenantQuota(ctx, "tenant-atomic-b"); err != nil || found {
		t.Fatalf("tenant-atomic-b after failed put=(%v, %v), want false", found, err)
	}

	// 4. Successful Put atomically moves index from tenant-atomic-a to tenant-atomic-b.
	spy.saveQuotaErr = nil
	if _, rev, err = h.svc.PutTenantQuota(ctx, q.ID, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}, moved); err != nil || rev != 2 {
		t.Fatalf("PutTenantQuota=(rev=%d, err=%v), want rev=2 nil", rev, err)
	}
	if _, found, err := h.svc.findTenantQuota(ctx, "tenant-atomic-a"); err != nil || found {
		t.Fatalf("tenant-atomic-a after put=(%v, %v), want false", found, err)
	}
	if got, found, err := h.svc.findTenantQuota(ctx, "tenant-atomic-b"); err != nil || !found || got.ID != q.ID {
		t.Fatalf("tenant-atomic-b after put=(%+v, %v, %v), want %s", got, found, err, q.ID)
	}

	// 5. Failed Delete leaves entity and tenant-atomic-b index intact.
	spy.removeQuotaErr = errors.New("injected remove failure")
	if err := h.svc.DeleteTenantQuota(ctx, q.ID, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-2"`)}}); err == nil {
		t.Fatal("DeleteTenantQuota succeeded despite injected error")
	}
	if got, found, err := h.svc.findTenantQuota(ctx, "tenant-atomic-b"); err != nil || !found || got.ID != q.ID {
		t.Fatalf("tenant-atomic-b after failed delete=(%+v, %v, %v), want %s", got, found, err, q.ID)
	}

	// 6. Successful Delete atomically removes both entity and index entry.
	spy.removeQuotaErr = nil
	if err := h.svc.DeleteTenantQuota(ctx, q.ID, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-2"`)}}); err != nil {
		t.Fatalf("DeleteTenantQuota: %v", err)
	}
	if _, found, err := h.svc.findTenantQuota(ctx, "tenant-atomic-b"); err != nil || found {
		t.Fatalf("tenant-atomic-b after delete=(%v, %v), want false", found, err)
	}
}

func TestTenantQuotaJournalExpiryReapedInMemStore(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	store := h.store

	q, rev, err := h.svc.CreateTenantQuota(ctx, MutateOptions{IdempotencyKey: "exp-create"}, domain.TenantQuota{
		TenantID: "tenant-exp", MaxConcurrentJobs: 2, MaxQueuedJobs: 5, MaxBurstSpendUSD24h: 10, MaxAPIRPS: 10, MaxActiveWSStreams: 1,
	})
	if err != nil || rev != 1 {
		t.Fatalf("CreateTenantQuota=(rev=%d, err=%v), want rev=1 nil", rev, err)
	}

	updated := q
	updated.MaxConcurrentJobs = 4
	if _, rev, err = h.svc.PutTenantQuota(ctx, q.ID, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}, updated); err != nil || rev != 2 {
		t.Fatalf("PutTenantQuota=(rev=%d, err=%v), want rev=2 nil", rev, err)
	}
	if err := h.svc.DeleteTenantQuota(ctx, q.ID, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-2"`)}}); err != nil {
		t.Fatalf("DeleteTenantQuota: %v", err)
	}

	// Before TTL elapses, completed journals should not be reaped.
	if reaped, err := store.ReapEntityJournals(ctx, domain.KindTenantQuota, 10); err != nil || reaped != 0 {
		t.Fatalf("ReapEntityJournals before TTL=(%d, %v), want (0, nil)", reaped, err)
	}

	// Once TTL elapses, both put and delete journals must be reaped.
	h.clock.Advance(h.svc.cfg.MutationJournalTTL + time.Second)
	if reaped, err := store.ReapEntityJournals(ctx, domain.KindTenantQuota, 10); err != nil || reaped != 2 {
		t.Fatalf("ReapEntityJournals after TTL=(%d, %v), want (2, nil)", reaped, err)
	}
}

type tenantQuotaFailOutbox struct {
	domain.EventOutbox
	mu      sync.Mutex
	failErr error
}

func (o *tenantQuotaFailOutbox) Append(ctx context.Context, event domain.Event) error {
	o.mu.Lock()
	err := o.failErr
	o.failErr = nil
	o.mu.Unlock()
	if err != nil {
		return err
	}
	return o.EventOutbox.Append(ctx, event)
}

func TestTenantQuotaCrashAfterJournalRecovery(t *testing.T) {
	var outbox *tenantQuotaFailOutbox
	h := newTestControlHarness(t, func(_ *Config, d *Dependencies) {
		outbox = &tenantQuotaFailOutbox{EventOutbox: d.Outbox}
		d.Outbox = outbox
	})
	ctx := context.Background()

	q, rev, err := h.svc.CreateTenantQuota(ctx, MutateOptions{IdempotencyKey: "crash-create"}, domain.TenantQuota{
		TenantID: "tenant-crash-a", MaxConcurrentJobs: 2, MaxQueuedJobs: 5, MaxBurstSpendUSD24h: 10, MaxAPIRPS: 10, MaxActiveWSStreams: 1,
	})
	if err != nil || rev != 1 {
		t.Fatalf("CreateTenantQuota=(rev=%d, err=%v), want rev=1 nil", rev, err)
	}

	// 1. Crash after SaveTenantQuotaWithJournal (before outbox publish) leaves a pending PUT journal.
	moved := q
	moved.TenantID = "tenant-crash-b"
	moved.MaxConcurrentJobs = 6
	putOpts := MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}
	outbox.failErr = errors.New("simulated crash before event publish")
	if _, _, err := h.svc.PutTenantQuota(ctx, q.ID, putOpts, moved); err == nil {
		t.Fatal("expected PutTenantQuota to fail on injected outbox crash")
	}

	// Corrupt secondary index to prove recovery replays the idempotent projection callback.
	if err := h.store.SyncTenantQuotaTenantIndex(ctx, q.ID, "tenant-crash-b", "tenant-crash-a"); err != nil {
		t.Fatal(err)
	}

	// Retry PutTenantQuota with identical precondition: must recover without panicking,
	// re-sync the tenant index, publish the event, and clear the pending journal.
	gotPut, gotRev, err := h.svc.PutTenantQuota(ctx, q.ID, putOpts, moved)
	if err != nil || gotRev != 2 || gotPut.TenantID != "tenant-crash-b" {
		t.Fatalf("PutTenantQuota retry=(%+v, rev=%d, err=%v), want tenant-crash-b rev=2 nil", gotPut, gotRev, err)
	}
	if ids, _, _ := h.store.ListTenantQuotaIDs(ctx, "tenant-crash-a", "", 10); len(ids) != 0 {
		t.Fatalf("tenant-crash-a after PUT recovery=%v, want empty", ids)
	}
	if ids, _, _ := h.store.ListTenantQuotaIDs(ctx, "tenant-crash-b", "", 10); !slices.Equal(ids, []string{q.ID}) {
		t.Fatalf("tenant-crash-b after PUT recovery=%v, want [%s]", ids, q.ID)
	}

	// 2. Crash after RemoveTenantQuotaWithJournal leaves a pending DELETE journal.
	delOpts := MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-2"`)}}
	outbox.failErr = errors.New("simulated crash before delete event publish")
	if err := h.svc.DeleteTenantQuota(ctx, q.ID, delOpts); err == nil {
		t.Fatal("expected DeleteTenantQuota to fail on injected outbox crash")
	}

	// Re-insert stale index entry to prove delete recovery replays the projection callback.
	if err := h.store.SyncTenantQuotaTenantIndex(ctx, q.ID, "", "tenant-crash-b"); err != nil {
		t.Fatal(err)
	}

	// Retry DeleteTenantQuota: must recover without panicking and clear the index + pending journal.
	if err := h.svc.DeleteTenantQuota(ctx, q.ID, delOpts); err != nil {
		t.Fatalf("DeleteTenantQuota retry: %v", err)
	}
	if ids, _, _ := h.store.ListTenantQuotaIDs(ctx, "tenant-crash-b", "", 10); len(ids) != 0 {
		t.Fatalf("tenant-crash-b after DELETE recovery=%v, want empty", ids)
	}
	pending, err := h.store.PendingEntityJournals(ctx, domain.KindTenantQuota, 10)
	if err != nil || len(pending) != 0 {
		t.Fatalf("pending tenant quota journals after recovery=(%d, %v), want 0 nil", len(pending), err)
	}
}
