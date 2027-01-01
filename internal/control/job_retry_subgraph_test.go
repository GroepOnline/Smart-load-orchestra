package control

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

type countingRetrySubgraphAux struct {
	*memStore

	mu                  sync.Mutex
	lineagePages        int
	indexBatchCalls     int
	dependentCalls      int
	maxLineageLimit     int
	loadBatchCalls      int
	maxLoadBatchSize    int
	loadedByID          map[string]int
	batchAdmissionCalls int
	overrideLineage     func(upstreamJobID, cursor string, limit int) ([]string, string, error)
}

func wrapCountingRetrySubgraphAux(h *testControlHarness) *countingRetrySubgraphAux {
	wrapped := &countingRetrySubgraphAux{memStore: h.store}
	h.svc.deps.Aux = wrapped
	return wrapped
}

func (c *countingRetrySubgraphAux) resetCounters() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.lineagePages = 0
	c.indexBatchCalls = 0
	c.dependentCalls = 0
	c.maxLineageLimit = 0
	c.loadBatchCalls = 0
	c.maxLoadBatchSize = 0
	c.loadedByID = make(map[string]int)
	c.batchAdmissionCalls = 0
}

func (c *countingRetrySubgraphAux) ListDependentJobIDs(ctx context.Context, upstreamJobID, cursor string, limit int) ([]string, string, error) {
	c.mu.Lock()
	c.dependentCalls++
	c.mu.Unlock()
	return c.memStore.ListDependentJobIDs(ctx, upstreamJobID, cursor, limit)
}

func (c *countingRetrySubgraphAux) ListJobDependencyLineage(ctx context.Context, upstreamJobID, cursor string, limit int) ([]string, string, error) {
	c.mu.Lock()
	c.lineagePages++
	if limit > c.maxLineageLimit {
		c.maxLineageLimit = limit
	}
	override := c.overrideLineage
	c.mu.Unlock()
	if override != nil {
		return override(upstreamJobID, cursor, limit)
	}
	return c.memStore.ListJobDependencyLineage(ctx, upstreamJobID, cursor, limit)
}

func (c *countingRetrySubgraphAux) ListJobDependencyIndexBatch(ctx context.Context, reqs []redisstore.JobDependencyScanRequest) ([]redisstore.JobDependencyScanPage, error) {
	c.mu.Lock()
	c.indexBatchCalls++
	for _, req := range reqs {
		if req.Kind == redisstore.JobDependencyIndexLineage {
			c.lineagePages++
			if req.Limit > c.maxLineageLimit {
				c.maxLineageLimit = req.Limit
			}
		} else if req.Kind == redisstore.JobDependencyIndexDownstream {
			c.dependentCalls++
		}
	}
	override := c.overrideLineage
	c.mu.Unlock()
	if override == nil {
		return c.memStore.ListJobDependencyIndexBatch(ctx, reqs)
	}
	pages := make([]redisstore.JobDependencyScanPage, len(reqs))
	for i, req := range reqs {
		if req.Kind == redisstore.JobDependencyIndexLineage {
			members, next, err := override(req.UpstreamJobID, req.Cursor, req.Limit)
			if err != nil {
				return nil, err
			}
			pages[i] = redisstore.JobDependencyScanPage{Members: members, NextCursor: next}
			continue
		}
		members, next, err := c.memStore.ListDependentJobIDs(ctx, req.UpstreamJobID, req.Cursor, req.Limit)
		if err != nil {
			return nil, err
		}
		pages[i] = redisstore.JobDependencyScanPage{Members: members, NextCursor: next}
	}
	return pages, nil
}

func (c *countingRetrySubgraphAux) LoadJobsBatch(ctx context.Context, jobIDs []string) ([]redisstore.LoadedEntity, error) {
	c.mu.Lock()
	c.loadBatchCalls++
	if len(jobIDs) > c.maxLoadBatchSize {
		c.maxLoadBatchSize = len(jobIDs)
	}
	if c.loadedByID == nil {
		c.loadedByID = make(map[string]int)
	}
	for _, id := range jobIDs {
		c.loadedByID[id]++
	}
	c.mu.Unlock()
	return c.memStore.LoadJobsBatch(ctx, jobIDs)
}

func (c *countingRetrySubgraphAux) CreateJobBatchAdmission(ctx context.Context, tenantID string, maxQueued, maxActive int64, entries []redisstore.JobBatchAdmissionEntry) error {
	c.mu.Lock()
	c.batchAdmissionCalls++
	c.mu.Unlock()
	return c.memStore.CreateJobBatchAdmission(ctx, tenantID, maxQueued, maxActive, entries)
}

func seedHistoricalLineageChild(t *testing.T, h *testControlHarness, poolID, sourceID, profileID, tenantID, rootID string, state domain.JobState, idx int) string {
	t.Helper()
	childID, err := h.svc.deps.IDs.NewEntityID(domain.KindJob)
	if err != nil {
		t.Fatalf("NewEntityID: %v", err)
	}
	job := makeDepJob(poolID, sourceID, profileID, tenantID, fmt.Sprintf("hist-child-%d", idx), []domain.JobDependency{{JobID: rootID}})
	job.ID = childID
	job.State = state
	job.Revision = 1
	job.CreatedAt = h.clock.Now()
	job.UpdatedAt = h.clock.Now()
	raw, err := json.Marshal(job)
	if err != nil {
		t.Fatalf("marshal child job: %v", err)
	}
	h.store.mu.Lock()
	if h.store.entities[domain.KindJob] == nil {
		h.store.entities[domain.KindJob] = make(map[string]memEntry)
	}
	h.store.entities[domain.KindJob][childID] = memEntry{rev: 1, payload: raw}
	if h.store.jobDepsLineage == nil {
		h.store.jobDepsLineage = make(map[string]map[string]struct{})
	}
	if h.store.jobDepsLineage[rootID] == nil {
		h.store.jobDepsLineage[rootID] = make(map[string]struct{})
	}
	h.store.jobDepsLineage[rootID][childID] = struct{}{}
	h.store.mu.Unlock()
	return childID
}

func TestRetryJobSubgraphSmallDiamondSuccess(t *testing.T) {
	ctx := context.Background()
	h, poolID, sourceID, profileID := setupJobDepsHarness(t)
	counters := wrapCountingRetrySubgraphAux(h)

	makeJob := func(idem string) domain.Job {
		return makeDepJob(poolID, sourceID, profileID, "tenant-a", idem, nil)
	}

	// Small diamond: A -> B, A -> C, B -> D, C -> D.
	batchRes, err := h.svc.CreateJobBatch(ctx, MutateOptions{IdempotencyKey: "diamond-1", TenantID: "tenant-a"}, JobBatchRequest{
		Items: []JobBatchItem{
			{Key: "a", Job: makeJob("dia-a")},
			{Key: "b", Job: makeJob("dia-b"), DependsOn: []JobBatchDependency{{BatchKey: "a"}}},
			{Key: "c", Job: makeJob("dia-c"), DependsOn: []JobBatchDependency{{BatchKey: "a"}}},
			{
				Key: "d",
				Job: makeJob("dia-d"),
				DependsOn: []JobBatchDependency{
					{BatchKey: "b", ArtifactInputs: []domain.ArtifactInput{{Path: "b.out", Dest: "in/b.out", Required: true}}},
					{BatchKey: "c", ArtifactInputs: []domain.ArtifactInput{{Path: "c.out", Dest: "in/c.out", Required: true}}},
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("CreateJobBatch(diamond): %v", err)
	}
	byKey := map[string]domain.Job{}
	for _, item := range batchRes.Items {
		byKey[item.Key] = item.Job
	}
	jobA, jobB, jobC, jobD := byKey["a"], byKey["b"], byKey["c"], byKey["d"]

	transitionJobState(t, h, jobA.ID, domain.JobFailed)
	transitionJobState(t, h, jobB.ID, domain.JobCancelled)
	transitionJobState(t, h, jobC.ID, domain.JobCancelled)
	transitionJobState(t, h, jobD.ID, domain.JobCancelled)

	counters.resetCounters()
	res, err := h.svc.RetryJobSubgraph(ctx, MutateOptions{IdempotencyKey: "retry-diamond-a", TenantID: "tenant-a"}, jobA.ID)
	if err != nil {
		t.Fatalf("RetryJobSubgraph(diamond): %v", err)
	}
	if len(res.Items) != 4 {
		t.Fatalf("len(items)=%d, want 4", len(res.Items))
	}
	retried := map[string]domain.Job{}
	for _, item := range res.Items {
		retried[item.SourceJobID] = item.Job
	}
	newA, newB, newC, newD := retried[jobA.ID], retried[jobB.ID], retried[jobC.ID], retried[jobD.ID]
	if res.RootJobID != newA.ID {
		t.Fatalf("RootJobID=%s, want %s", res.RootJobID, newA.ID)
	}
	if len(newD.DependsOn) != 2 {
		t.Fatalf("retried D depends_on=%+v, want 2 dependencies", newD.DependsOn)
	}
	depIDs := map[string]int{}
	for _, dep := range newD.DependsOn {
		depIDs[dep.JobID] = len(dep.ArtifactInputs)
	}
	if depIDs[newB.ID] != 1 || depIDs[newC.ID] != 1 {
		t.Fatalf("retried D deps=%+v, want remapped B=%s and C=%s with artifact inputs", depIDs, newB.ID, newC.ID)
	}
	if counters.maxLoadBatchSize > retrySubgraphLineagePageSize {
		t.Fatalf("maxLoadBatchSize=%d exceeds page size %d", counters.maxLoadBatchSize, retrySubgraphLineagePageSize)
	}
	// D is reached from both B and C, but visited deduplicates it so B, C, and D are each loaded once.
	for _, id := range []string{jobB.ID, jobC.ID, jobD.ID} {
		if got := counters.loadedByID[id]; got != 1 {
			t.Fatalf("loadedByID[%s]=%d, want 1", id, got)
		}
	}
	if counters.batchAdmissionCalls != 1 {
		t.Fatalf("batchAdmissionCalls=%d, want 1", counters.batchAdmissionCalls)
	}
}

func TestRetryJobSubgraphMultiPageMostlyIneligibleWithinBudget(t *testing.T) {
	ctx := context.Background()
	h, poolID, sourceID, profileID := setupJobDepsHarness(t)
	counters := wrapCountingRetrySubgraphAux(h)

	root, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "mp-root", TenantID: "tenant-a"}, makeDepJob(poolID, sourceID, profileID, "tenant-a", "mp-root", nil))
	if err != nil {
		t.Fatalf("CreateJob(root): %v", err)
	}
	root = transitionJobState(t, h, root.ID, domain.JobFailed)

	// Seed 200 historical children across 4 pages (page size 64):
	// 198 ineligible (succeeded or other tenant) + 2 eligible cancelled children.
	const totalChildren = retrySubgraphLineagePageSize*3 + 8 // 200 -> 4 pages
	var eligibleIDs []string
	for i := range totalChildren {
		state := domain.JobSucceeded
		tenant := "tenant-a"
		switch i {
		case 3, totalChildren - 2:
			state = domain.JobCancelled
		case 10:
			state = domain.JobCancelled
			tenant = "tenant-other"
		}
		id := seedHistoricalLineageChild(t, h, poolID, sourceID, profileID, tenant, root.ID, state, i)
		if state == domain.JobCancelled && tenant == "tenant-a" {
			eligibleIDs = append(eligibleIDs, id)
		}
	}

	counters.resetCounters()
	res, err := h.svc.RetryJobSubgraph(ctx, MutateOptions{IdempotencyKey: "retry-mp-ok", TenantID: "tenant-a"}, root.ID)
	if err != nil {
		t.Fatalf("RetryJobSubgraph(multi-page): %v", err)
	}
	if len(res.Items) != 3 {
		t.Fatalf("len(items)=%d, want 3 (root + 2 cancelled children)", len(res.Items))
	}
	gotSources := map[string]bool{}
	for _, item := range res.Items {
		gotSources[item.SourceJobID] = true
	}
	if !gotSources[root.ID] || !gotSources[eligibleIDs[0]] || !gotSources[eligibleIDs[1]] {
		t.Fatalf("unexpected retried sources=%v, want root=%s and eligible=%v", gotSources, root.ID, eligibleIDs)
	}
	if counters.lineagePages < 4 {
		t.Fatalf("lineagePages=%d, want >= 4 for multi-page scan", counters.lineagePages)
	}
	if counters.maxLineageLimit > retrySubgraphLineagePageSize {
		t.Fatalf("maxLineageLimit=%d exceeds page size %d", counters.maxLineageLimit, retrySubgraphLineagePageSize)
	}
	if counters.maxLoadBatchSize > retrySubgraphLineagePageSize {
		t.Fatalf("maxLoadBatchSize=%d exceeds single-page cap %d", counters.maxLoadBatchSize, retrySubgraphLineagePageSize)
	}
	if counters.batchAdmissionCalls != 1 {
		t.Fatalf("batchAdmissionCalls=%d, want 1", counters.batchAdmissionCalls)
	}
}

func TestRetryJobSubgraphOverflowScannedIDsZeroWrites(t *testing.T) {
	ctx := context.Background()
	h, poolID, sourceID, profileID := setupJobDepsHarness(t)
	counters := wrapCountingRetrySubgraphAux(h)

	root, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "ovf-root", TenantID: "tenant-a"}, makeDepJob(poolID, sourceID, profileID, "tenant-a", "ovf-root", nil))
	if err != nil {
		t.Fatalf("CreateJob(root): %v", err)
	}
	root = transitionJobState(t, h, root.ID, domain.JobFailed)

	// Seed more than maxRetrySubgraphScannedLineageIDs historical children, ALL ineligible (succeeded).
	const totalChildren = maxRetrySubgraphScannedLineageIDs + 25
	for i := range totalChildren {
		seedHistoricalLineageChild(t, h, poolID, sourceID, profileID, "tenant-a", root.ID, domain.JobSucceeded, i)
	}

	h.store.mu.Lock()
	jobsBefore := len(h.store.entities[domain.KindJob])
	h.store.mu.Unlock()
	counters.resetCounters()

	_, err = h.svc.RetryJobSubgraph(ctx, MutateOptions{IdempotencyKey: "retry-ovf-ids", TenantID: "tenant-a"}, root.ID)
	if controlErrorCode(err) != ErrCodeUnprocessable {
		t.Fatalf("expected ErrCodeUnprocessable on scanned-ID overflow, got %v", err)
	}
	if !strings.Contains(err.Error(), "incomplete") {
		t.Fatalf("expected explicit incomplete scan error, got %v", err)
	}
	maxExpectedPages := maxRetrySubgraphScannedLineageIDs / retrySubgraphLineagePageSize
	if counters.lineagePages > maxExpectedPages {
		t.Fatalf("lineagePages=%d exceeded bounded scan pages %d", counters.lineagePages, maxExpectedPages)
	}
	if counters.maxLoadBatchSize > retrySubgraphLineagePageSize {
		t.Fatalf("maxLoadBatchSize=%d exceeds single-page cap %d", counters.maxLoadBatchSize, retrySubgraphLineagePageSize)
	}
	if counters.batchAdmissionCalls != 0 {
		t.Fatalf("batchAdmissionCalls=%d, want 0 writes on overflow", counters.batchAdmissionCalls)
	}
	h.store.mu.Lock()
	jobsAfter := len(h.store.entities[domain.KindJob])
	h.store.mu.Unlock()
	if jobsAfter != jobsBefore {
		t.Fatalf("job count changed from %d to %d on overflow; want zero writes", jobsBefore, jobsAfter)
	}
}

func TestRetryJobSubgraphOverflowPageLimitZeroWrites(t *testing.T) {
	ctx := context.Background()
	h, poolID, sourceID, profileID := setupJobDepsHarness(t)
	counters := wrapCountingRetrySubgraphAux(h)

	root, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "ovf-pages-root", TenantID: "tenant-a"}, makeDepJob(poolID, sourceID, profileID, "tenant-a", "ovf-pages-root", nil))
	if err != nil {
		t.Fatalf("CreateJob(root): %v", err)
	}
	root = transitionJobState(t, h, root.ID, domain.JobFailed)

	// Return 1 ineligible child per page with a non-empty cursor to trip maxRetrySubgraphLineagePages
	// before hitting maxRetrySubgraphScannedLineageIDs.
	childID := seedHistoricalLineageChild(t, h, poolID, sourceID, profileID, "tenant-a", root.ID, domain.JobSucceeded, 0)
	pageNum := 0
	counters.overrideLineage = func(_, _ string, _ int) ([]string, string, error) {
		pageNum++
		return []string{childID}, fmt.Sprintf("cursor-%04d", pageNum), nil
	}

	h.store.mu.Lock()
	jobsBefore := len(h.store.entities[domain.KindJob])
	h.store.mu.Unlock()
	counters.resetCounters()

	_, err = h.svc.RetryJobSubgraph(ctx, MutateOptions{IdempotencyKey: "retry-ovf-pages", TenantID: "tenant-a"}, root.ID)
	if controlErrorCode(err) != ErrCodeUnprocessable {
		t.Fatalf("expected ErrCodeUnprocessable on page-limit overflow, got %v", err)
	}
	if !strings.Contains(err.Error(), "pages") {
		t.Fatalf("expected explicit page-limit error, got %v", err)
	}
	if counters.lineagePages != maxRetrySubgraphLineagePages {
		t.Fatalf("lineagePages=%d, want %d", counters.lineagePages, maxRetrySubgraphLineagePages)
	}
	if counters.maxLoadBatchSize > retrySubgraphLineagePageSize {
		t.Fatalf("maxLoadBatchSize=%d exceeds single-page cap %d", counters.maxLoadBatchSize, retrySubgraphLineagePageSize)
	}
	if counters.batchAdmissionCalls != 0 {
		t.Fatalf("batchAdmissionCalls=%d, want 0 writes on overflow", counters.batchAdmissionCalls)
	}
	h.store.mu.Lock()
	jobsAfter := len(h.store.entities[domain.KindJob])
	h.store.mu.Unlock()
	if jobsAfter != jobsBefore {
		t.Fatalf("job count changed from %d to %d on overflow; want zero writes", jobsBefore, jobsAfter)
	}
}

func TestRetryJobSubgraph64JobBatchedRoundTrips(t *testing.T) {
	ctx := context.Background()
	h, poolID, sourceID, profileID := setupJobDepsHarness(t)
	counters := wrapCountingRetrySubgraphAux(h)

	// 1 + 3 + 12 + 24 + 24 = 64 jobs across 4 downstream hops.
	root, wantNodes := seedFanoutDAG(t, h, poolID, sourceID, profileID, "retry-64", domain.JobFailed, domain.JobCancelled, []int{3, 12, 24, 24})

	// Verify collectCancelledDownstreamSubgraph issues O(depth) lineage-batch and LoadJobsBatch calls.
	counters.resetCounters()
	collected, err := h.svc.collectCancelledDownstreamSubgraph(ctx, root)
	if err != nil {
		t.Fatalf("collectCancelledDownstreamSubgraph(64-job): %v", err)
	}
	if len(collected) != wantNodes {
		t.Fatalf("len(collected) = %d, want %d", len(collected), wantNodes)
	}
	// 4 hops + 1 leaf-confirmation level = 5 batched lineage calls; 4 levels with children = 4 LoadJobsBatch calls.
	if counters.indexBatchCalls != 5 {
		t.Fatalf("collect indexBatchCalls = %d, want 5 (O(depth) batched lineage scans)", counters.indexBatchCalls)
	}
	if counters.loadBatchCalls != 4 {
		t.Fatalf("collect loadBatchCalls = %d, want 4 (one LoadJobsBatch per depth level)", counters.loadBatchCalls)
	}

	// Verify end-to-end RetryJobSubgraph admits all 64 replacement jobs in 1 batch admission.
	counters.resetCounters()
	res, err := h.svc.RetryJobSubgraph(ctx, MutateOptions{IdempotencyKey: "retry-64-batched", TenantID: "tenant-a"}, root.ID)
	if err != nil {
		t.Fatalf("RetryJobSubgraph(64-job): %v", err)
	}
	if len(res.Items) != wantNodes {
		t.Fatalf("len(items) = %d, want %d", len(res.Items), wantNodes)
	}
	if counters.indexBatchCalls != 5 {
		t.Fatalf("RetryJobSubgraph indexBatchCalls = %d, want 5 (O(depth) batched lineage scans)", counters.indexBatchCalls)
	}
	if counters.batchAdmissionCalls != 1 {
		t.Fatalf("batchAdmissionCalls = %d, want 1", counters.batchAdmissionCalls)
	}
}
