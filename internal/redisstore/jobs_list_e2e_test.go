package redisstore_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/control"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

type roundTripCounterHook struct {
	roundTrips atomic.Int64
	commands   atomic.Int64

	mu       sync.Mutex
	cmdCount map[string]int64
}

func newRoundTripCounterHook() *roundTripCounterHook {
	return &roundTripCounterHook{cmdCount: make(map[string]int64)}
}

func (h *roundTripCounterHook) reset() {
	h.roundTrips.Store(0)
	h.commands.Store(0)
	h.mu.Lock()
	clear(h.cmdCount)
	h.mu.Unlock()
}

func (h *roundTripCounterHook) countOf(cmdName string) int64 {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.cmdCount[strings.ToLower(cmdName)]
}

func (h *roundTripCounterHook) DialHook(next redis.DialHook) redis.DialHook {
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		return next(ctx, network, addr)
	}
}

func (h *roundTripCounterHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		h.roundTrips.Add(1)
		h.commands.Add(1)
		h.mu.Lock()
		h.cmdCount[strings.ToLower(cmd.Name())]++
		h.mu.Unlock()
		return next(ctx, cmd)
	}
}

func (h *roundTripCounterHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		h.roundTrips.Add(1)
		h.commands.Add(int64(len(cmds)))
		h.mu.Lock()
		for _, cmd := range cmds {
			h.cmdCount[strings.ToLower(cmd.Name())]++
		}
		h.mu.Unlock()
		return next(ctx, cmds)
	}
}

func seedFilteredJobsFast(tb testing.TB, env *jobIndexE2EEnv, startSeq, count int, tenantID, poolID string, repoID int64, state domain.JobState) []string {
	tb.Helper()
	ctx := context.Background()
	idxKey, err := redisstore.EntityIndexKey(domain.KindJob)
	if err != nil {
		tb.Fatal(err)
	}
	stateKey, err := redisstore.JobStateIndexKey(state)
	if err != nil {
		tb.Fatal(err)
	}
	tenantKey, err := redisstore.JobTenantIndexKey(tenantID)
	if err != nil {
		tb.Fatal(err)
	}
	repoKey, err := redisstore.JobRepositoryIndexKey(repoID)
	if err != nil {
		tb.Fatal(err)
	}
	poolKey, err := redisstore.JobPoolIndexKey(poolID)
	if err != nil {
		tb.Fatal(err)
	}

	now := env.clock.Now()
	ids := make([]string, 0, count)
	const chunkSize = 200
	for offset := 0; offset < count; offset += chunkSize {
		end := min(offset+chunkSize, count)
		pipe := env.client.Pipeline()
		for i := offset; i < end; i++ {
			seq := startSeq + i
			id := fmt.Sprintf("job_01J000000000000000%08d", seq)
			ids = append(ids, id)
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
				TenantID:       tenantID,
				SourceID:       env.source.ID,
				PoolID:         poolID,
				ProfileID:      env.profile.ID,
				HandoffMode:    domain.HandoffJITEphemeral,
				Priority:       10,
				TrustTier:      "trusted",
				State:          state,
				IdempotencyKey: fmt.Sprintf("filtered-%d", seq),
				EstimatedUnits: 1,
				Impact: &domain.JobImpact{
					WorkloadID:       fmt.Sprintf("org/repo:job-%d", seq),
					WorkloadVersion:  "1",
					Repo:             "org/repo",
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
				},
			}
			raw, err := json.Marshal(job)
			if err != nil {
				tb.Fatal(err)
			}
			pipe.HSet(ctx, entKey, "rev", "2", "payload", string(raw), "lifecycle", "1")
			member := redis.Z{Score: 0, Member: id}
			pipe.ZAdd(ctx, idxKey, member)
			pipe.ZAdd(ctx, stateKey, member)
			pipe.ZAdd(ctx, tenantKey, member)
			pipe.ZAdd(ctx, repoKey, member)
			pipe.ZAdd(ctx, poolKey, member)
		}
		if _, err := pipe.Exec(ctx); err != nil {
			tb.Fatal(err)
		}
	}
	return ids
}

func BenchmarkListJobsFiltered(b *testing.B) {
	const (
		historicalCount = 2000
		activeCount     = 10
		repoID          = int64(4242)
	)

	b.Run("SingleFilter_Limit100", func(b *testing.B) {
		env := setupJobIndexE2E(b)
		hook := newRoundTripCounterHook()
		env.client.AddHook(hook)
		ctx := context.Background()

		seedFilteredJobsFast(b, env, 1, 500, "t-bench", env.pool.ID, repoID, domain.JobSucceeded)
		repo := repoID
		filter := control.JobListFilter{RepositoryID: &repo}

		b.ReportAllocs()
		b.ResetTimer()
		hook.reset()
		for i := 0; i < b.N; i++ {
			page, err := env.svc.ListJobs(ctx, filter, "", 100)
			if err != nil {
				b.Fatal(err)
			}
			if len(page.Items) != 100 || page.NextCursor == "" {
				b.Fatalf("unexpected page len=%d next=%q", len(page.Items), page.NextCursor)
			}
		}
		b.ReportMetric(float64(hook.roundTrips.Load())/float64(b.N), "roundtrips/op")
		b.ReportMetric(float64(hook.commands.Load())/float64(b.N), "cmds/op")
	})

	b.Run("MultiFilter_ActiveOverHistorical", func(b *testing.B) {
		env := setupJobIndexE2E(b)
		hook := newRoundTripCounterHook()
		env.client.AddHook(hook)
		ctx := context.Background()

		seedFilteredJobsFast(b, env, 1, historicalCount, "t-bench", env.pool.ID, repoID, domain.JobSucceeded)
		seedFilteredJobsFast(b, env, historicalCount+1, activeCount, "t-bench", env.pool.ID, repoID, domain.JobRunning)
		poolID := env.pool.ID
		state := domain.JobRunning
		filter := control.JobListFilter{PoolID: &poolID, State: &state}

		b.ReportAllocs()
		b.ResetTimer()
		hook.reset()
		for i := 0; i < b.N; i++ {
			page, err := env.svc.ListJobs(ctx, filter, "", 20)
			if err != nil {
				b.Fatal(err)
			}
			if len(page.Items) != activeCount {
				b.Fatalf("unexpected page len=%d, want %d", len(page.Items), activeCount)
			}
		}
		b.ReportMetric(float64(hook.roundTrips.Load())/float64(b.N), "roundtrips/op")
		b.ReportMetric(float64(hook.commands.Load())/float64(b.N), "cmds/op")
	})

	b.Run("MultiFilter_EmptyIndexShortCircuit", func(b *testing.B) {
		env := setupJobIndexE2E(b)
		hook := newRoundTripCounterHook()
		env.client.AddHook(hook)
		ctx := context.Background()

		seedFilteredJobsFast(b, env, 1, historicalCount, "t-bench", env.pool.ID, repoID, domain.JobSucceeded)
		poolID := env.pool.ID
		state := domain.JobReconciling
		filter := control.JobListFilter{PoolID: &poolID, State: &state}

		b.ReportAllocs()
		b.ResetTimer()
		hook.reset()
		for i := 0; i < b.N; i++ {
			page, err := env.svc.ListJobs(ctx, filter, "", 20)
			if err != nil {
				b.Fatal(err)
			}
			if len(page.Items) != 0 {
				b.Fatalf("unexpected page len=%d, want 0", len(page.Items))
			}
		}
		b.ReportMetric(float64(hook.roundTrips.Load())/float64(b.N), "roundtrips/op")
		b.ReportMetric(float64(hook.commands.Load())/float64(b.N), "cmds/op")
	})
}

func TestListJobsFilteredRoundTripsAndParity(t *testing.T) {
	env := setupJobIndexE2E(t)
	hook := newRoundTripCounterHook()
	env.client.AddHook(hook)
	ctx := context.Background()

	// Seed 150 historical succeeded jobs and 5 active running jobs in the same pool/repo/tenant.
	const repoID = int64(7701)
	histIDs := seedFilteredJobsFast(t, env, 1, 150, "t-e2e", env.pool.ID, repoID, domain.JobSucceeded)
	runIDs := seedFilteredJobsFast(t, env, 151, 5, "t-e2e", env.pool.ID, repoID, domain.JobRunning)
	allRepoIDs := append(slices.Clone(histIDs), runIDs...)
	slices.Sort(allRepoIDs)
	slices.Sort(runIDs)

	// (a) Single-filter limit=100 issues <= 2 Valkey round-trips (1 ZRangeArgs + 1 pipelined HMGet, 0 ZCARD).
	repo := repoID
	hook.reset()
	page1, err := env.svc.ListJobs(ctx, control.JobListFilter{RepositoryID: &repo}, "", 100)
	if err != nil {
		t.Fatalf("single-filter page1: %v", err)
	}
	if len(page1.Items) != 100 || page1.NextCursor == "" {
		t.Fatalf("page1 len=%d next=%q, want 100 and non-empty cursor", len(page1.Items), page1.NextCursor)
	}
	if rt := hook.roundTrips.Load(); rt > 2 {
		t.Fatalf("single-filter limit=100 issued %d round-trips, want <= 2", rt)
	}
	if zcards := hook.countOf("zcard"); zcards != 0 {
		t.Fatalf("single-filter issued %d ZCARD commands, want 0", zcards)
	}
	if hmgets := hook.countOf("hmget"); hmgets != 101 {
		t.Fatalf("single-filter issued %d HMGET commands in pipeline, want 101", hmgets)
	}

	// Verify pagination parity across page 1 + page 2 covers all 155 jobs in exact lex order.
	page2, err := env.svc.ListJobs(ctx, control.JobListFilter{RepositoryID: &repo}, page1.NextCursor, 100)
	if err != nil {
		t.Fatalf("single-filter page2: %v", err)
	}
	if len(page2.Items) != 55 || page2.NextCursor != "" {
		t.Fatalf("page2 len=%d next=%q, want 55 and empty cursor", len(page2.Items), page2.NextCursor)
	}
	gotAll := make([]string, 0, len(allRepoIDs))
	for _, it := range append(page1.Items, page2.Items...) {
		gotAll = append(gotAll, it.ID)
	}
	if !slices.Equal(gotAll, allRepoIDs) {
		t.Fatalf("paginated single-filter IDs mismatch (got %d, want %d)", len(gotAll), len(allRepoIDs))
	}

	// (b) Multi-filter pool_id=P&state=running picks :idx:state:running (5 items) over :idx:pool:P (155 items).
	poolID := env.pool.ID
	stRunning := domain.JobRunning
	hook.reset()
	activePage, err := env.svc.ListJobs(ctx, control.JobListFilter{PoolID: &poolID, State: &stRunning}, "", 20)
	if err != nil {
		t.Fatalf("multi-filter running: %v", err)
	}
	if len(activePage.Items) != len(runIDs) || activePage.NextCursor != "" {
		t.Fatalf("activePage len=%d next=%q, want %d and empty", len(activePage.Items), activePage.NextCursor, len(runIDs))
	}
	if rt := hook.roundTrips.Load(); rt != 3 {
		t.Fatalf("multi-filter running issued %d round-trips, want 3 (ZCARD pipe + ZRangeArgs + HMGet pipe)", rt)
	}
	if zcards := hook.countOf("zcard"); zcards != 2 {
		t.Fatalf("multi-filter running issued %d ZCARD commands, want 2", zcards)
	}
	if hmgets := hook.countOf("hmget"); hmgets != int64(len(runIDs)) {
		t.Fatalf("multi-filter running issued %d HMGET commands, want %d (must scan :idx:state:running, not :idx:pool:P)", hmgets, len(runIDs))
	}

	// (c) Empty index short-circuits after 1 ZCARD pipeline round-trip with 0 scan and 0 HMGet commands.
	stCancelled := domain.JobCancelled
	hook.reset()
	emptyPage, err := env.svc.ListJobs(ctx, control.JobListFilter{PoolID: &poolID, State: &stCancelled}, "", 20)
	if err != nil {
		t.Fatalf("empty multi-filter: %v", err)
	}
	if len(emptyPage.Items) != 0 || emptyPage.Items == nil || emptyPage.NextCursor != "" {
		t.Fatalf("emptyPage = %#v, want empty non-nil Items", emptyPage)
	}
	if rt := hook.roundTrips.Load(); rt != 1 {
		t.Fatalf("empty short-circuit issued %d round-trips, want 1", rt)
	}
	if hmgets := hook.countOf("hmget"); hmgets != 0 {
		t.Fatalf("empty short-circuit issued %d HMGET commands, want 0", hmgets)
	}
	if zranges := hook.countOf("zrange") + hook.countOf("zrangebylex"); zranges != 0 {
		t.Fatalf("empty short-circuit issued %d ZRANGE commands, want 0", zranges)
	}

	// (d) Stale-ID pruning + cursor pagination parity on multi-filter query.
	stateKey, err := redisstore.JobStateIndexKey(domain.JobRunning)
	if err != nil {
		t.Fatal(err)
	}
	staleMissing := "job_01J00000000000000000009999"
	staleDrifted := histIDs[0] // succeeded job injected into :idx:state:running
	if err := env.client.ZAdd(ctx, stateKey,
		redis.Z{Score: 0, Member: staleMissing},
		redis.Z{Score: 0, Member: staleDrifted},
	).Err(); err != nil {
		t.Fatal(err)
	}

	var pagedRunning []string
	cursor := ""
	for range 10 {
		p, err := env.svc.ListJobs(ctx, control.JobListFilter{PoolID: &poolID, State: &stRunning}, cursor, 2)
		if err != nil {
			t.Fatalf("paginated multi-filter cursor=%q: %v", cursor, err)
		}
		for _, item := range p.Items {
			pagedRunning = append(pagedRunning, item.ID)
		}
		if p.NextCursor == "" {
			break
		}
		cursor = p.NextCursor
	}
	if !slices.Equal(pagedRunning, runIDs) {
		t.Fatalf("paginated multi-filter IDs = %v, want %v", pagedRunning, runIDs)
	}
	// Both stale members must have been lazily pruned from :idx:state:running.
	remaining, _, err := env.entities.ListJobFilterIDs(ctx, redisstore.JobFilterIndex{Kind: redisstore.JobFilterState, State: domain.JobRunning}, "", 50)
	if err != nil {
		t.Fatal(err)
	}
	if slices.Contains(remaining, staleMissing) || slices.Contains(remaining, staleDrifted) {
		t.Fatalf("stale members survived lazy prune: %v", remaining)
	}
}
