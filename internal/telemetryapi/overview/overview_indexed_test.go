package overview

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redistest"
)

type fixedClock struct{ t time.Time }

func (c fixedClock) Now() time.Time { return c.t }

type scanOnlyEntityStore struct {
	domain.EntityStore
}

type overviewCmdHook struct {
	single      atomic.Int64
	pipelines   atomic.Int64
	pipelined   atomic.Int64
	hmgetSingle atomic.Int64
	hmgetPipe   atomic.Int64
	zcard       atomic.Int64
	hgetall     atomic.Int64
}

func (h *overviewCmdHook) DialHook(next redis.DialHook) redis.DialHook {
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		return next(ctx, network, addr)
	}
}

func (h *overviewCmdHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		h.single.Add(1)
		switch strings.ToUpper(cmd.Name()) {
		case "HMGET":
			h.hmgetSingle.Add(1)
		case "ZCARD":
			h.zcard.Add(1)
		case "HGETALL":
			h.hgetall.Add(1)
		}
		return next(ctx, cmd)
	}
}

func (h *overviewCmdHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		h.pipelines.Add(1)
		h.pipelined.Add(int64(len(cmds)))
		for _, cmd := range cmds {
			switch strings.ToUpper(cmd.Name()) {
			case "HMGET":
				h.hmgetPipe.Add(1)
			case "ZCARD":
				h.zcard.Add(1)
			case "HGETALL":
				h.hgetall.Add(1)
			}
		}
		return next(ctx, cmds)
	}
}

func (h *overviewCmdHook) reset() {
	h.single.Store(0)
	h.pipelines.Store(0)
	h.pipelined.Store(0)
	h.hmgetSingle.Store(0)
	h.hmgetPipe.Store(0)
	h.zcard.Store(0)
	h.hgetall.Store(0)
}

func (h *overviewCmdHook) totalCommands() int64 {
	return h.single.Load() + h.pipelined.Load()
}

func newOverviewRedisStore(tb testing.TB, now time.Time) (*redistest.Server, *redisstore.EntityStore, *overviewCmdHook) {
	tb.Helper()
	specs := make([]redistest.ScriptSpec, 0, len(redisstore.ControlScripts))
	for _, s := range redisstore.ControlScripts {
		specs = append(specs, redistest.ScriptSpec{Name: s.Name, SHA: s.SHA})
	}
	fake := redistest.NewServer(tb, specs...)
	client := redis.NewClient(&redis.Options{Addr: fake.Addr})
	tb.Cleanup(func() { _ = client.Close() })
	hook := &overviewCmdHook{}
	client.AddHook(hook)
	store, err := redisstore.NewEntityStore(redisstore.NewStandalonePin(client), fixedClock{t: now}, redisstore.Pin{})
	if err != nil {
		tb.Fatalf("NewEntityStore: %v", err)
	}
	return fake, store, hook
}

func seedOverviewDataset(
	tb testing.TB,
	fake *redistest.Server,
	store *redisstore.EntityStore,
	terminalAttempts int,
	resolvedApprovals int,
	pendingApprovals int,
	activeJobs int,
) {
	tb.Helper()
	ctx := context.Background()

	// Seed terminal attempts directly in Valkey (fast for 10k+ records) and then
	// run startup backfills so all Valkey indexes and rollups are consistent.
	attIdxKey, err := redisstore.EntityIndexKey(domain.KindAttempt)
	if err != nil {
		tb.Fatalf("EntityIndexKey attempt: %v", err)
	}
	jobIdxKey, err := redisstore.EntityIndexKey(domain.KindJob)
	if err != nil {
		tb.Fatalf("EntityIndexKey job: %v", err)
	}
	aprIdxKey, err := redisstore.EntityIndexKey(domain.KindApproval)
	if err != nil {
		tb.Fatalf("EntityIndexKey approval: %v", err)
	}

	fake.Mu.Lock()
	for i := range terminalAttempts {
		id := fmt.Sprintf("att_term_%06d", i)
		entKey, err := redisstore.EntitySlotKey(domain.KindAttempt, id)
		if err != nil {
			fake.Mu.Unlock()
			tb.Fatalf("EntitySlotKey %s: %v", id, err)
		}
		var ct *domain.AttemptCacheTelemetry
		if i%2 == 0 {
			ct = &domain.AttemptCacheTelemetry{
				Hits:                4,
				Misses:              1,
				RemoteHits:          1,
				RemoteMisses:        0,
				RemoteDownloadBytes: 512,
				RemoteUploadBytes:   128,
			}
		}
		raw, err := json.Marshal(domain.Attempt{
			ID:             id,
			Revision:       1,
			JobID:          fmt.Sprintf("job_term_%06d", i),
			SystemID:       "sys_01",
			State:          domain.AttemptSucceeded,
			CacheTelemetry: ct,
		})
		if err != nil {
			fake.Mu.Unlock()
			tb.Fatalf("marshal terminal attempt: %v", err)
		}
		fake.Hash(entKey)["id"] = id
		fake.Hash(entKey)["rev"] = "1"
		fake.Hash(entKey)["payload"] = string(raw)
		fake.ZSet(attIdxKey)[id] = 0
	}

	for i := range activeJobs {
		jobID := fmt.Sprintf("job_active_%04d", i)
		jobKey, err := redisstore.EntitySlotKey(domain.KindJob, jobID)
		if err != nil {
			fake.Mu.Unlock()
			tb.Fatalf("EntitySlotKey %s: %v", jobID, err)
		}
		serviceRefs := []string{"postgres"}
		if i%2 == 0 {
			serviceRefs = []string{"postgres", "valkey"}
		}
		jobRaw, err := json.Marshal(domain.Job{
			ID:          jobID,
			Revision:    1,
			State:       domain.JobRunning,
			ServiceRefs: serviceRefs,
		})
		if err != nil {
			fake.Mu.Unlock()
			tb.Fatalf("marshal active job: %v", err)
		}
		fake.Hash(jobKey)["id"] = jobID
		fake.Hash(jobKey)["rev"] = "1"
		fake.Hash(jobKey)["payload"] = string(jobRaw)
		fake.ZSet(jobIdxKey)[jobID] = 0

		attID := fmt.Sprintf("att_active_%04d", i)
		attKey, err := redisstore.EntitySlotKey(domain.KindAttempt, attID)
		if err != nil {
			fake.Mu.Unlock()
			tb.Fatalf("EntitySlotKey %s: %v", attID, err)
		}
		attRaw, err := json.Marshal(domain.Attempt{
			ID:       attID,
			Revision: 1,
			JobID:    jobID,
			SystemID: "sys_01",
			State:    domain.AttemptRunning,
		})
		if err != nil {
			fake.Mu.Unlock()
			tb.Fatalf("marshal active attempt: %v", err)
		}
		fake.Hash(attKey)["id"] = attID
		fake.Hash(attKey)["rev"] = "1"
		fake.Hash(attKey)["payload"] = string(attRaw)
		fake.ZSet(attIdxKey)[attID] = 0
	}

	for i := range resolvedApprovals + pendingApprovals {
		aprID := fmt.Sprintf("apr_%06d", i)
		aprKey, err := redisstore.EntitySlotKey(domain.KindApproval, aprID)
		if err != nil {
			fake.Mu.Unlock()
			tb.Fatalf("EntitySlotKey %s: %v", aprID, err)
		}
		status := domain.ApprovalApproved
		if i >= resolvedApprovals {
			status = domain.ApprovalPending
		}
		aprRaw, err := json.Marshal(domain.Approval{
			ID:       aprID,
			Revision: 1,
			Status:   status,
		})
		if err != nil {
			fake.Mu.Unlock()
			tb.Fatalf("marshal approval: %v", err)
		}
		fake.Hash(aprKey)["id"] = aprID
		fake.Hash(aprKey)["rev"] = "1"
		fake.Hash(aprKey)["payload"] = string(aprRaw)
		fake.ZSet(aprIdxKey)[aprID] = 0
	}
	fake.Mu.Unlock()

	if _, err := store.BackfillJobSecondaryIndexes(ctx, 512); err != nil {
		tb.Fatalf("BackfillJobSecondaryIndexes: %v", err)
	}
	if _, err := store.BackfillApprovalStatusIndexes(ctx, 512); err != nil {
		tb.Fatalf("BackfillApprovalStatusIndexes: %v", err)
	}
	if _, err := store.BackfillAttemptActiveIndex(ctx, 512); err != nil {
		tb.Fatalf("BackfillAttemptActiveIndex: %v", err)
	}
	if _, err := store.BackfillAttemptCacheTelemetryRollup(ctx, 512); err != nil {
		tb.Fatalf("BackfillAttemptCacheTelemetryRollup: %v", err)
	}
}

func TestBuildIndexedUsesValkeyIndexesAndRollupRegression(t *testing.T) {
	now := time.Date(2027, 1, 2, 12, 0, 0, 0, time.UTC)
	fake, store, hook := newOverviewRedisStore(t, now)
	ctx := context.Background()

	seedOverviewDataset(t, fake, store, 10_000, 1_000, 12, 200)

	// Measure indexed overview.Build against 10,000 terminal attempts + 200 active jobs.
	hook.reset()
	gotIndexed, err := Build(ctx, store, 256, now)
	if err != nil {
		t.Fatalf("Build indexed: %v", err)
	}
	indexedTotalCmds := hook.totalCommands()
	indexedSingleHMGet := hook.hmgetSingle.Load()
	indexedPipeHMGet := hook.hmgetPipe.Load()
	indexedZCard := hook.zcard.Load()
	indexedHGetAll := hook.hgetall.Load()

	// Measure full-scan baseline on the exact same dataset.
	hook.reset()
	gotBaseline, err := Build(ctx, &scanOnlyEntityStore{EntityStore: store}, 256, now)
	if err != nil {
		t.Fatalf("Build baseline: %v", err)
	}
	baselineTotalCmds := hook.totalCommands()

	// Exact JSON parity between indexed and full-scan baseline.
	indexedJSON, err := json.Marshal(gotIndexed)
	if err != nil {
		t.Fatalf("marshal indexed overview: %v", err)
	}
	baselineJSON, err := json.Marshal(gotBaseline)
	if err != nil {
		t.Fatalf("marshal baseline overview: %v", err)
	}
	if string(indexedJSON) != string(baselineJSON) {
		t.Fatalf("indexed overview differs from baseline:\nindexed:  %s\nbaseline: %s", indexedJSON, baselineJSON)
	}
	if gotIndexed.PendingApprovals == nil || *gotIndexed.PendingApprovals != 12 {
		t.Fatalf("PendingApprovals = %v, want 12", gotIndexed.PendingApprovals)
	}
	if gotIndexed.ActiveSidecars == nil || *gotIndexed.ActiveSidecars != 300 {
		t.Fatalf("ActiveSidecars = %v, want 300", gotIndexed.ActiveSidecars)
	}
	if gotIndexed.CacheTelemetry == nil || gotIndexed.CacheTelemetry.SampleAttempts != 5000 {
		t.Fatalf("CacheTelemetry = %+v, want SampleAttempts=5000", gotIndexed.CacheTelemetry)
	}

	// Verify indexed path used ZCARD (jobs + pending approvals), HGETALL (rollup),
	// pipelined HMGET (for active attempts + batched active jobs), and zero serial HMGETs.
	if indexedZCard < 5 {
		t.Fatalf("expected >=5 ZCARD commands (4 job states + 1 pending approvals), got %d", indexedZCard)
	}
	if indexedHGetAll != 1 {
		t.Fatalf("expected 1 HGETALL command for cache-telemetry rollup, got %d", indexedHGetAll)
	}
	if indexedSingleHMGet != 0 {
		t.Fatalf("expected 0 serial HMGET commands (LoadJobsBatch must pipeline), got %d", indexedSingleHMGet)
	}
	if indexedPipeHMGet < 200 {
		t.Fatalf("expected pipelined HMGET commands for active attempts and jobs, got %d", indexedPipeHMGet)
	}
	if indexedTotalCmds >= baselineTotalCmds/10 {
		t.Fatalf("indexed command count (%d) not dramatically lower than full-scan baseline (%d)", indexedTotalCmds, baselineTotalCmds)
	}

	// Adding 5,000 more terminal attempts via EntityStore.Create must keep
	// overview.Build command count completely constant!
	for i := range 500 {
		id := fmt.Sprintf("att_extra_%05d", i)
		raw, err := json.Marshal(domain.Attempt{
			ID:       id,
			Revision: 1,
			JobID:    "job_extra",
			SystemID: "sys_01",
			State:    domain.AttemptSucceeded,
			CacheTelemetry: &domain.AttemptCacheTelemetry{
				Hits: 2, Misses: 1, RemoteHits: 1, RemoteMisses: 1,
				RemoteDownloadBytes: 256, RemoteUploadBytes: 64,
			},
		})
		if err != nil {
			t.Fatalf("marshal extra attempt: %v", err)
		}
		if err := store.Create(ctx, domain.KindAttempt, raw); err != nil {
			t.Fatalf("Create extra attempt %s: %v", id, err)
		}
	}

	hook.reset()
	gotAfterGrowth, err := Build(ctx, store, 256, now)
	if err != nil {
		t.Fatalf("Build after history growth: %v", err)
	}
	if got := hook.totalCommands(); got != indexedTotalCmds {
		t.Fatalf("command count changed after terminal attempt growth: before=%d after=%d", indexedTotalCmds, got)
	}
	if gotAfterGrowth.CacheTelemetry == nil || gotAfterGrowth.CacheTelemetry.SampleAttempts != 5500 {
		t.Fatalf("CacheTelemetry after growth = %+v, want SampleAttempts=5500", gotAfterGrowth.CacheTelemetry)
	}
}

type fullIndexedStub struct {
	*stubEntities
	approvalCard    int64
	approvalCardErr error
	rollup          redisstore.AttemptCacheTelemetryRollup
	rollupErr       error
	activeAttempts  []json.RawMessage
	activeErr       error
	batchLoaded     []redisstore.LoadedEntity
	batchErr        error
}

func (s *fullIndexedStub) ApprovalStatusIndexCardinality(_ context.Context, _ domain.ApprovalStatus) (int64, error) {
	if s.approvalCardErr != nil {
		return 0, s.approvalCardErr
	}
	return s.approvalCard, nil
}

func (s *fullIndexedStub) LoadAttemptCacheTelemetryRollup(_ context.Context) (redisstore.AttemptCacheTelemetryRollup, error) {
	if s.rollupErr != nil {
		return redisstore.AttemptCacheTelemetryRollup{}, s.rollupErr
	}
	return s.rollup, nil
}

func (s *fullIndexedStub) ListActiveAttempts(_ context.Context, _ string, _ int) ([]json.RawMessage, string, error) {
	if s.activeErr != nil {
		return nil, "", s.activeErr
	}
	return s.activeAttempts, "", nil
}

func (s *fullIndexedStub) LoadJobsBatch(_ context.Context, _ []string) ([]redisstore.LoadedEntity, error) {
	if s.batchErr != nil {
		return nil, s.batchErr
	}
	return s.batchLoaded, nil
}

func TestBuildIndexedStubErrorsAndValidation(t *testing.T) {
	now := time.Date(2027, 1, 2, 12, 0, 0, 0, time.UTC)
	base := &stubEntities{items: map[domain.EntityKind][]json.RawMessage{}}

	t.Run("approval cardinality error and negative", func(t *testing.T) {
		s := &fullIndexedStub{stubEntities: base, approvalCardErr: errors.New("zcard boom")}
		if _, err := Build(context.Background(), s, 10, now); err == nil {
			t.Fatal("expected error from ApprovalStatusIndexCardinality")
		}
		s.approvalCardErr = nil
		s.approvalCard = -1
		if _, err := Build(context.Background(), s, 10, now); err == nil {
			t.Fatal("expected error for negative approval cardinality")
		}
	})

	t.Run("rollup error and negative sample attempts", func(t *testing.T) {
		s := &fullIndexedStub{stubEntities: base, rollupErr: errors.New("hgetall boom")}
		if _, err := Build(context.Background(), s, 10, now); err == nil {
			t.Fatal("expected error from LoadAttemptCacheTelemetryRollup")
		}
		s.rollupErr = nil
		s.rollup = redisstore.AttemptCacheTelemetryRollup{SampleAttempts: -1}
		if _, err := Build(context.Background(), s, 10, now); err == nil {
			t.Fatal("expected error for negative rollup SampleAttempts")
		}
	})

	t.Run("active attempts error and batch load error", func(t *testing.T) {
		s := &fullIndexedStub{stubEntities: base, activeErr: errors.New("active boom")}
		if _, err := Build(context.Background(), s, 10, now); err == nil {
			t.Fatal("expected error from ListActiveAttempts")
		}
		s.activeErr = nil
		s.activeAttempts = []json.RawMessage{
			mustRaw(t, domain.Attempt{JobID: "job_1", State: domain.AttemptRunning}),
		}
		s.batchErr = errors.New("batch boom")
		if _, err := Build(context.Background(), s, 10, now); err == nil {
			t.Fatal("expected error from LoadJobsBatch")
		}
		s.batchErr = nil
		s.batchLoaded = []redisstore.LoadedEntity{
			{ID: "job_1", Found: false},
		}
		ov, err := Build(context.Background(), s, 10, now)
		if err != nil || ov.ActiveSidecars == nil || *ov.ActiveSidecars != 0 {
			t.Fatalf("missing job in LoadJobsBatch = (%+v, %v), want ActiveSidecars=0", ov, err)
		}
	})
}

func BenchmarkBuildOverview(b *testing.B) {
	now := time.Date(2027, 1, 2, 12, 0, 0, 0, time.UTC)
	fake, store, _ := newOverviewRedisStore(b, now)
	seedOverviewDataset(b, fake, store, 5_000, 500, 10, 200)
	baseline := &scanOnlyEntityStore{EntityStore: store}
	ctx := context.Background()

	b.Run("before_full_scan", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			if _, err := Build(ctx, baseline, 256, now); err != nil {
				b.Fatalf("Build baseline: %v", err)
			}
		}
	})

	b.Run("after_indexed_rollup", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			if _, err := Build(ctx, store, 256, now); err != nil {
				b.Fatalf("Build indexed: %v", err)
			}
		}
	})
}
