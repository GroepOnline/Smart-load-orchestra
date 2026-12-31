package nodeapi

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redistest"
)

type reaperBatchPipelineHook struct {
	zrangePipelines atomic.Int64
	hgetPipelines   atomic.Int64
	zremPipelines   atomic.Int64
}

func (h *reaperBatchPipelineHook) DialHook(next redis.DialHook) redis.DialHook { return next }

func (h *reaperBatchPipelineHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook { return next }

func (h *reaperBatchPipelineHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		var sawZRange, sawHGetAll, sawZRem bool
		for _, cmd := range cmds {
			switch strings.ToLower(cmd.Name()) {
			case "zrangebyscore":
				sawZRange = true
			case "hgetall":
				sawHGetAll = true
			case "zrem":
				sawZRem = true
			}
		}
		if sawZRange {
			h.zrangePipelines.Add(1)
		}
		if sawHGetAll {
			h.hgetPipelines.Add(1)
		}
		if sawZRem {
			h.zremPipelines.Add(1)
		}
		return next(ctx, cmds)
	}
}

func seedReaperPools(t *testing.T, env *nodeTestEnv, count int, expiredIndices ...int) ([]string, []json.RawMessage) {
	t.Helper()
	ctx := t.Context()
	now := env.clock.Now().UTC()
	ids := make([]string, count)
	raws := make([]json.RawMessage, count)
	for i := range count {
		poolID, sysID := env.createSystem(t, domain.SystemOnline)
		ids[i] = poolID
		attemptID := env.id(t, domain.KindAttempt)
		jobID := env.id(t, domain.KindJob)
		acceptTTL := time.Hour
		if slices.Contains(expiredIndices, i) {
			acceptTTL = time.Second
		}
		if _, err := env.store.OfferAttempt(ctx, redisstore.OfferAttemptInput{
			PoolID:         poolID,
			SystemID:       sysID,
			AttemptID:      attemptID,
			JobID:          jobID,
			HandoffMode:    domain.HandoffJITEphemeral,
			Isolation:      "moby-rootless",
			EstimatedUnits: 1,
			Resources:      domain.Resources{CPUMillis: 100, MemoryBytes: 100},
			AcceptTTL:      acceptTTL,
		}, redisstore.Pin{}); err != nil {
			t.Fatalf("OfferAttempt(%s): %v", poolID, err)
		}
		raw, err := json.Marshal(domain.Pool{
			ID:            poolID,
			SchemaVersion: domain.SchemaV1,
			Revision:      1,
			CreatedAt:     now,
			UpdatedAt:     now,
			Name:          "pool",
			Tiers:         []domain.PoolTier{{Tier: 1, Placement: domain.PlacementSpread}},
		})
		if err != nil {
			t.Fatal(err)
		}
		raws[i] = raw
	}
	return ids, raws
}

type poolReaperObserver struct {
	hook     *reaperBatchPipelineHook
	evals    atomic.Int64
	waitAOFs atomic.Int64
	probes   atomic.Int64
}

func attachPoolReaperObserver(t *testing.T, env *nodeTestEnv) *poolReaperObserver {
	t.Helper()
	obs := &poolReaperObserver{hook: &reaperBatchPipelineHook{}}
	cmdable, err := env.svc.deps.Slots.Cmdable(t.Context(), "{pool:probe}")
	if err != nil {
		t.Fatal(err)
	}
	cmdable.(*redis.Client).AddHook(obs.hook)
	env.fake.Mu.Lock()
	env.fake.WaitAOF = func(local, replicas int, _ int64) []int64 {
		return []int64{int64(local), int64(replicas)}
	}
	env.fake.OnCommand = func(args []string) {
		switch strings.ToUpper(args[0]) {
		case "EVALSHA", "EVAL":
			obs.evals.Add(1)
		case "WAITAOF":
			obs.waitAOFs.Add(1)
		case "ZRANGEBYSCORE":
			obs.probes.Add(1)
		}
	}
	env.fake.Mu.Unlock()
	return obs
}

func TestReapExpiredPoolLeasesIdlePassZeroWritesAndSinglePipeline(t *testing.T) {
	env := newNodeTestEnv(t)
	ctx := t.Context()
	env.svc.cfg.WritePin = redisstore.Pin{Local: 1, Timeout: time.Second}

	_, poolRaws := seedReaperPools(t, env, 25)
	env.svc.deps.Entities = &stubReaperEntities{
		EntityStore: env.entities,
		scanFn: func(_ context.Context, kind domain.EntityKind, _ string, _ int) ([]json.RawMessage, string, error) {
			if kind == domain.KindPool {
				return poolRaws, "", nil
			}
			return nil, "", nil
		},
	}

	obs := attachPoolReaperObserver(t, env)

	total, err := env.svc.ReapExpiredLeases(ctx)
	if err != nil {
		t.Fatalf("ReapExpiredLeases: %v", err)
	}
	if total != 0 {
		t.Fatalf("total=%d, want 0", total)
	}
	if obs.evals.Load() != 0 || obs.waitAOFs.Load() != 0 {
		t.Fatalf("idle pool reaper ran evals=%d waitAOFs=%d, want 0/0", obs.evals.Load(), obs.waitAOFs.Load())
	}
	if obs.hook.zrangePipelines.Load() != 1 || obs.hook.hgetPipelines.Load() != 0 || obs.hook.zremPipelines.Load() != 0 {
		t.Fatalf("pipelines zrange=%d hget=%d zrem=%d, want 1/0/0",
			obs.hook.zrangePipelines.Load(), obs.hook.hgetPipelines.Load(), obs.hook.zremPipelines.Load())
	}
	if obs.probes.Load() != 25 {
		t.Fatalf("ZRANGEBYSCORE commands=%d, want 25", obs.probes.Load())
	}
}

func TestReapExpiredPoolLeasesMixedPageReapsOnlyExpired(t *testing.T) {
	env := newNodeTestEnv(t)
	ctx := t.Context()
	env.svc.cfg.WritePin = redisstore.Pin{Local: 1, Timeout: time.Second}

	_, poolRaws := seedReaperPools(t, env, 10, 2, 7)
	env.svc.deps.Entities = &stubReaperEntities{
		EntityStore: env.entities,
		scanFn: func(_ context.Context, kind domain.EntityKind, _ string, _ int) ([]json.RawMessage, string, error) {
			if kind == domain.KindPool {
				return poolRaws, "", nil
			}
			return nil, "", nil
		},
	}

	env.clock.Advance(30 * time.Second)

	var evals, waitAOFs atomic.Int64
	env.fake.Mu.Lock()
	env.fake.WaitAOF = func(local, replicas int, _ int64) []int64 {
		return []int64{int64(local), int64(replicas)}
	}
	env.fake.OnCommand = func(args []string) {
		switch strings.ToUpper(args[0]) {
		case "EVALSHA", "EVAL":
			evals.Add(1)
		case "WAITAOF":
			waitAOFs.Add(1)
		}
	}
	env.fake.Mu.Unlock()

	total, err := env.svc.ReapExpiredLeases(ctx)
	if err != nil {
		t.Fatalf("ReapExpiredLeases: %v", err)
	}
	if total != 2 {
		t.Fatalf("total=%d, want 2", total)
	}
	if evals.Load() != 2 || waitAOFs.Load() != 2 {
		t.Fatalf("mixed pool reaper ran evals=%d waitAOFs=%d, want 2/2", evals.Load(), waitAOFs.Load())
	}
}

func TestReapExpiredPoolLeasesIsolatesPerKeyProbeError(t *testing.T) {
	env := newNodeTestEnv(t)
	ctx := t.Context()
	now := env.clock.Now().UTC()
	env.svc.cfg.WritePin = redisstore.Pin{Local: 1, Timeout: time.Second}

	ids, poolRaws := seedReaperPools(t, env, 4, 0, 2, 3)
	failingKey, err := redisstore.PoolLeasesKey(ids[2])
	if err != nil {
		t.Fatal(err)
	}
	invalidRaw, err := json.Marshal(domain.Pool{
		ID: "", SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now, Name: "invalid",
	})
	if err != nil {
		t.Fatal(err)
	}
	page := []json.RawMessage{
		json.RawMessage(`{"id":999}`),
		invalidRaw,
		poolRaws[0],
		poolRaws[1],
		poolRaws[2],
		poolRaws[3],
	}
	env.svc.deps.Entities = &stubReaperEntities{
		EntityStore: env.entities,
		scanFn: func(_ context.Context, kind domain.EntityKind, _ string, _ int) ([]json.RawMessage, string, error) {
			if kind == domain.KindPool {
				return page, "", nil
			}
			return nil, "", nil
		},
	}

	env.clock.Advance(30 * time.Second)
	env.fake.Mu.Lock()
	env.fake.WaitAOF = func(local, replicas int, _ int64) []int64 {
		return []int64{int64(local), int64(replicas)}
	}
	env.fake.CommandError = func(args []string) *redistest.ReplyError {
		if strings.EqualFold(args[0], "ZRANGEBYSCORE") && len(args) > 1 && args[1] == failingKey {
			return redistest.ErrReply("ERR pool shard probe error")
		}
		return nil
	}
	env.fake.Mu.Unlock()

	total, err := env.svc.ReapExpiredLeases(ctx)
	if err == nil {
		t.Fatal("ReapExpiredLeases returned nil, want joined error")
	}
	if total != 2 {
		t.Fatalf("total=%d, want 2 (healthy expired pools 0 and 3)", total)
	}
	for _, wantSubstr := range []string{
		"decode pool for reaper",
		`reap pool ""`,
		`probe pool "` + ids[2] + `"`,
		"pool shard probe error",
	} {
		if !strings.Contains(err.Error(), wantSubstr) {
			t.Errorf("joined error %q missing %q", err.Error(), wantSubstr)
		}
	}
}

func TestWrapPoolProbeErrorsPreservesReapLabelAndUnwrapping(t *testing.T) {
	errRoot := errors.New("valkey read timeout")
	probeErr := &redisstore.PoolExpiryProbeError{
		PoolID: "polp_123",
		Err:    errRoot,
	}
	wrapped := wrapPoolProbeErrors(errors.Join(probeErr, errors.New("generic probe failure")))
	if wrapped == nil {
		t.Fatal("wrapPoolProbeErrors returned nil")
	}
	if !strings.Contains(wrapped.Error(), `nodeapi: reap pool "polp_123"`) ||
		!strings.Contains(wrapped.Error(), `probe pool "polp_123"`) ||
		!strings.Contains(wrapped.Error(), "nodeapi: probe pools for reaper: generic probe failure") {
		t.Fatalf("unexpected wrapped error: %q", wrapped.Error())
	}
	if !errors.Is(wrapped, errRoot) {
		t.Fatal("errors.Is(wrapped, errRoot) = false; want true")
	}
	gotProbeErr, ok := errors.AsType[*redisstore.PoolExpiryProbeError](wrapped)
	if !ok || gotProbeErr.PoolID != "polp_123" {
		t.Fatalf("errors.AsType[*redisstore.PoolExpiryProbeError] = (%v, %v); want polp_123", gotProbeErr, ok)
	}
}

func TestReleaseReapedAttemptBudgetsBatchesReadsAndOfferPrunes(t *testing.T) {
	env := newNodeTestEnv(t)
	ctx := t.Context()
	broker := &stubCredentialBroker{}
	env.svc.deps.Credentials = broker

	poolID, sys1 := env.createSystem(t, domain.SystemOnline)
	sys2 := env.createSystemInPool(t, domain.SystemOnline, poolID)
	systems := []string{sys1, sys2}
	env.fake.Mu.Lock()
	for _, sid := range systems {
		sysKey, err := redisstore.PoolSystemKey(poolID, sid)
		if err != nil {
			env.fake.Mu.Unlock()
			t.Fatal(err)
		}
		env.fake.Hash(sysKey)["max_concurrency"] = "16"
	}
	env.fake.Mu.Unlock()

	reaped := make([]string, 6)
	for i := range reaped {
		attID, _ := seedReaperOfferWithBudget(t, env, poolID, systems[i%2], "")
		reaped[i] = attID
	}
	// Corrupt one attempt to verify per-attempt error isolation inside the batch.
	corruptKey, err := redisstore.PoolAttemptKey(poolID, reaped[2])
	if err != nil {
		t.Fatal(err)
	}
	env.fake.Mu.Lock()
	env.fake.Hash(corruptKey)["cancel_requested"] = "bad"
	env.fake.Mu.Unlock()

	hook := &reaperBatchPipelineHook{}
	cmdable, err := env.svc.deps.Slots.Cmdable(ctx, "{pool:"+poolID+"}")
	if err != nil {
		t.Fatal(err)
	}
	cmdable.(*redis.Client).AddHook(hook)

	err = env.svc.releaseReapedAttemptBudgets(ctx, poolID, reaped)
	if err == nil || !strings.Contains(err.Error(), reaped[2]) {
		t.Fatalf("err=%v, want error mentioning corrupt attempt %s", err, reaped[2])
	}
	if hook.hgetPipelines.Load() != 1 {
		t.Fatalf("HGETALL pipelines=%d, want 1", hook.hgetPipelines.Load())
	}
	if hook.zremPipelines.Load() != 1 {
		t.Fatalf("ZREM pipelines=%d, want 1", hook.zremPipelines.Load())
	}
	if !slices.Equal(broker.revoked, reaped) {
		t.Fatalf("revoked=%v, want %v", broker.revoked, reaped)
	}
	for i, aid := range reaped {
		if i == 2 {
			continue
		}
		if offerPresentInZSet(t, env, poolID, systems[i%2], aid) {
			t.Fatalf("attempt[%d] (%s) offer was not pruned", i, aid)
		}
	}
}
