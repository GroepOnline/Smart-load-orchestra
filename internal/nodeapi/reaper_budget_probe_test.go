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

type reaperPipelineHook struct {
	pipelines atomic.Int64
}

func (h *reaperPipelineHook) DialHook(next redis.DialHook) redis.DialHook { return next }

func (h *reaperPipelineHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook { return next }

func (h *reaperPipelineHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		for _, cmd := range cmds {
			if strings.EqualFold(cmd.Name(), "zrangebyscore") {
				h.pipelines.Add(1)
				break
			}
		}
		return next(ctx, cmds)
	}
}

func seedReaperBudgets(t *testing.T, env *nodeTestEnv, count int, expiredIndices ...int) ([]string, []json.RawMessage) {
	t.Helper()
	ctx := t.Context()
	now := env.clock.Now().UTC()
	ids := make([]string, count)
	raws := make([]json.RawMessage, count)
	for i := range count {
		bid := env.id(t, domain.KindBudget)
		ids[i] = bid
		if err := env.entities.SyncBudgetLimit(ctx, bid, 10, 1); err != nil {
			t.Fatalf("SyncBudgetLimit(%s): %v", bid, err)
		}
		ttl := time.Hour
		if slices.Contains(expiredIndices, i) {
			ttl = time.Second
		}
		if _, _, err := env.entities.ReserveBudget(ctx, bid, "resv-1", 2, env.clock.Now().Add(ttl).UnixMilli()); err != nil {
			t.Fatalf("ReserveBudget(%s): %v", bid, err)
		}
		raw, err := json.Marshal(domain.Budget{
			ID: bid, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now,
		})
		if err != nil {
			t.Fatal(err)
		}
		raws[i] = raw
	}
	return ids, raws
}

func TestReapExpiredBudgetReservationsIdlePassZeroWritesAndSinglePipeline(t *testing.T) {
	env := newNodeTestEnv(t)
	ctx := t.Context()
	env.svc.cfg.WritePin = redisstore.Pin{Local: 1, Timeout: time.Second}

	_, budgetRaws := seedReaperBudgets(t, env, 25)
	env.svc.deps.Entities = &stubReaperEntities{
		EntityStore: env.entities,
		scanFn: func(_ context.Context, kind domain.EntityKind, _ string, _ int) ([]json.RawMessage, string, error) {
			if kind == domain.KindBudget {
				return budgetRaws, "", nil
			}
			return nil, "", nil
		},
	}

	hook := &reaperPipelineHook{}
	cmdable, err := env.svc.deps.Slots.Cmdable(ctx, "{bud:probe}")
	if err != nil {
		t.Fatal(err)
	}
	cmdable.(*redis.Client).AddHook(hook)

	var evals, waitAOFs, probes atomic.Int64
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
		case "ZRANGEBYSCORE":
			probes.Add(1)
		}
	}
	env.fake.Mu.Unlock()

	total, err := env.svc.ReapExpiredLeases(ctx)
	if err != nil {
		t.Fatalf("ReapExpiredLeases: %v", err)
	}
	if total != 0 {
		t.Fatalf("total=%d, want 0", total)
	}
	if evals.Load() != 0 || waitAOFs.Load() != 0 {
		t.Fatalf("idle reaper ran evals=%d waitAOFs=%d, want 0/0", evals.Load(), waitAOFs.Load())
	}
	if hook.pipelines.Load() != 1 {
		t.Fatalf("expiry probe pipelines=%d, want 1", hook.pipelines.Load())
	}
	if probes.Load() != 25 {
		t.Fatalf("ZRANGEBYSCORE commands=%d, want 25", probes.Load())
	}
}

func TestReapExpiredBudgetReservationsMixedPageReapsOnlyExpired(t *testing.T) {
	env := newNodeTestEnv(t)
	ctx := t.Context()
	env.svc.cfg.WritePin = redisstore.Pin{Local: 1, Timeout: time.Second}

	ids, budgetRaws := seedReaperBudgets(t, env, 10, 2, 7)
	env.svc.deps.Entities = &stubReaperEntities{
		EntityStore: env.entities,
		scanFn: func(_ context.Context, kind domain.EntityKind, _ string, _ int) ([]json.RawMessage, string, error) {
			if kind == domain.KindBudget {
				return budgetRaws, "", nil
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
		t.Fatalf("mixed reaper ran evals=%d waitAOFs=%d, want 2/2", evals.Load(), waitAOFs.Load())
	}

	for i, bid := range ids {
		budKey, _ := redisstore.BudgetKey(bid)
		env.fake.Mu.Lock()
		reserved := env.fake.DB[budKey]["reserved"]
		env.fake.Mu.Unlock()
		want := "2"
		if i == 2 || i == 7 {
			want = "0"
		}
		if reserved != want {
			t.Fatalf("budget[%d] (%s) reserved=%q, want %q", i, bid, reserved, want)
		}
	}
}

func TestReapExpiredBudgetReservationsIsolatesPerKeyProbeError(t *testing.T) {
	env := newNodeTestEnv(t)
	ctx := t.Context()
	now := env.clock.Now().UTC()
	env.svc.cfg.WritePin = redisstore.Pin{Local: 1, Timeout: time.Second}

	ids, budgetRaws := seedReaperBudgets(t, env, 4, 0, 2, 3)
	failingKey, err := redisstore.BudgetReservationExpiryKey(ids[2])
	if err != nil {
		t.Fatal(err)
	}
	invalidRaw, err := json.Marshal(domain.Budget{
		ID: "", SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now,
	})
	if err != nil {
		t.Fatal(err)
	}
	page := []json.RawMessage{
		json.RawMessage(`{"id":999}`),
		invalidRaw,
		budgetRaws[0],
		budgetRaws[1],
		budgetRaws[2],
		budgetRaws[3],
	}
	env.svc.deps.Entities = &stubReaperEntities{
		EntityStore: env.entities,
		scanFn: func(_ context.Context, kind domain.EntityKind, _ string, _ int) ([]json.RawMessage, string, error) {
			if kind == domain.KindBudget {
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
			return redistest.ErrReply("ERR shard probe error")
		}
		return nil
	}
	env.fake.Mu.Unlock()

	total, err := env.svc.ReapExpiredLeases(ctx)
	if err == nil {
		t.Fatal("ReapExpiredLeases returned nil, want joined error")
	}
	if total != 2 {
		t.Fatalf("total=%d, want 2 (healthy expired budgets 0 and 3)", total)
	}
	for _, wantSubstr := range []string{
		"decode budget for reaper",
		`probe budget ""`,
		`probe budget "` + ids[2] + `"`,
		"shard probe error",
	} {
		if !strings.Contains(err.Error(), wantSubstr) {
			t.Errorf("joined error %q missing %q", err.Error(), wantSubstr)
		}
	}
	for _, reapedID := range []string{ids[0], ids[3]} {
		budKey, _ := redisstore.BudgetKey(reapedID)
		env.fake.Mu.Lock()
		reserved := env.fake.DB[budKey]["reserved"]
		env.fake.Mu.Unlock()
		if reserved != "0" {
			t.Fatalf("budget %s reserved=%q, want 0", reapedID, reserved)
		}
	}
}

func TestWrapBudgetProbeErrorsLabelsProbeAndPreservesUnwrapping(t *testing.T) {
	errRoot := errors.New("valkey read timeout")
	probeErr := &redisstore.BudgetExpiryProbeError{
		BudgetID: "bud_123",
		Err:      errRoot,
	}
	wrapped := wrapBudgetProbeErrors(probeErr)
	if wrapped == nil {
		t.Fatal("wrapBudgetProbeErrors returned nil")
	}
	if !strings.Contains(wrapped.Error(), `nodeapi: probe budget "bud_123"`) {
		t.Fatalf("wrapped = %q; want nodeapi: probe budget \"bud_123\"", wrapped.Error())
	}
	if strings.Contains(wrapped.Error(), "reap budget") {
		t.Fatalf("wrapped = %q; must not mislabel probe failure as reap budget", wrapped.Error())
	}
	if !errors.Is(wrapped, errRoot) {
		t.Fatalf("errors.Is(wrapped, errRoot) = false; want true")
	}
	gotProbeErr, ok := errors.AsType[*redisstore.BudgetExpiryProbeError](wrapped)
	if !ok || gotProbeErr.BudgetID != "bud_123" {
		t.Fatalf("errors.AsType[*redisstore.BudgetExpiryProbeError] = (%v, %v); want bud_123", gotProbeErr, ok)
	}
}
