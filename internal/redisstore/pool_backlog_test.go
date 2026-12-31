package redisstore

import (
	"context"
	"errors"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

func TestPoolBacklogKeysShareSingleSlot(t *testing.T) {
	k1, err := PoolBacklogKey("pool-alpha")
	if err != nil {
		t.Fatalf("PoolBacklogKey: %v", err)
	}
	k2, err := PoolBacklogEnqueuedKey("pool-alpha")
	if err != nil {
		t.Fatalf("PoolBacklogEnqueuedKey: %v", err)
	}
	k3, err := PoolBacklogTenantsKey("pool-alpha")
	if err != nil {
		t.Fatalf("PoolBacklogTenantsKey: %v", err)
	}
	k4, err := PoolBacklogTenantKey("pool-alpha", "tenant-a")
	if err != nil {
		t.Fatalf("PoolBacklogTenantKey: %v", err)
	}
	k5, err := PoolBacklogPreemptKey("pool-alpha")
	if err != nil {
		t.Fatalf("PoolBacklogPreemptKey: %v", err)
	}
	if err := AssertSameSlot([]string{k1, k2, k3, k4, k5}); err != nil {
		t.Fatalf("backlog keys must share a single Valkey slot: %v", err)
	}
}

func mustEnqueuePoolBacklog(t *testing.T, es *EntityStore, poolID, jobID, tenantID string, priority int64, front, wantAdded bool) {
	t.Helper()
	added, err := es.EnqueuePoolBacklog(context.Background(), poolID, jobID, tenantID, priority, front)
	if err != nil || added != wantAdded {
		t.Fatalf("EnqueuePoolBacklog(%s): added=%v (want %v) err=%v", jobID, added, wantAdded, err)
	}
}

func TestPoolBacklogEnqueueListRemoveAndWake(t *testing.T) {
	env := newControlTestEnv(t, 4)
	es := env.entities
	ctx := context.Background()

	mustEnqueuePoolBacklog(t, es, "pool-1", "job-low", "tenant-a", 10, false, true)
	env.clock.Advance(500 * time.Millisecond)
	mustEnqueuePoolBacklog(t, es, "pool-1", "job-high", "tenant-a", 50, false, true)
	env.clock.Advance(500 * time.Millisecond)
	mustEnqueuePoolBacklog(t, es, "pool-1", "job-victim", "tenant-a", 50, true, true)
	// Duplicate enqueue is idempotent and returns added=false.
	mustEnqueuePoolBacklog(t, es, "pool-1", "job-victim", "tenant-a", 50, true, false)
	// Quiet tenant B has a single queued job.
	mustEnqueuePoolBacklog(t, es, "pool-1", "job-b1", "tenant-b", 20, false, true)

	// Per-tenant limit=2 guarantees tenant-b is represented alongside tenant-a
	// in round-robin order: round 0 (tenant-a[0], tenant-b[0]), round 1 (tenant-a[1]).
	cands, err := es.ListPoolBacklogCandidates(ctx, "pool-1", 2, 10)
	if err != nil {
		t.Fatalf("ListPoolBacklogCandidates: %v", err)
	}
	if len(cands) != 3 {
		t.Fatalf("len(cands)=%d, want 3: %+v", len(cands), cands)
	}
	if cands[0].JobID != "job-victim" || !cands[0].FrontOfTier {
		t.Fatalf("first tenant-a candidate = %+v, want front-of-tier job-victim", cands[0])
	}
	if cands[1].JobID != "job-b1" || cands[1].TenantID != "tenant-b" {
		t.Fatalf("second round-robin candidate = %+v, want tenant-b job-b1", cands[1])
	}
	if cands[2].JobID != "job-high" {
		t.Fatalf("second tenant-a candidate = %+v, want job-high", cands[2])
	}

	activePools, err := es.ListActiveBacklogPools(ctx, 10)
	if err != nil || len(activePools) != 1 || activePools[0] != "pool-1" {
		t.Fatalf("ListActiveBacklogPools = %v, err=%v", activePools, err)
	}

	if err := es.SignalPoolCapacityWake(ctx, "pool-1"); err != nil {
		t.Fatalf("SignalPoolCapacityWake: %v", err)
	}
	woken, err := es.PopPoolCapacityWakes(ctx, 10)
	if err != nil || len(woken) != 1 || woken[0] != "pool-1" {
		t.Fatalf("PopPoolCapacityWakes = %v, err=%v", woken, err)
	}
	woken2, err := es.PopPoolCapacityWakes(ctx, 10)
	if err != nil || len(woken2) != 0 {
		t.Fatalf("second PopPoolCapacityWakes = %v, err=%v", woken2, err)
	}

	for _, pair := range [][2]string{
		{"job-low", "tenant-a"},
		{"job-high", "tenant-a"},
		{"job-victim", "tenant-a"},
		{"job-b1", "tenant-b"},
	} {
		removed, err := es.RemovePoolBacklog(ctx, "pool-1", pair[0], pair[1])
		if err != nil || !removed {
			t.Fatalf("RemovePoolBacklog(%s): removed=%v err=%v", pair[0], removed, err)
		}
	}
	if err := es.ClearActiveBacklogPoolIfEmpty(ctx, "pool-1"); err != nil {
		t.Fatalf("ClearActiveBacklogPoolIfEmpty: %v", err)
	}
	activePools, err = es.ListActiveBacklogPools(ctx, 10)
	if err != nil || len(activePools) != 0 {
		t.Fatalf("ListActiveBacklogPools after clear = %v, err=%v", activePools, err)
	}
}

func TestPoolBacklogPreemptionMetadataLifecycle(t *testing.T) {
	env := newControlTestEnv(t, 4)
	es := env.entities
	ctx := context.Background()

	rec := PreemptionRecord{
		AttemptID:      "att-1",
		JobID:          "job-1",
		PreemptorJobID: "job-high",
		NextGeneration: 1,
		PreemptCount:   1,
		RequestedAtMs:  1000,
	}
	created, err := es.RecordAttemptPreemption(ctx, "pool-1", "att-1", rec)
	if err != nil || !created {
		t.Fatalf("RecordAttemptPreemption: created=%v err=%v", created, err)
	}
	// Second concurrent preemption on the same attempt is rejected via HSETNX.
	dup, err := es.RecordAttemptPreemption(ctx, "pool-1", "att-1", rec)
	if err != nil || dup {
		t.Fatalf("duplicate RecordAttemptPreemption: dup=%v err=%v", dup, err)
	}

	loaded, found, err := es.LoadAttemptPreemption(ctx, "pool-1", "att-1")
	if err != nil || !found || loaded.PreemptorJobID != "job-high" || loaded.NextGeneration != 1 {
		t.Fatalf("LoadAttemptPreemption: loaded=%+v found=%v err=%v", loaded, found, err)
	}

	if err := es.CompleteAttemptPreemption(ctx, "pool-1", "att-1", "job-1", 1, 1); err != nil {
		t.Fatalf("CompleteAttemptPreemption: %v", err)
	}
	_, found, err = es.LoadAttemptPreemption(ctx, "pool-1", "att-1")
	if err != nil || found {
		t.Fatalf("LoadAttemptPreemption after complete: found=%v err=%v", found, err)
	}
	st, err := es.LoadJobBacklogState(ctx, "pool-1", "job-1")
	if err != nil {
		t.Fatalf("LoadJobBacklogState: %v", err)
	}
	if st.AttemptGeneration != 1 || st.PreemptionCount != 1 || !st.FrontOfTier {
		t.Fatalf("LoadJobBacklogState = %+v, want gen=1 count=1 front=true", st)
	}

	// Verify ClearAttemptPreemption removes an in-flight marker without altering job state.
	rec2 := rec
	rec2.AttemptID = "att-2"
	created2, err := es.RecordAttemptPreemption(ctx, "pool-1", "att-2", rec2)
	if err != nil || !created2 {
		t.Fatalf("RecordAttemptPreemption(att-2): created=%v err=%v", created2, err)
	}
	if err := es.ClearAttemptPreemption(ctx, "pool-1", "att-2"); err != nil {
		t.Fatalf("ClearAttemptPreemption: %v", err)
	}
	_, found, err = es.LoadAttemptPreemption(ctx, "pool-1", "att-2")
	if err != nil || found {
		t.Fatalf("LoadAttemptPreemption after clear: found=%v err=%v", found, err)
	}
}

func TestPoolBacklogCandidatesRoundRobinIncludesLaterTenants(t *testing.T) {
	env := newControlTestEnv(t, 4)
	es := env.entities
	ctx := context.Background()

	mustEnqueuePoolBacklog(t, es, "pool-rr", "job-a1", "tenant-a", 50, false, true)
	mustEnqueuePoolBacklog(t, es, "pool-rr", "job-a2", "tenant-a", 40, false, true)
	mustEnqueuePoolBacklog(t, es, "pool-rr", "job-a3", "tenant-a", 30, false, true)
	mustEnqueuePoolBacklog(t, es, "pool-rr", "job-b1", "tenant-b", 50, false, true)
	mustEnqueuePoolBacklog(t, es, "pool-rr", "job-b2", "tenant-b", 40, false, true)
	mustEnqueuePoolBacklog(t, es, "pool-rr", "job-c1", "tenant-c", 50, false, true)

	// totalLimit=4 < len(tenants)*perTenantLimit (3*3=9) must still include tenant-c.
	cands, err := es.ListPoolBacklogCandidates(ctx, "pool-rr", 3, 4)
	if err != nil {
		t.Fatalf("ListPoolBacklogCandidates: %v", err)
	}
	if len(cands) != 4 {
		t.Fatalf("len(cands) = %d, want 4", len(cands))
	}
	seen := map[string]bool{}
	for _, c := range cands {
		seen[c.TenantID] = true
	}
	for _, tid := range []string{"tenant-a", "tenant-b", "tenant-c"} {
		if !seen[tid] {
			t.Fatalf("tenant %q starved out of candidate window: %+v", tid, cands)
		}
	}
}

type preemptBatchCmdHook struct {
	hmgetCalls atomic.Int64
	hgetCalls  atomic.Int64
}

func (h *preemptBatchCmdHook) DialHook(next redis.DialHook) redis.DialHook {
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		return next(ctx, network, addr)
	}
}

func (h *preemptBatchCmdHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		switch strings.ToLower(cmd.Name()) {
		case "hmget":
			h.hmgetCalls.Add(1)
		case "hget":
			h.hgetCalls.Add(1)
		}
		return next(ctx, cmd)
	}
}

func (h *preemptBatchCmdHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		for _, cmd := range cmds {
			switch strings.ToLower(cmd.Name()) {
			case "hmget":
				h.hmgetCalls.Add(1)
			case "hget":
				h.hgetCalls.Add(1)
			}
		}
		return next(ctx, cmds)
	}
}

func TestPoolBacklogLoadPreemptionStateBatch(t *testing.T) {
	env := newControlTestEnv(t, 4)
	es := env.entities
	ctx := context.Background()

	if err := es.CompleteAttemptPreemption(ctx, "pool-b", "att-done", "job-1", 2, 1); err != nil {
		t.Fatalf("CompleteAttemptPreemption: %v", err)
	}
	rec := PreemptionRecord{
		AttemptID:      "att-active",
		JobID:          "job-2",
		PreemptorJobID: "job-hi",
		NextGeneration: 1,
		PreemptCount:   1,
		RequestedAtMs:  5000,
	}
	if created, err := es.RecordAttemptPreemption(ctx, "pool-b", "att-active", rec); err != nil || !created {
		t.Fatalf("RecordAttemptPreemption: created=%v err=%v", created, err)
	}

	key, err := PoolBacklogPreemptKey("pool-b")
	if err != nil {
		t.Fatalf("PoolBacklogPreemptKey: %v", err)
	}
	c, err := env.pin.Cmdable(ctx, key)
	if err != nil {
		t.Fatalf("Cmdable: %v", err)
	}
	hook := &preemptBatchCmdHook{}
	rc, ok := c.(*redis.Client)
	if !ok {
		t.Fatalf("expected pinned Cmdable to be *redis.Client, got %T", c)
	}
	rc.AddHook(hook)

	// Empty inputs should short-circuit with zero Valkey calls.
	emptyBatch, err := es.LoadPreemptionStateBatch(ctx, "pool-b", nil, nil)
	if err != nil {
		t.Fatalf("empty LoadPreemptionStateBatch: %v", err)
	}
	if len(emptyBatch.JobStates) != 0 || len(emptyBatch.AttemptPreemptions) != 0 {
		t.Fatalf("unexpected empty batch: %+v", emptyBatch)
	}
	if hook.hmgetCalls.Load() != 0 || hook.hgetCalls.Load() != 0 {
		t.Fatalf("empty batch issued commands: hmget=%d hget=%d", hook.hmgetCalls.Load(), hook.hgetCalls.Load())
	}

	// Mixed present, missing, and duplicate IDs must issue exactly 1 HMGET and 0 HGETs.
	batch, err := es.LoadPreemptionStateBatch(
		ctx,
		"pool-b",
		[]string{"job-1", "job-missing", "job-1"},
		[]string{"att-active", "att-missing", "att-active"},
	)
	if err != nil {
		t.Fatalf("LoadPreemptionStateBatch: %v", err)
	}
	if hook.hmgetCalls.Load() != 1 || hook.hgetCalls.Load() != 0 {
		t.Fatalf("expected 1 HMGET and 0 HGET, got hmget=%d hget=%d", hook.hmgetCalls.Load(), hook.hgetCalls.Load())
	}
	st, ok := batch.JobStates["job-1"]
	if !ok || st.AttemptGeneration != 2 || st.PreemptionCount != 1 || !st.FrontOfTier {
		t.Fatalf("JobStates[job-1] = %+v ok=%v, want gen=2 count=1 front=true", st, ok)
	}
	if _, ok := batch.JobStates["job-missing"]; ok {
		t.Fatalf("unexpected JobStates entry for missing job")
	}
	gotRec, ok := batch.AttemptPreemptions["att-active"]
	if !ok || gotRec.PreemptorJobID != "job-hi" || gotRec.NextGeneration != 1 {
		t.Fatalf("AttemptPreemptions[att-active] = %+v ok=%v", gotRec, ok)
	}
	if _, ok := batch.AttemptPreemptions["att-missing"]; ok {
		t.Fatalf("unexpected AttemptPreemptions entry for missing attempt")
	}
}

func TestPoolBacklogLoadPreemptionStateBatchErrors(t *testing.T) {
	env := newControlTestEnv(t, 4)
	es := env.entities
	ctx := context.Background()

	if _, err := es.LoadPreemptionStateBatch(ctx, "", []string{"job-1"}, nil); !errors.Is(err, ErrBadInput) {
		t.Fatalf("invalid poolID err=%v, want ErrBadInput", err)
	}
	if _, err := es.LoadPreemptionStateBatch(ctx, "pool-b", []string{"bad{job}"}, nil); !errors.Is(err, ErrBadInput) {
		t.Fatalf("invalid jobID err=%v, want ErrBadInput", err)
	}
	if _, err := es.LoadPreemptionStateBatch(ctx, "pool-b", nil, []string{"bad{att}"}); !errors.Is(err, ErrBadInput) {
		t.Fatalf("invalid attemptID err=%v, want ErrBadInput", err)
	}

	key, err := PoolBacklogPreemptKey("pool-b")
	if err != nil {
		t.Fatalf("PoolBacklogPreemptKey: %v", err)
	}
	c, err := env.pin.Cmdable(ctx, key)
	if err != nil {
		t.Fatalf("Cmdable: %v", err)
	}
	if err := c.HSet(ctx, key, "job:job-corrupt", "{not-json").Err(); err != nil {
		t.Fatalf("HSet corrupt job state: %v", err)
	}
	if _, err := es.LoadPreemptionStateBatch(ctx, "pool-b", []string{"job-corrupt"}, nil); err == nil {
		t.Fatal("expected decode error for corrupt job backlog state")
	}
	if err := c.HSet(ctx, key, "att:att-corrupt", "{not-json").Err(); err != nil {
		t.Fatalf("HSet corrupt attempt preemption: %v", err)
	}
	if _, err := es.LoadPreemptionStateBatch(ctx, "pool-b", nil, []string{"att-corrupt"}); err == nil {
		t.Fatal("expected decode error for corrupt attempt preemption")
	}
}
