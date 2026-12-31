package telemetryapi

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

func testRuntimeFields(jobID, sysID string, fence, revision int) map[string]string {
	return map[string]string{
		"job":             jobID,
		"sys":             sysID,
		"fence":           strconv.Itoa(fence),
		"kind":            string(domain.HandoffJITEphemeral),
		"isolation":       "moby-rootless",
		"estimated_units": "1",
		"state":           string(domain.AttemptRunning),
		"revision":        strconv.Itoa(revision),
		"created_ms":      "1700000000000",
		"updated_ms":      "1700000005000",
	}
}

func makeBatchAttemptEntities(t *testing.T, attIDs []string, targetJob, targetPool, sysID string) *jobAttemptIndexedEntities {
	t.Helper()
	now := time.UnixMilli(1700000000000).UTC()
	entities := newMemEntities()
	entities.put(t, domain.KindJob, domain.Job{
		Envelope: envelope(targetJob),
		PoolID:   targetPool,
		State:    domain.JobRunning,
	})
	for i, id := range attIDs {
		entities.put(t, domain.KindAttempt, domain.Attempt{
			Envelope:         envelope(id),
			JobID:            targetJob,
			SystemID:         sysID,
			FenceToken:       int64(i + 1),
			LeaseExpiresAtMs: now.UnixMilli() + 60_000,
			HandoffMode:      domain.HandoffJITEphemeral,
			IsolationClass:   "moby-rootless",
			EstimatedUnits:   1,
			State:            domain.AttemptFailed,
		})
	}
	return &jobAttemptIndexedEntities{
		memEntities: entities,
		byJob:       map[string][]string{targetJob: attIDs},
	}
}

func newBatchAttemptService(t *testing.T, entities domain.EntityStore, logs LogReader) *Service {
	t.Helper()
	svc, err := NewService(
		Config{
			PageLimit:                   50,
			MaxFilteredEventScanBatches: 16,
			TicketTTL:                   time.Minute,
			TicketTenant:                "telemetry",
			StreamPollInterval:          time.Millisecond,
			MutationIdempotencyTTL:      time.Minute,
			MaxBodyBytes:                1 << 20,
		},
		Dependencies{
			Entities:    entities,
			Logs:        logs,
			Ledger:      memLedger{},
			Tickets:     &memTickets{},
			Idempotency: &memIdem{},
			Clock:       fixedClock{},
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	return svc
}

func TestAttemptRuntimeBatchValidation(t *testing.T) {
	ctx := context.Background()
	const poolID = "pol_01JTESTPOOLBATCH00000001"

	counts := &runtimeBatchCounts{}
	logs, _, err := NewRedisReadModel(runtimeBatchSlots{counts: counts})
	if err != nil {
		t.Fatal(err)
	}
	batchReader := logs.(attemptRuntimeBatchReader)

	got, err := batchReader.AttemptRuntimeBatch(ctx, poolID, nil)
	if err != nil || got != nil {
		t.Fatalf("AttemptRuntimeBatch(nil) = (%v, %v), want (nil, nil)", got, err)
	}
	if _, err := batchReader.AttemptRuntimeBatch(ctx, "bad{pool", []string{"att_1"}); err == nil {
		t.Fatal("expected error for invalid poolID")
	}
	if _, err := batchReader.AttemptRuntimeBatch(ctx, poolID, []string{"att_1", "bad{att"}); err == nil {
		t.Fatal("expected error for invalid attemptID")
	}
	if counts.cmdableCalls != 0 || counts.roundTrips != 0 {
		t.Fatalf("expected 0 Valkey calls on noop/invalid inputs, got %+v", counts)
	}

	errBoom := errors.New("valkey unavailable")
	logs, _, err = NewRedisReadModel(runtimeBatchSlots{cmdableErr: errBoom})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := logs.(attemptRuntimeBatchReader).AttemptRuntimeBatch(ctx, poolID, []string{"att_1", "att_2"}); !errors.Is(err, errBoom) {
		t.Fatalf("cmdable error=%v, want %v", err, errBoom)
	}

	logs, _, err = NewRedisReadModel(runtimeBatchSlots{pipelineErr: errBoom})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := logs.(attemptRuntimeBatchReader).AttemptRuntimeBatch(ctx, poolID, []string{"att_1", "att_2"}); !errors.Is(err, errBoom) {
		t.Fatalf("pipeline error=%v, want %v", err, errBoom)
	}
}

func TestAttemptRuntimeBatchChunking(t *testing.T) {
	ctx := context.Background()
	const (
		poolID = "pol_01JTESTPOOLBATCH00000001"
		total  = attemptRuntimeBatchChunk + 6
	)
	values := make(map[string]map[string]string, total)
	ids := make([]string, total)
	for i := range total {
		id := fmt.Sprintf("att_%03d", i)
		ids[i] = id
		if i%5 == 0 {
			continue
		}
		key, err := redisstore.PoolAttemptKey(poolID, id)
		if err != nil {
			t.Fatal(err)
		}
		values[key] = map[string]string{"revision": strconv.Itoa(i + 1)}
	}
	counts := &runtimeBatchCounts{}
	logs, _, err := NewRedisReadModel(runtimeBatchSlots{values: values, counts: counts})
	if err != nil {
		t.Fatal(err)
	}
	got, err := logs.(attemptRuntimeBatchReader).AttemptRuntimeBatch(ctx, poolID, ids)
	if err != nil {
		t.Fatalf("AttemptRuntimeBatch: %v", err)
	}
	if len(got) != total {
		t.Fatalf("got %d entries, want %d", len(got), total)
	}
	for i := range total {
		if i%5 == 0 {
			if len(got[i]) != 0 {
				t.Fatalf("index %d: expected empty map for missing key, got %v", i, got[i])
			}
			continue
		}
		if got[i]["revision"] != strconv.Itoa(i+1) {
			t.Fatalf("index %d: got revision %q, want %d", i, got[i]["revision"], i+1)
		}
	}
	if counts.cmdableCalls != 1 || counts.pipelineExecs != 2 || counts.roundTrips != 2 || counts.hGetAllCmds != total {
		t.Fatalf("unexpected batch counts: %+v", counts)
	}
}

func TestListJobAttemptsBatchedLiveAndMalformedIsolation(t *testing.T) {
	ctx := context.Background()
	const (
		poolID = "pol_01JTESTPOOLBATCH00000002"
		sysID  = "sys_01JTESTSYSBATCH000000002"
		jobID  = "job_01JTESTJOBBATCH000000002"
	)
	indexed := makeBatchAttemptEntities(t, []string{"att_1", "att_2", "att_3"}, jobID, poolID, sysID)
	k1, _ := redisstore.PoolAttemptKey(poolID, "att_1")
	k3, _ := redisstore.PoolAttemptKey(poolID, "att_3")
	counts := &runtimeBatchCounts{}
	logs, _, err := NewRedisReadModel(runtimeBatchSlots{
		values: map[string]map[string]string{
			k1: testRuntimeFields(jobID, sysID, 1, 5),
			k3: testRuntimeFields("job_other", sysID, 3, 9),
		},
		counts: counts,
	})
	if err != nil {
		t.Fatal(err)
	}
	svc := newBatchAttemptService(t, indexed, logs)

	page, err := svc.ListJobAttempts(ctx, jobID, nil)
	if err != nil {
		t.Fatalf("ListJobAttempts: %v", err)
	}
	if len(page.Items) != 3 {
		t.Fatalf("got %d items, want 3", len(page.Items))
	}
	if page.Items[0].Revision != 5 || page.Items[0].State != "running" {
		t.Fatalf("att_1 should use live runtime, got rev=%d state=%s", page.Items[0].Revision, page.Items[0].State)
	}
	if page.Items[1].Revision != 1 || page.Items[1].State != "failed" {
		t.Fatalf("att_2 should fall back to persisted, got rev=%d state=%s", page.Items[1].Revision, page.Items[1].State)
	}
	if page.Items[2].Revision != 1 || page.Items[2].State != "failed" {
		t.Fatalf("att_3 should fall back to persisted on identity mismatch, got rev=%d state=%s", page.Items[2].Revision, page.Items[2].State)
	}
	if counts.cmdableCalls != 1 || counts.pipelineExecs != 1 || counts.roundTrips != 1 || counts.hGetAllCmds != 3 {
		t.Fatalf("expected 1 pipeline round-trip for 3 attempts, got %+v", counts)
	}
}

func TestListJobAttemptsSingleAndEmptyPoolFastPaths(t *testing.T) {
	ctx := context.Background()
	const (
		poolID = "pol_01JTESTPOOLBATCH00000002"
		sysID  = "sys_01JTESTSYSBATCH000000002"
		jobID  = "job_01JTESTJOBBATCH000000002"
		jobNoP = "job_01JTESTJOBNOPOOL00000002"
	)

	indexed := makeBatchAttemptEntities(t, []string{"att_1"}, jobID, poolID, sysID)
	k1, _ := redisstore.PoolAttemptKey(poolID, "att_1")
	counts := &runtimeBatchCounts{}
	logs, _, err := NewRedisReadModel(runtimeBatchSlots{
		values: map[string]map[string]string{k1: testRuntimeFields(jobID, sysID, 1, 4)},
		counts: counts,
	})
	if err != nil {
		t.Fatal(err)
	}
	page, err := newBatchAttemptService(t, indexed, logs).ListJobAttempts(ctx, jobID, nil)
	if err != nil || len(page.Items) != 1 || page.Items[0].Revision != 4 {
		t.Fatalf("unexpected single-attempt result: items=%+v err=%v", page.Items, err)
	}
	if counts.pipelineExecs != 0 || counts.roundTrips != 1 || counts.hGetAllCmds != 1 {
		t.Fatalf("expected direct HGetAll for single attempt, got %+v", counts)
	}

	noPoolIndexed := makeBatchAttemptEntities(t, []string{"att_1", "att_2"}, jobNoP, "", sysID)
	noPoolCounts := &runtimeBatchCounts{}
	noPoolLogs, _, err := NewRedisReadModel(runtimeBatchSlots{counts: noPoolCounts})
	if err != nil {
		t.Fatal(err)
	}
	page, err = newBatchAttemptService(t, noPoolIndexed, noPoolLogs).ListJobAttempts(ctx, jobNoP, nil)
	if err != nil || len(page.Items) != 2 {
		t.Fatalf("unexpected empty-pool result: items=%+v err=%v", page.Items, err)
	}
	if noPoolCounts.cmdableCalls != 0 || noPoolCounts.roundTrips != 0 {
		t.Fatalf("expected 0 Valkey calls when poolID is empty, got %+v", noPoolCounts)
	}
}

func TestListJobAttemptsPipelineErrorFallback(t *testing.T) {
	ctx := context.Background()
	const (
		poolID = "pol_01JTESTPOOLBATCH00000002"
		sysID  = "sys_01JTESTSYSBATCH000000002"
		jobID  = "job_01JTESTJOBBATCH000000002"
	)
	indexed := makeBatchAttemptEntities(t, []string{"att_1", "att_2", "att_3"}, jobID, poolID, sysID)
	counts := &runtimeBatchCounts{}
	logs, _, err := NewRedisReadModel(runtimeBatchSlots{
		counts:      counts,
		pipelineErr: errors.New("cluster failover"),
	})
	if err != nil {
		t.Fatal(err)
	}
	page, err := newBatchAttemptService(t, indexed, logs).ListJobAttempts(ctx, jobID, nil)
	if err != nil {
		t.Fatalf("ListJobAttempts should fall back on runtime error, got %v", err)
	}
	if len(page.Items) != 3 {
		t.Fatalf("got %d items, want 3", len(page.Items))
	}
	for i, item := range page.Items {
		if item.Revision != 1 || item.State != "failed" {
			t.Fatalf("item %d expected persisted fallback, got rev=%d state=%s", i, item.Revision, item.State)
		}
	}
	if counts.roundTrips != 1 || counts.pipelineExecs != 1 {
		t.Fatalf("expected single failed pipeline round-trip without N retries, got %+v", counts)
	}
}
