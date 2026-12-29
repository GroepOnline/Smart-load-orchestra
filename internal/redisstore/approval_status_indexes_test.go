package redisstore

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func TestApprovalStatusIndexKeysSameSlotAndValidation(t *testing.T) {
	entIdx, err := EntityIndexKey(domain.KindApproval)
	if err != nil {
		t.Fatal(err)
	}
	pendingKey, err := ApprovalStatusIndexKey(domain.ApprovalPending)
	if err != nil {
		t.Fatal(err)
	}
	approvedKey, err := ApprovalStatusIndexKey(domain.ApprovalApproved)
	if err != nil {
		t.Fatal(err)
	}
	rejectedKey, err := ApprovalStatusIndexKey(domain.ApprovalRejected)
	if err != nil {
		t.Fatal(err)
	}
	keys := []string{
		entIdx,
		pendingKey,
		approvedKey,
		rejectedKey,
		ApprovalStatusBackfillCompleteKey(),
	}
	if err := AssertSameSlot(keys); err != nil {
		t.Fatalf("approval status index keys cross slots: %v", err)
	}
	if _, err := ApprovalStatusIndexKey(domain.ApprovalStatus("bogus")); !errors.Is(err, ErrKey) {
		t.Fatalf("invalid status err=%v, want ErrKey", err)
	}
}

func makeTestApprovalStatusPayload(t *testing.T, id string, status domain.ApprovalStatus) json.RawMessage {
	t.Helper()
	now := time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)
	apr := domain.Approval{
		Envelope:   domain.Envelope{ID: id, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		Action:     domain.ApprovalDeployProd,
		ResourceID: "deploy:prod:svc-1",
		Status:     status,
	}
	if status != domain.ApprovalPending {
		reviewer := "alice"
		apr.Reviewer = &reviewer
	}
	raw, err := json.Marshal(apr)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func TestApprovalStatusIndexSyncListRemovePruneAndBatchLoad(t *testing.T) {
	env := newControlTestEnv(t, 1)
	ctx := context.Background()

	id1 := "apr_01J00000000000000000000001"
	id2 := "apr_01J00000000000000000000002"
	id3 := "apr_01J00000000000000000000003"
	missingID := "apr_01J00000000000000000000099"

	for _, id := range []string{id1, id2, id3} {
		if err := env.entities.Create(ctx, domain.KindApproval, makeTestApprovalStatusPayload(t, id, domain.ApprovalPending)); err != nil {
			t.Fatalf("create %s: %v", id, err)
		}
		if err := env.entities.SyncApprovalStatusIndex(ctx, id, domain.ApprovalPending); err != nil {
			t.Fatalf("sync pending %s: %v", id, err)
		}
	}

	// Paginated scan over pending index.
	page1, next1, err := env.entities.ListApprovalStatusIDs(ctx, domain.ApprovalPending, "", 2)
	if err != nil {
		t.Fatalf("ListApprovalStatusIDs page1: %v", err)
	}
	if !slices.Equal(page1, []string{id1, id2}) || next1 != id2 {
		t.Fatalf("page1=(%v, %q), want ([%s %s], %q)", page1, next1, id1, id2, id2)
	}
	page2, next2, err := env.entities.ListApprovalStatusIDs(ctx, domain.ApprovalPending, next1, 2)
	if err != nil {
		t.Fatalf("ListApprovalStatusIDs page2: %v", err)
	}
	if !slices.Equal(page2, []string{id3}) || next2 != "" {
		t.Fatalf("page2=(%v, %q), want ([%s], \"\")", page2, next2, id3)
	}

	// Transition id1 -> approved, id2 -> rejected.
	if err := env.entities.SyncApprovalStatusIndex(ctx, id1, domain.ApprovalApproved); err != nil {
		t.Fatalf("sync approved: %v", err)
	}
	if err := env.entities.SyncApprovalStatusIndex(ctx, id2, domain.ApprovalRejected); err != nil {
		t.Fatalf("sync rejected: %v", err)
	}

	pendingIDs, _, err := env.entities.ListApprovalStatusIDs(ctx, domain.ApprovalPending, "", 10)
	if err != nil || !slices.Equal(pendingIDs, []string{id3}) {
		t.Fatalf("pendingIDs=(%v, %v), want [%s]", pendingIDs, err, id3)
	}
	approvedIDs, _, err := env.entities.ListApprovalStatusIDs(ctx, domain.ApprovalApproved, "", 10)
	if err != nil || !slices.Equal(approvedIDs, []string{id1}) {
		t.Fatalf("approvedIDs=(%v, %v), want [%s]", approvedIDs, err, id1)
	}
	rejectedIDs, _, err := env.entities.ListApprovalStatusIDs(ctx, domain.ApprovalRejected, "", 10)
	if err != nil || !slices.Equal(rejectedIDs, []string{id2}) {
		t.Fatalf("rejectedIDs=(%v, %v), want [%s]", rejectedIDs, err, id2)
	}

	// RemoveApprovalStatusIndex removes id1 from all status indexes.
	if err := env.entities.RemoveApprovalStatusIndex(ctx, id1); err != nil {
		t.Fatalf("RemoveApprovalStatusIndex: %v", err)
	}
	approvedAfterRemove, _, err := env.entities.ListApprovalStatusIDs(ctx, domain.ApprovalApproved, "", 10)
	if err != nil || len(approvedAfterRemove) != 0 {
		t.Fatalf("approvedAfterRemove=(%v, %v), want empty", approvedAfterRemove, err)
	}

	// Prune removes stale entries explicitly.
	if err := env.entities.PruneApprovalStatusIDs(ctx, domain.ApprovalRejected, id2); err != nil {
		t.Fatalf("PruneApprovalStatusIDs: %v", err)
	}
	if err := env.entities.PruneApprovalStatusIDs(ctx, domain.ApprovalRejected); err != nil {
		t.Fatalf("empty PruneApprovalStatusIDs: %v", err)
	}
	afterPrune, _, err := env.entities.ListApprovalStatusIDs(ctx, domain.ApprovalRejected, "", 10)
	if err != nil || len(afterPrune) != 0 {
		t.Fatalf("afterPrune=(%v, %v), want empty", afterPrune, err)
	}

	// LoadApprovalsBatch preserves order and marks absent IDs Found=false.
	loaded, err := env.entities.LoadApprovalsBatch(ctx, []string{id3, missingID, id1})
	if err != nil {
		t.Fatalf("LoadApprovalsBatch: %v", err)
	}
	if len(loaded) != 3 || !loaded[0].Found || loaded[0].ID != id3 || loaded[1].Found || loaded[1].ID != missingID || !loaded[2].Found || loaded[2].ID != id1 {
		t.Fatalf("loaded=%+v", loaded)
	}

	// Validation errors.
	if err := env.entities.SyncApprovalStatusIndex(ctx, "", domain.ApprovalPending); !errors.Is(err, ErrBadInput) {
		t.Fatalf("empty id err=%v, want ErrBadInput", err)
	}
	if err := env.entities.SyncApprovalStatusIndex(ctx, id1, domain.ApprovalStatus("invalid")); !errors.Is(err, ErrBadInput) {
		t.Fatalf("invalid status err=%v, want ErrBadInput", err)
	}
	if err := env.entities.RemoveApprovalStatusIndex(ctx, ""); !errors.Is(err, ErrBadInput) {
		t.Fatalf("remove empty id err=%v, want ErrBadInput", err)
	}
	if _, _, err := env.entities.ListApprovalStatusIDs(ctx, domain.ApprovalStatus("invalid"), "", 10); !errors.Is(err, ErrBadInput) {
		t.Fatalf("list invalid status err=%v, want ErrBadInput", err)
	}
	if _, _, err := env.entities.ListApprovalStatusIDs(ctx, domain.ApprovalPending, "bad{cursor}", 10); !errors.Is(err, ErrBadInput) {
		t.Fatalf("list invalid cursor err=%v, want ErrBadInput", err)
	}
	if err := env.entities.PruneApprovalStatusIDs(ctx, domain.ApprovalStatus("invalid"), id1); !errors.Is(err, ErrBadInput) {
		t.Fatalf("prune invalid status err=%v, want ErrBadInput", err)
	}
}

func TestBackfillApprovalStatusIndexesIdempotentAndMalformedMarker(t *testing.T) {
	env := newControlTestEnv(t, 1)
	ctx := context.Background()

	idPending := "apr_01J00000000000000000000101"
	idApproved := "apr_01J00000000000000000000102"
	idRejected := "apr_01J00000000000000000000103"

	// Create approvals directly without syncing status indexes (simulating pre-existing data).
	if err := env.entities.Create(ctx, domain.KindApproval, makeTestApprovalStatusPayload(t, idPending, domain.ApprovalPending)); err != nil {
		t.Fatal(err)
	}
	if err := env.entities.Create(ctx, domain.KindApproval, makeTestApprovalStatusPayload(t, idApproved, domain.ApprovalApproved)); err != nil {
		t.Fatal(err)
	}
	if err := env.entities.Create(ctx, domain.KindApproval, makeTestApprovalStatusPayload(t, idRejected, domain.ApprovalRejected)); err != nil {
		t.Fatal(err)
	}

	if _, err := env.entities.BackfillApprovalStatusIndexes(ctx, 0); !errors.Is(err, ErrBadInput) {
		t.Fatalf("scanLimit=0 err=%v, want ErrBadInput", err)
	}

	report, err := env.entities.BackfillApprovalStatusIndexes(ctx, 2)
	if err != nil {
		t.Fatalf("BackfillApprovalStatusIndexes: %v", err)
	}
	if report.AlreadyCompleted || report.ScannedApprovals != 3 || report.IndexedApprovals != 3 {
		t.Fatalf("report=%+v, want scanned=3 indexed=3 already=false", report)
	}

	for status, want := range map[domain.ApprovalStatus][]string{
		domain.ApprovalPending:  {idPending},
		domain.ApprovalApproved: {idApproved},
		domain.ApprovalRejected: {idRejected},
	} {
		got, _, err := env.entities.ListApprovalStatusIDs(ctx, status, "", 10)
		if err != nil || !slices.Equal(got, want) {
			t.Fatalf("status %s ids=(%v, %v), want %v", status, got, err, want)
		}
	}

	// Second call short-circuits via completion marker.
	second, err := env.entities.BackfillApprovalStatusIndexes(ctx, 2)
	if err != nil {
		t.Fatalf("second BackfillApprovalStatusIndexes: %v", err)
	}
	if !second.AlreadyCompleted || second.ScannedApprovals != 0 {
		t.Fatalf("second report=%+v, want AlreadyCompleted=true", second)
	}

	// Corrupt completion marker -> ErrBadInput.
	c, err := env.entities.pin.Cmdable(ctx, ApprovalStatusBackfillCompleteKey())
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Set(ctx, ApprovalStatusBackfillCompleteKey(), "bogus", 0).Err(); err != nil {
		t.Fatal(err)
	}
	if _, err := env.entities.BackfillApprovalStatusIndexes(ctx, 10); !errors.Is(err, ErrBadInput) {
		t.Fatalf("malformed marker err=%v, want ErrBadInput", err)
	}
}

type countingCmdable struct {
	redis.Cmdable
	hmgetCalls int
	hgetCalls  int
}

func (c *countingCmdable) HMGet(ctx context.Context, key string, fields ...string) *redis.SliceCmd {
	c.hmgetCalls++
	return c.Cmdable.HMGet(ctx, key, fields...)
}

func (c *countingCmdable) HGet(ctx context.Context, key, field string) *redis.StringCmd {
	c.hgetCalls++
	return c.Cmdable.HGet(ctx, key, field)
}

type backfillInterceptPin struct {
	SlotClientProvider
	beforeBatch func(ctx context.Context, keys []string, args []any) error
	batchCalls  int
	batchSizes  []int
	cmdCounts   *countingCmdable
}

func (p *backfillInterceptPin) Run(ctx context.Context, s *Script, keys []string, args []any, pin Pin) (any, error) {
	if s == ControlDecisionStatusIndexBackfillBatch {
		p.batchCalls++
		p.batchSizes = append(p.batchSizes, len(args))
		if p.beforeBatch != nil {
			if err := p.beforeBatch(ctx, keys, args); err != nil {
				return nil, err
			}
		}
	}
	return p.SlotClientProvider.Run(ctx, s, keys, args, pin)
}

func (p *backfillInterceptPin) Cmdable(ctx context.Context, key string) (redis.Cmdable, error) {
	c, err := p.SlotClientProvider.Cmdable(ctx, key)
	if err != nil {
		return nil, err
	}
	if p.cmdCounts == nil {
		p.cmdCounts = &countingCmdable{}
	}
	p.cmdCounts.Cmdable = c
	return p.cmdCounts, nil
}

func TestBackfillDecisionStatusIndexesAtomicAndBatched(t *testing.T) {
	env := newControlTestEnv(t, 1)
	ctx := context.Background()

	idStayPending := "apr_01J00000000000000000000201"
	idConcurrentApprove := "apr_01J00000000000000000000202"
	idConcurrentDelete := "apr_01J00000000000000000000203"
	idConcurrentReject := "apr_01J00000000000000000000204"

	for _, id := range []string{idStayPending, idConcurrentApprove, idConcurrentDelete, idConcurrentReject} {
		if err := env.entities.Create(ctx, domain.KindApproval, makeTestApprovalStatusPayload(t, id, domain.ApprovalPending)); err != nil {
			t.Fatalf("create %s: %v", id, err)
		}
	}
	// Seed a stale pending entry for the concurrently deleted approval to verify cleanup.
	if err := env.entities.SyncApprovalStatusIndex(ctx, idConcurrentDelete, domain.ApprovalPending); err != nil {
		t.Fatalf("seed stale status index: %v", err)
	}

	mutated := false
	basePin := env.entities.pin
	intercept := &backfillInterceptPin{
		SlotClientProvider: basePin,
		cmdCounts:          &countingCmdable{},
		beforeBatch: func(ctx context.Context, _ []string, _ []any) error {
			if mutated {
				return nil
			}
			mutated = true
			// Use the unwrapped store for concurrent mutations so they don't affect command counts.
			concurrentStore, err := NewEntityStore(basePin, env.entities.clock, env.entities.writePin)
			if err != nil {
				return err
			}
			// Simulate concurrent status transitions and deletion after the scan snapshot
			// was taken and right before the atomic backfill Lua batch executes.
			approvedRaw := makeTestApprovalStatusPayload(t, idConcurrentApprove, domain.ApprovalApproved)
			if _, err := concurrentStore.Save(ctx, domain.KindApproval, approvedRaw, 1); err != nil {
				return err
			}
			if err := concurrentStore.SyncApprovalStatusIndex(ctx, idConcurrentApprove, domain.ApprovalApproved); err != nil {
				return err
			}
			rejectedRaw := makeTestApprovalStatusPayload(t, idConcurrentReject, domain.ApprovalRejected)
			if _, err := concurrentStore.Save(ctx, domain.KindApproval, rejectedRaw, 1); err != nil {
				return err
			}
			if err := concurrentStore.SyncApprovalStatusIndex(ctx, idConcurrentReject, domain.ApprovalRejected); err != nil {
				return err
			}
			return concurrentStore.Remove(ctx, domain.KindApproval, idConcurrentDelete, 1)
		},
	}
	backfillStore, err := NewEntityStore(intercept, env.entities.clock, env.entities.writePin)
	if err != nil {
		t.Fatalf("NewEntityStore: %v", err)
	}

	report, err := backfillStore.BackfillApprovalStatusIndexes(ctx, 10)
	if err != nil {
		t.Fatalf("BackfillApprovalStatusIndexes: %v", err)
	}
	if report.AlreadyCompleted || report.ScannedApprovals != 4 || report.IndexedApprovals != 3 {
		t.Fatalf("report=%+v, want scanned=4 indexed=3 already=false", report)
	}
	// Regression check for P2 & P3: status reads + index updates happen atomically
	// in a single batched Lua call, with zero separate per-approval HMGet/HGet loads.
	if intercept.batchCalls != 1 || !slices.Equal(intercept.batchSizes, []int{4}) {
		t.Fatalf("batchCalls=%d batchSizes=%v, want 1 call of size [4]", intercept.batchCalls, intercept.batchSizes)
	}
	if intercept.cmdCounts.hmgetCalls != 0 || intercept.cmdCounts.hgetCalls != 0 {
		t.Fatalf("unexpected direct reads during backfill: hmget=%d hget=%d, want 0", intercept.cmdCounts.hmgetCalls, intercept.cmdCounts.hgetCalls)
	}

	pendingIDs, _, err := env.entities.ListApprovalStatusIDs(ctx, domain.ApprovalPending, "", 10)
	if err != nil || !slices.Equal(pendingIDs, []string{idStayPending}) {
		t.Fatalf("pendingIDs=(%v, %v), want [%s]", pendingIDs, err, idStayPending)
	}
	approvedIDs, _, err := env.entities.ListApprovalStatusIDs(ctx, domain.ApprovalApproved, "", 10)
	if err != nil || !slices.Equal(approvedIDs, []string{idConcurrentApprove}) {
		t.Fatalf("approvedIDs=(%v, %v), want [%s]", approvedIDs, err, idConcurrentApprove)
	}
	rejectedIDs, _, err := env.entities.ListApprovalStatusIDs(ctx, domain.ApprovalRejected, "", 10)
	if err != nil || !slices.Equal(rejectedIDs, []string{idConcurrentReject}) {
		t.Fatalf("rejectedIDs=(%v, %v), want [%s]", rejectedIDs, err, idConcurrentReject)
	}
}

func TestBackfillDecisionStatusIndexBatchValidationErrors(t *testing.T) {
	env := newControlTestEnv(t, 1)
	ctx := context.Background()

	id := "apr_01J00000000000000000000301"
	if err := env.entities.Create(ctx, domain.KindApproval, makeTestApprovalStatusPayload(t, id, domain.ApprovalPending)); err != nil {
		t.Fatal(err)
	}
	// Corrupt stored status to verify fail-closed ErrBadInput.
	entKey, err := EntitySlotKey(domain.KindApproval, id)
	if err != nil {
		t.Fatal(err)
	}
	c, err := env.entities.pin.Cmdable(ctx, entKey)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.HSet(ctx, entKey, "payload", `{"id":"`+id+`","status":"bogus"}`).Err(); err != nil {
		t.Fatal(err)
	}
	if _, err := env.entities.BackfillApprovalStatusIndexes(ctx, 10); !errors.Is(err, ErrBadInput) {
		t.Fatalf("corrupt status err=%v, want ErrBadInput", err)
	}

	// Direct script input validation checks.
	pendingKey, _ := ApprovalStatusIndexKey(domain.ApprovalPending)
	approvedKey, _ := ApprovalStatusIndexKey(domain.ApprovalApproved)
	rejectedKey, _ := ApprovalStatusIndexKey(domain.ApprovalRejected)
	if _, err := env.entities.pin.Run(ctx, ControlDecisionStatusIndexBackfillBatch, []string{pendingKey, approvedKey, rejectedKey}, nil, env.entities.writePin); !errors.Is(translateControl(err), ErrBadInput) {
		t.Fatalf("empty args err=%v, want ErrBadInput", err)
	}
	if _, err := env.entities.pin.Run(ctx, ControlDecisionStatusIndexBackfillBatch, []string{pendingKey, approvedKey, rejectedKey, entKey}, []any{"wrong_id"}, env.entities.writePin); !errors.Is(translateControl(err), ErrBadInput) {
		t.Fatalf("mismatched key/id err=%v, want ErrBadInput", err)
	}
}
