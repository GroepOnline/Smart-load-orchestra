package redisstore

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func TestAttemptJobIndexCRUDPaginationAndLatest(t *testing.T) {
	env := newControlTestEnv(t, 16)
	ctx := context.Background()

	if _, err := AttemptJobIndexKey(""); !errors.Is(err, ErrKey) {
		t.Fatalf("empty job id err=%v, want ErrKey", err)
	}
	if _, err := AttemptJobIndexKey("bad{id"); !errors.Is(err, ErrKey) {
		t.Fatalf("brace job id err=%v, want ErrKey", err)
	}
	idxKey, err := AttemptJobIndexKey("job_01")
	if err != nil {
		t.Fatalf("AttemptJobIndexKey: %v", err)
	}
	entKey, err := EntitySlotKey(domain.KindAttempt, "att_01")
	if err != nil {
		t.Fatalf("EntitySlotKey: %v", err)
	}
	if HashTag(idxKey) != HashTag(entKey) {
		t.Fatalf("index key %q and entity key %q must share hash tag", idxKey, entKey)
	}

	att1 := json.RawMessage(`{"id":"att_01ARZ3NDEKTSV4RRFFQ69G5FA1","revision":1,"job_id":"job_01","system_id":"sys_1"}`)
	att2 := json.RawMessage(`{"id":"att_01ARZ3NDEKTSV4RRFFQ69G5FA2","revision":1,"job_id":"job_01","system_id":"sys_1"}`)
	att3 := json.RawMessage(`{"id":"att_01ARZ3NDEKTSV4RRFFQ69G5FA3","revision":1,"job_id":"job_01","system_id":"sys_1"}`)
	other := json.RawMessage(`{"id":"att_01ARZ3NDEKTSV4RRFFQ69G5FA9","revision":1,"job_id":"job_02","system_id":"sys_1"}`)
	for _, raw := range []json.RawMessage{att1, att2, att3, other} {
		if err := env.entities.Create(ctx, domain.KindAttempt, raw); err != nil {
			t.Fatalf("Create attempt: %v", err)
		}
	}

	// Paginated lookup for job_01 returns only job_01 attempts in deterministic order.
	page1, next1, err := env.entities.ListJobAttempts(ctx, "job_01", "", 2)
	if err != nil {
		t.Fatalf("ListJobAttempts page1: %v", err)
	}
	if len(page1) != 2 || next1 != "att_01ARZ3NDEKTSV4RRFFQ69G5FA2" {
		t.Fatalf("page1 len=%d next=%q", len(page1), next1)
	}
	page2, next2, err := env.entities.ListJobAttempts(ctx, "job_01", next1, 2)
	if err != nil {
		t.Fatalf("ListJobAttempts page2: %v", err)
	}
	if len(page2) != 1 || next2 != "" {
		t.Fatalf("page2 len=%d next=%q", len(page2), next2)
	}

	// LatestJobAttemptID returns the greatest attempt ID for job_01.
	latest, found, err := env.entities.LatestJobAttemptID(ctx, "job_01")
	if err != nil || !found || latest != "att_01ARZ3NDEKTSV4RRFFQ69G5FA3" {
		t.Fatalf("LatestJobAttemptID=(%q, %v, %v)", latest, found, err)
	}

	// Unknown/queued job has no attempts.
	emptyPage, emptyNext, err := env.entities.ListJobAttempts(ctx, "job_empty", "", 10)
	if err != nil || len(emptyPage) != 0 || emptyNext != "" {
		t.Fatalf("empty ListJobAttempts=(%d, %q, %v)", len(emptyPage), emptyNext, err)
	}
	if latest, found, err := env.entities.LatestJobAttemptID(ctx, "job_empty"); err != nil || found || latest != "" {
		t.Fatalf("empty LatestJobAttemptID=(%q, %v, %v)", latest, found, err)
	}

	// Removing latest attempt updates LatestJobAttemptID to att2.
	if err := env.entities.Remove(ctx, domain.KindAttempt, "att_01ARZ3NDEKTSV4RRFFQ69G5FA3", 1); err != nil {
		t.Fatalf("Remove attempt: %v", err)
	}
	latest, found, err = env.entities.LatestJobAttemptID(ctx, "job_01")
	if err != nil || !found || latest != "att_01ARZ3NDEKTSV4RRFFQ69G5FA2" {
		t.Fatalf("LatestJobAttemptID after remove=(%q, %v, %v)", latest, found, err)
	}

	// Stale index member (no backing entity) is pruned transparently.
	if err := env.entities.SyncAttemptJobIndex(ctx, "job_01", "att_01ARZ3NDEKTSV4RRFFQ69G5FZZ"); err != nil {
		t.Fatalf("SyncAttemptJobIndex stale: %v", err)
	}
	latest, found, err = env.entities.LatestJobAttemptID(ctx, "job_01")
	if err != nil || !found || latest != "att_01ARZ3NDEKTSV4RRFFQ69G5FA2" {
		t.Fatalf("LatestJobAttemptID after stale prune=(%q, %v, %v)", latest, found, err)
	}

	// Input validation errors.
	if _, _, err := env.entities.ListJobAttempts(ctx, "job_01", "", 0); !errors.Is(err, ErrBadInput) {
		t.Fatalf("limit=0 err=%v, want ErrBadInput", err)
	}
	if _, _, err := env.entities.ListJobAttempts(ctx, "job_01", "bad{cursor", 2); !errors.Is(err, ErrBadInput) {
		t.Fatalf("bad cursor err=%v, want ErrBadInput", err)
	}
	if _, _, err := env.entities.ListJobAttempts(ctx, "bad{job", "", 2); !errors.Is(err, ErrBadInput) {
		t.Fatalf("bad job err=%v, want ErrBadInput", err)
	}
	if _, _, err := env.entities.LatestJobAttemptID(ctx, "bad{job"); !errors.Is(err, ErrBadInput) {
		t.Fatalf("bad job latest err=%v, want ErrBadInput", err)
	}
	if err := env.entities.SyncAttemptJobIndex(ctx, "job_01", "bad{att"); !errors.Is(err, ErrBadInput) {
		t.Fatalf("bad att sync err=%v, want ErrBadInput", err)
	}
	if err := env.entities.RemoveAttemptJobIndex(ctx, "job_01", "bad{att"); !errors.Is(err, ErrBadInput) {
		t.Fatalf("bad att remove err=%v, want ErrBadInput", err)
	}
}

func TestAttemptCreateAndRemoveErrorsAndAtomicity(t *testing.T) {
	env := newControlTestEnv(t, 16)
	ctx := context.Background()

	// Invalid job_id fails before storing the attempt so a retry with a valid
	// payload does not hit ErrAlreadyExists.
	badAttempt := json.RawMessage(`{"id":"att_01ARZ3NDEKTSV4RRFFQ69G5FA1","revision":1,"job_id":"bad{job","system_id":"sys_1"}`)
	if err := env.entities.Create(ctx, domain.KindAttempt, badAttempt); !errors.Is(err, ErrBadInput) {
		t.Fatalf("Create with bad job_id err=%v, want ErrBadInput", err)
	}
	if _, _, err := env.entities.Load(ctx, domain.KindAttempt, "att_01ARZ3NDEKTSV4RRFFQ69G5FA1"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("attempt should not exist after failed Create, got err=%v", err)
	}

	validAttempt := json.RawMessage(`{"id":"att_01ARZ3NDEKTSV4RRFFQ69G5FA1","revision":1,"job_id":"job_01","system_id":"sys_1"}`)
	if err := env.entities.Create(ctx, domain.KindAttempt, validAttempt); err != nil {
		t.Fatalf("Create retry with valid job_id: %v", err)
	}

	// Remove returns loadDoc error without deleting when the attempt document is malformed.
	entKey, err := EntitySlotKey(domain.KindAttempt, "att_01ARZ3NDEKTSV4RRFFQ69G5FA1")
	if err != nil {
		t.Fatalf("EntitySlotKey: %v", err)
	}
	cmd, err := env.entities.pin.Cmdable(ctx, entKey)
	if err != nil {
		t.Fatalf("Cmdable: %v", err)
	}
	if err := cmd.HSet(ctx, entKey, "rev", "not-a-number").Err(); err != nil {
		t.Fatalf("HSet corrupt rev: %v", err)
	}
	if err := env.entities.Remove(ctx, domain.KindAttempt, "att_01ARZ3NDEKTSV4RRFFQ69G5FA1", 1); err == nil {
		t.Fatal("Remove with malformed attempt doc should fail")
	}
	idxKey, err := AttemptJobIndexKey("job_01")
	if err != nil {
		t.Fatalf("AttemptJobIndexKey: %v", err)
	}
	if err := cmd.ZScore(ctx, idxKey, "att_01ARZ3NDEKTSV4RRFFQ69G5FA1").Err(); err != nil {
		t.Fatalf("job index entry should remain intact when Remove loadDoc fails, got err=%v", err)
	}

	// Restoring rev allows Remove to atomically remove both doc and job index entry.
	if err := cmd.HSet(ctx, entKey, "rev", "1").Err(); err != nil {
		t.Fatalf("HSet rev=1: %v", err)
	}
	if err := env.entities.Remove(ctx, domain.KindAttempt, "att_01ARZ3NDEKTSV4RRFFQ69G5FA1", 1); err != nil {
		t.Fatalf("Remove valid attempt: %v", err)
	}
	if err := cmd.ZScore(ctx, idxKey, "att_01ARZ3NDEKTSV4RRFFQ69G5FA1").Err(); !errors.Is(err, redis.Nil) {
		t.Fatalf("job index entry should be removed atomically by Remove, got err=%v", err)
	}
}

func TestLatestJobAttemptIDPrunesStaleOnReadError(t *testing.T) {
	env := newControlTestEnv(t, 16)
	ctx := context.Background()

	// Seed a corrupt attempt followed by a higher stale ID so firstExistingAttemptID
	// collects the stale ID first and then hits a read error on the corrupt attempt.
	att := json.RawMessage(`{"id":"att_01ARZ3NDEKTSV4RRFFQ69G5FA1","revision":1,"job_id":"job_01","system_id":"sys_1"}`)
	if err := env.entities.Create(ctx, domain.KindAttempt, att); err != nil {
		t.Fatalf("Create attempt: %v", err)
	}
	if err := env.entities.SyncAttemptJobIndex(ctx, "job_01", "att_01ARZ3NDEKTSV4RRFFQ69G5FZZ"); err != nil {
		t.Fatalf("SyncAttemptJobIndex stale: %v", err)
	}
	entKey, err := EntitySlotKey(domain.KindAttempt, "att_01ARZ3NDEKTSV4RRFFQ69G5FA1")
	if err != nil {
		t.Fatalf("EntitySlotKey: %v", err)
	}
	cmd, err := env.entities.pin.Cmdable(ctx, entKey)
	if err != nil {
		t.Fatalf("Cmdable: %v", err)
	}
	if err := cmd.HSet(ctx, entKey, "rev", "corrupt").Err(); err != nil {
		t.Fatalf("HSet corrupt rev: %v", err)
	}

	if _, _, err := env.entities.LatestJobAttemptID(ctx, "job_01"); err == nil {
		t.Fatal("LatestJobAttemptID should return read error for corrupt attempt")
	}
	idxKey, err := AttemptJobIndexKey("job_01")
	if err != nil {
		t.Fatalf("AttemptJobIndexKey: %v", err)
	}
	if err := cmd.ZScore(ctx, idxKey, "att_01ARZ3NDEKTSV4RRFFQ69G5FZZ").Err(); !errors.Is(err, redis.Nil) {
		t.Fatalf("stale attempt ID collected before read error should still be pruned, got err=%v", err)
	}
}

type failingSecondIdxCmdablePin struct {
	SlotClientProvider
	idxKey string
	calls  int
	err    error
}

func (p *failingSecondIdxCmdablePin) Cmdable(ctx context.Context, key string) (redis.Cmdable, error) {
	if key == p.idxKey {
		p.calls++
		if p.calls == 2 {
			return nil, p.err
		}
	}
	return p.SlotClientProvider.Cmdable(ctx, key)
}

func TestLatestJobAttemptIDPropagatesPruneError(t *testing.T) {
	env := newControlTestEnv(t, 16)
	ctx := context.Background()

	if err := env.entities.SyncAttemptJobIndex(ctx, "job_01", "att_01ARZ3NDEKTSV4RRFFQ69G5FZZ"); err != nil {
		t.Fatalf("SyncAttemptJobIndex stale: %v", err)
	}
	idxKey, err := AttemptJobIndexKey("job_01")
	if err != nil {
		t.Fatalf("AttemptJobIndexKey: %v", err)
	}
	pruneErr := errors.New("injected prune failure")
	wrapped, err := NewEntityStore(
		&failingSecondIdxCmdablePin{
			SlotClientProvider: env.entities.pin,
			idxKey:             idxKey,
			err:                pruneErr,
		},
		env.entities.clock,
		env.entities.writePin,
	)
	if err != nil {
		t.Fatalf("NewEntityStore: %v", err)
	}
	if _, _, err := wrapped.LatestJobAttemptID(ctx, "job_01"); !errors.Is(err, pruneErr) {
		t.Fatalf("LatestJobAttemptID prune err=%v, want %v", err, pruneErr)
	}
}

func TestBackfillAttemptJobIndexes(t *testing.T) {
	env := newControlTestEnv(t, 16)
	ctx := context.Background()

	// Simulate pre-upgrade attempts stored directly in entity hash + kind index
	// without the per-job secondary index.
	idxKey, err := EntityIndexKey(domain.KindAttempt)
	if err != nil {
		t.Fatalf("EntityIndexKey: %v", err)
	}
	cmd, err := env.entities.pin.Cmdable(ctx, idxKey)
	if err != nil {
		t.Fatalf("Cmdable: %v", err)
	}
	legacyAttempts := []struct {
		id  string
		raw string
	}{
		{
			id:  "att_01ARZ3NDEKTSV4RRFFQ69G5FA1",
			raw: `{"id":"att_01ARZ3NDEKTSV4RRFFQ69G5FA1","revision":1,"job_id":"job_legacy","system_id":"sys_1"}`,
		},
		{
			id:  "att_01ARZ3NDEKTSV4RRFFQ69G5FA2",
			raw: `{"id":"att_01ARZ3NDEKTSV4RRFFQ69G5FA2","revision":1,"job_id":"job_legacy","system_id":"sys_1"}`,
		},
		{
			id:  "att_01ARZ3NDEKTSV4RRFFQ69G5FA3",
			raw: `{"id":"att_01ARZ3NDEKTSV4RRFFQ69G5FA3","revision":1,"system_id":"sys_1"}`,
		},
	}
	for _, a := range legacyAttempts {
		entKey, err := EntitySlotKey(domain.KindAttempt, a.id)
		if err != nil {
			t.Fatalf("EntitySlotKey: %v", err)
		}
		if err := cmd.HSet(ctx, entKey, "id", a.id, "rev", "1", "payload", a.raw).Err(); err != nil {
			t.Fatalf("HSet legacy attempt: %v", err)
		}
		if err := cmd.ZAdd(ctx, idxKey, redis.Z{Score: 0, Member: a.id}).Err(); err != nil {
			t.Fatalf("ZAdd legacy attempt: %v", err)
		}
	}

	// Before backfill, job index is empty.
	items, _, err := env.entities.ListJobAttempts(ctx, "job_legacy", "", 10)
	if err != nil || len(items) != 0 {
		t.Fatalf("before backfill ListJobAttempts=(%d, %v), want empty", len(items), err)
	}

	if _, err := env.entities.BackfillAttemptJobIndexes(ctx, 0); !errors.Is(err, ErrBadInput) {
		t.Fatalf("scanLimit=0 err=%v, want ErrBadInput", err)
	}

	report, err := env.entities.BackfillAttemptJobIndexes(ctx, 1)
	if err != nil {
		t.Fatalf("BackfillAttemptJobIndexes: %v", err)
	}
	if report.AlreadyCompleted || report.ScannedAttempts != 3 || report.IndexedAttempts != 2 || report.SkippedAttempts != 1 {
		t.Fatalf("unexpected backfill report: %+v", report)
	}

	// After backfill, pre-upgrade attempts are listed and latest is resolved.
	items, next, err := env.entities.ListJobAttempts(ctx, "job_legacy", "", 10)
	if err != nil || len(items) != 2 || next != "" {
		t.Fatalf("after backfill ListJobAttempts=(%d, %q, %v)", len(items), next, err)
	}
	latest, found, err := env.entities.LatestJobAttemptID(ctx, "job_legacy")
	if err != nil || !found || latest != "att_01ARZ3NDEKTSV4RRFFQ69G5FA2" {
		t.Fatalf("after backfill LatestJobAttemptID=(%q, %v, %v)", latest, found, err)
	}

	// Second call is idempotent via durable completion marker.
	again, err := env.entities.BackfillAttemptJobIndexes(ctx, 10)
	if err != nil || !again.AlreadyCompleted {
		t.Fatalf("second BackfillAttemptJobIndexes=(%+v, %v), want AlreadyCompleted", again, err)
	}

	// Corrupt completion marker returns ErrBadInput.
	c, err := env.entities.pin.Cmdable(ctx, AttemptJobIndexBackfillCompleteKey())
	if err != nil {
		t.Fatalf("Cmdable: %v", err)
	}
	if err := c.Set(ctx, AttemptJobIndexBackfillCompleteKey(), "corrupt", 0).Err(); err != nil {
		t.Fatalf("Set corrupt marker: %v", err)
	}
	if _, err := env.entities.BackfillAttemptJobIndexes(ctx, 10); !errors.Is(err, ErrBadInput) {
		t.Fatalf("corrupt marker err=%v, want ErrBadInput", err)
	}
}
