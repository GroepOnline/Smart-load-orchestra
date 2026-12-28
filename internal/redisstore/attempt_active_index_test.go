package redisstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

type cmdCountHook struct {
	single    atomic.Int64
	pipelined atomic.Int64
}

func (h *cmdCountHook) DialHook(next redis.DialHook) redis.DialHook {
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		return next(ctx, network, addr)
	}
}

func (h *cmdCountHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		h.single.Add(1)
		return next(ctx, cmd)
	}
}

func (h *cmdCountHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		h.pipelined.Add(int64(len(cmds)))
		return next(ctx, cmds)
	}
}

func (h *cmdCountHook) reset() {
	h.single.Store(0)
	h.pipelined.Store(0)
}

func (h *cmdCountHook) total() int64 {
	return h.single.Load() + h.pipelined.Load()
}

func attemptJSON(id, jobID, systemID string, state domain.AttemptState) json.RawMessage {
	return json.RawMessage(fmt.Sprintf(
		`{"id":%q,"revision":1,"job_id":%q,"system_id":%q,"state":%q}`,
		id, jobID, systemID, state,
	))
}

func assertZSetMember(t *testing.T, c redis.Cmdable, key, member string, wantPresent bool) {
	t.Helper()
	err := c.ZScore(t.Context(), key, member).Err()
	if wantPresent && err != nil {
		t.Fatalf("expected %q in %q, got err=%v", member, key, err)
	}
	if !wantPresent && !errors.Is(err, redis.Nil) {
		t.Fatalf("expected %q absent from %q, got err=%v", member, key, err)
	}
}

func TestAttemptActiveIndexCRUDAndJournalTransitions(t *testing.T) {
	env := newControlTestEnv(t, 16)
	ctx := context.Background()

	entKey, err := EntitySlotKey(domain.KindAttempt, "att_01")
	if err != nil {
		t.Fatalf("EntitySlotKey: %v", err)
	}
	activeKey := AttemptActiveIndexKey()
	completeKey := AttemptActiveIndexBackfillCompleteKey()
	if HashTag(activeKey) != HashTag(entKey) || HashTag(completeKey) != HashTag(entKey) {
		t.Fatalf("active key %q and complete key %q must share hash tag with %q", activeKey, completeKey, entKey)
	}

	idxKey, err := EntityIndexKey(domain.KindAttempt)
	if err != nil {
		t.Fatalf("EntityIndexKey: %v", err)
	}
	jobIdxKey, err := AttemptJobIndexKey("job_01")
	if err != nil {
		t.Fatalf("AttemptJobIndexKey: %v", err)
	}
	c, err := env.entities.pin.Cmdable(ctx, activeKey)
	if err != nil {
		t.Fatalf("Cmdable: %v", err)
	}

	// Create all 4 active states + 1 terminal state.
	activeIDs := []struct {
		id    string
		state domain.AttemptState
	}{
		{"att_01", domain.AttemptOffered},
		{"att_02", domain.AttemptClaimed},
		{"att_03", domain.AttemptRunning},
		{"att_04", domain.AttemptReconciling},
	}
	for _, tc := range activeIDs {
		if err := env.entities.Create(ctx, domain.KindAttempt, attemptJSON(tc.id, "job_01", "sys_01", tc.state)); err != nil {
			t.Fatalf("Create %s: %v", tc.id, err)
		}
		assertZSetMember(t, c, activeKey, tc.id, true)
		assertZSetMember(t, c, idxKey, tc.id, true)
		assertZSetMember(t, c, jobIdxKey, tc.id, true)
	}
	if err := env.entities.Create(ctx, domain.KindAttempt, attemptJSON("att_05", "job_01", "sys_01", domain.AttemptSucceeded)); err != nil {
		t.Fatalf("Create terminal att_05: %v", err)
	}
	assertZSetMember(t, c, activeKey, "att_05", false)
	assertZSetMember(t, c, idxKey, "att_05", true)
	assertZSetMember(t, c, jobIdxKey, "att_05", true)

	// Save: active -> active keeps att_01 in idx:active; active -> succeeded removes from idx:active
	// while keeping it in :idx and :idx:job:<jobID>.
	rev, err := env.entities.Save(ctx, domain.KindAttempt, attemptJSON("att_01", "job_01", "sys_01", domain.AttemptRunning), 1)
	if err != nil || rev != 2 {
		t.Fatalf("Save active->active: rev=%d err=%v", rev, err)
	}
	assertZSetMember(t, c, activeKey, "att_01", true)

	rev, err = env.entities.Save(ctx, domain.KindAttempt, attemptJSON("att_01", "job_01", "sys_01", domain.AttemptSucceeded), 2)
	if err != nil || rev != 3 {
		t.Fatalf("Save active->succeeded: rev=%d err=%v", rev, err)
	}
	assertZSetMember(t, c, activeKey, "att_01", false)
	assertZSetMember(t, c, idxKey, "att_01", true)
	assertZSetMember(t, c, jobIdxKey, "att_01", true)

	// SaveWithJournal: active -> active keeps att_02 in idx:active; active -> failed removes it.
	_, _, gen2, err := env.entities.LoadWithLifecycle(ctx, domain.KindAttempt, "att_02")
	if err != nil {
		t.Fatalf("LoadWithLifecycle att_02: %v", err)
	}
	rev, err = env.entities.SaveWithJournal(ctx, domain.KindAttempt, attemptJSON("att_02", "job_01", "sys_01", domain.AttemptReconciling), 1, "mut_1", json.RawMessage(`{"ev":1}`), time.Minute, gen2)
	if err != nil || rev != 2 {
		t.Fatalf("SaveWithJournal active->active: rev=%d err=%v", rev, err)
	}
	assertZSetMember(t, c, activeKey, "att_02", true)

	rev, err = env.entities.SaveWithJournal(ctx, domain.KindAttempt, attemptJSON("att_02", "job_01", "sys_01", domain.AttemptFailed), 2, "mut_2", json.RawMessage(`{"ev":2}`), time.Minute, gen2)
	if err != nil || rev != 3 {
		t.Fatalf("SaveWithJournal active->failed: rev=%d err=%v", rev, err)
	}
	assertZSetMember(t, c, activeKey, "att_02", false)
	assertZSetMember(t, c, idxKey, "att_02", true)
	assertZSetMember(t, c, jobIdxKey, "att_02", true)
	if _, err := env.entities.LoadEntityJournal(ctx, domain.KindAttempt, "mut_2"); err != nil {
		t.Fatalf("LoadEntityJournal mut_2: %v", err)
	}

	// Remove deletes att_03 from :idx, :idx:job:<jobID>, and :idx:active.
	if err := env.entities.Remove(ctx, domain.KindAttempt, "att_03", 1); err != nil {
		t.Fatalf("Remove att_03: %v", err)
	}
	assertZSetMember(t, c, activeKey, "att_03", false)
	assertZSetMember(t, c, idxKey, "att_03", false)
	assertZSetMember(t, c, jobIdxKey, "att_03", false)

	// RemoveWithJournal deletes att_04 from all indexes and writes the mutation journal.
	_, _, gen4, err := env.entities.LoadWithLifecycle(ctx, domain.KindAttempt, "att_04")
	if err != nil {
		t.Fatalf("LoadWithLifecycle att_04: %v", err)
	}
	if err := env.entities.RemoveWithJournal(ctx, domain.KindAttempt, "att_04", 1, "mut_3", json.RawMessage(`{"ev":3}`), time.Minute, gen4); err != nil {
		t.Fatalf("RemoveWithJournal att_04: %v", err)
	}
	assertZSetMember(t, c, activeKey, "att_04", false)
	assertZSetMember(t, c, idxKey, "att_04", false)
	assertZSetMember(t, c, jobIdxKey, "att_04", false)
	if _, err := env.entities.LoadEntityJournal(ctx, domain.KindAttempt, "mut_3"); err != nil {
		t.Fatalf("LoadEntityJournal mut_3: %v", err)
	}

	// Input validation on ListActiveAttempts.
	if _, _, err := env.entities.ListActiveAttempts(ctx, "", 0); !errors.Is(err, ErrBadInput) {
		t.Fatalf("limit=0 err=%v, want ErrBadInput", err)
	}
	if _, _, err := env.entities.ListActiveAttempts(ctx, "", math.MaxInt); !errors.Is(err, ErrBadInput) {
		t.Fatalf("limit=MaxInt err=%v, want ErrBadInput", err)
	}
	if _, _, err := env.entities.ListActiveAttempts(ctx, "bad{cursor", 10); !errors.Is(err, ErrBadInput) {
		t.Fatalf("bad cursor err=%v, want ErrBadInput", err)
	}
}

func TestListActiveAttemptsLazyPruneAndPagination(t *testing.T) {
	env := newControlTestEnv(t, 16)
	ctx := context.Background()

	// Seed 3 active attempts and 3 terminal attempts.
	for _, tc := range []struct {
		id    string
		state domain.AttemptState
	}{
		{"att_01", domain.AttemptSucceeded},
		{"att_02", domain.AttemptOffered},
		{"att_03", domain.AttemptCancelled},
		{"att_04", domain.AttemptRunning},
		{"att_05", domain.AttemptClaimed},
		{"att_06", domain.AttemptFailed},
	} {
		if err := env.entities.Create(ctx, domain.KindAttempt, attemptJSON(tc.id, "job_01", "sys_01", tc.state)); err != nil {
			t.Fatalf("Create %s: %v", tc.id, err)
		}
	}

	// Inject stale terminal IDs into idx:active (including trailing att_06).
	activeKey := AttemptActiveIndexKey()
	c, err := env.entities.pin.Cmdable(ctx, activeKey)
	if err != nil {
		t.Fatalf("Cmdable: %v", err)
	}
	if err := c.ZAdd(ctx, activeKey,
		redis.Z{Score: 0, Member: "att_01"},
		redis.Z{Score: 0, Member: "att_03"},
		redis.Z{Score: 0, Member: "att_06"},
	).Err(); err != nil {
		t.Fatalf("inject stale active entries: %v", err)
	}

	// Page 1 (limit=2) skips stale att_01 and att_03, returns att_02 & att_04 with next=att_04.
	p1, next1, err := env.entities.ListActiveAttempts(ctx, "", 2)
	if err != nil {
		t.Fatalf("ListActiveAttempts page1: %v", err)
	}
	if len(p1) != 2 || next1 != "att_04" {
		t.Fatalf("page1 len=%d next=%q, want len=2 next=att_04", len(p1), next1)
	}
	assertZSetMember(t, c, activeKey, "att_01", false)
	assertZSetMember(t, c, activeKey, "att_03", false)

	// Page 2 (limit=2) returns att_05 with next="" even though stale att_06 trailed it,
	// and lazily prunes att_06.
	p2, next2, err := env.entities.ListActiveAttempts(ctx, next1, 2)
	if err != nil {
		t.Fatalf("ListActiveAttempts page2: %v", err)
	}
	if len(p2) != 1 || next2 != "" {
		t.Fatalf("page2 len=%d next=%q, want len=1 next=\"\"", len(p2), next2)
	}
	assertZSetMember(t, c, activeKey, "att_06", false)
}

func TestBackfillAttemptActiveIndex(t *testing.T) {
	env := newControlTestEnv(t, 16)
	ctx := context.Background()

	idxKey, err := EntityIndexKey(domain.KindAttempt)
	if err != nil {
		t.Fatalf("EntityIndexKey: %v", err)
	}
	c, err := env.entities.pin.Cmdable(ctx, idxKey)
	if err != nil {
		t.Fatalf("Cmdable: %v", err)
	}

	// Simulate pre-upgrade attempts stored directly in entity hash + primary index
	// without {tenant:ctl-attempt}:idx:active.
	legacy := []struct {
		id    string
		state domain.AttemptState
	}{
		{"att_01", domain.AttemptOffered},
		{"att_02", domain.AttemptSucceeded},
		{"att_03", domain.AttemptClaimed},
		{"att_04", domain.AttemptFailed},
		{"att_05", domain.AttemptRunning},
		{"att_06", domain.AttemptCancelled},
		{"att_07", domain.AttemptReconciling},
	}
	for _, a := range legacy {
		entKey, err := EntitySlotKey(domain.KindAttempt, a.id)
		if err != nil {
			t.Fatalf("EntitySlotKey: %v", err)
		}
		raw := string(attemptJSON(a.id, "job_legacy", "sys_1", a.state))
		if err := c.HSet(ctx, entKey, "id", a.id, "rev", "1", "payload", raw).Err(); err != nil {
			t.Fatalf("HSet legacy attempt: %v", err)
		}
		if err := c.ZAdd(ctx, idxKey, redis.Z{Score: 0, Member: a.id}).Err(); err != nil {
			t.Fatalf("ZAdd legacy attempt: %v", err)
		}
	}

	// Before backfill, active index is empty.
	items, _, err := env.entities.ListActiveAttempts(ctx, "", 10)
	if err != nil || len(items) != 0 {
		t.Fatalf("before backfill ListActiveAttempts=(%d, %v), want empty", len(items), err)
	}

	if _, err := env.entities.BackfillAttemptActiveIndex(ctx, 0); !errors.Is(err, ErrBadInput) {
		t.Fatalf("scanLimit=0 err=%v, want ErrBadInput", err)
	}

	report, err := env.entities.BackfillAttemptActiveIndex(ctx, 2)
	if err != nil {
		t.Fatalf("BackfillAttemptActiveIndex: %v", err)
	}
	if report.AlreadyCompleted || report.ScannedAttempts != 7 || report.IndexedAttempts != 4 || report.SkippedAttempts != 3 {
		t.Fatalf("unexpected backfill report: %+v", report)
	}

	items, next, err := env.entities.ListActiveAttempts(ctx, "", 10)
	if err != nil || len(items) != 4 || next != "" {
		t.Fatalf("after backfill ListActiveAttempts=(%d, %q, %v)", len(items), next, err)
	}

	// Second call is idempotent via durable completion marker.
	again, err := env.entities.BackfillAttemptActiveIndex(ctx, 10)
	if err != nil || !again.AlreadyCompleted || again.ScannedAttempts != 0 {
		t.Fatalf("second BackfillAttemptActiveIndex=(%+v, %v), want AlreadyCompleted", again, err)
	}

	// Corrupt completion marker returns ErrBadInput.
	if err := c.Set(ctx, AttemptActiveIndexBackfillCompleteKey(), "corrupt", 0).Err(); err != nil {
		t.Fatalf("Set corrupt marker: %v", err)
	}
	if _, err := env.entities.BackfillAttemptActiveIndex(ctx, 10); !errors.Is(err, ErrBadInput) {
		t.Fatalf("corrupt marker err=%v, want ErrBadInput", err)
	}
}

type failingScriptPin struct {
	SlotClientProvider
	scriptName string
	err        error
}

func (p *failingScriptPin) Run(ctx context.Context, script *Script, keys []string, args []any, pin Pin) (any, error) {
	if script != nil && script.Name == p.scriptName {
		return nil, p.err
	}
	return p.SlotClientProvider.Run(ctx, script, keys, args, pin)
}

type oneShotActivePruneHook struct {
	activeKey string
	pruneSHA  string
	pruneSrc  string
	fired     atomic.Bool
	onPrune   func(ctx context.Context) error
	hookErr   error
}

func (h *oneShotActivePruneHook) DialHook(next redis.DialHook) redis.DialHook {
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		return next(ctx, network, addr)
	}
}

func (h *oneShotActivePruneHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		if h.matchesActivePrune(cmd) && h.fired.CompareAndSwap(false, true) {
			if err := h.onPrune(ctx); err != nil {
				h.hookErr = err
			}
		}
		return next(ctx, cmd)
	}
}

func (h *oneShotActivePruneHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		return next(ctx, cmds)
	}
}

func (h *oneShotActivePruneHook) matchesActivePrune(cmd redis.Cmder) bool {
	args := cmd.Args()
	if len(args) < 2 {
		return false
	}
	name := strings.ToLower(fmt.Sprint(args[0]))
	switch name {
	case "zrem":
		return fmt.Sprint(args[1]) == h.activeKey
	case "evalsha":
		return fmt.Sprint(args[1]) == h.pruneSHA
	case "eval":
		return fmt.Sprint(args[1]) == h.pruneSrc
	default:
		return false
	}
}

func TestActiveIndexPruneMustNotDeleteRecreatedActiveAttempt(t *testing.T) {
	f := newFakeServer(t)
	clock := newTestClock()
	ctx := context.Background()

	// Writer client (unhooked) seeds the fixture and performs the concurrent
	// Remove(rev=1) + Create(same id, running) interleaving.
	writerClient := newClient(t, f.addr)
	writerStore, err := NewEntityStore(NewStandalonePin(writerClient), clock, Pin{})
	if err != nil {
		t.Fatalf("NewEntityStore writer: %v", err)
	}

	const id = "att_recreated_01"
	activeKey := AttemptActiveIndexKey()

	// Seed a terminal attempt (generation=1, rev=1) and inject a stale member in idx:active.
	if err := writerStore.Create(ctx, domain.KindAttempt, attemptJSON(id, "job_1", "sys_1", domain.AttemptSucceeded)); err != nil {
		t.Fatalf("Create terminal attempt: %v", err)
	}
	if err := writerClient.ZAdd(ctx, activeKey, redis.Z{Score: 0, Member: id}).Err(); err != nil {
		t.Fatalf("inject stale active member: %v", err)
	}
	// Mark startup migration completed so backfill will not repair a lost membership.
	if _, err := writerStore.BackfillAttemptActiveIndex(ctx, 10); err != nil {
		t.Fatalf("BackfillAttemptActiveIndex initial: %v", err)
	}

	// Reader client with a one-shot ProcessHook intercepting the active-index prune.
	readerClient := newClient(t, f.addr)
	hook := &oneShotActivePruneHook{
		activeKey: activeKey,
		pruneSHA:  ControlAttemptActiveIndexPrune.SHA,
		pruneSrc:  ControlAttemptActiveIndexPrune.Src,
		onPrune: func(hookCtx context.Context) error {
			if err := writerStore.Remove(hookCtx, domain.KindAttempt, id, 1); err != nil {
				return fmt.Errorf("concurrent Remove(rev=1): %w", err)
			}
			if err := writerStore.Create(hookCtx, domain.KindAttempt, attemptJSON(id, "job_2", "sys_2", domain.AttemptRunning)); err != nil {
				return fmt.Errorf("concurrent Create(running): %w", err)
			}
			raw, rev, gen, err := writerStore.LoadWithLifecycle(hookCtx, domain.KindAttempt, id)
			if err != nil {
				return fmt.Errorf("LoadWithLifecycle recreated: %w", err)
			}
			var att struct {
				State domain.AttemptState `json:"state"`
			}
			if err := json.Unmarshal(raw, &att); err != nil {
				return fmt.Errorf("unmarshal recreated: %w", err)
			}
			if att.State != domain.AttemptRunning || gen != "2" || rev != 1 {
				return fmt.Errorf("recreated attempt state=%s generation=%s rev=%d, want running/2/1", att.State, gen, rev)
			}
			if err := writerClient.ZScore(hookCtx, activeKey, id).Err(); err != nil {
				return fmt.Errorf("recreated attempt missing from active index before prune: %w", err)
			}
			return nil
		},
	}
	readerClient.AddHook(hook)
	readerStore, err := NewEntityStore(NewStandalonePin(readerClient), clock, Pin{})
	if err != nil {
		t.Fatalf("NewEntityStore reader: %v", err)
	}

	// Trigger the stale read -> interleaved Remove+Create -> prune sequence.
	if _, _, err := readerStore.ListActiveAttempts(ctx, "", 10); err != nil {
		t.Fatalf("ListActiveAttempts during interleaving: %v", err)
	}
	if !hook.fired.Load() {
		t.Fatal("expected one-shot active prune hook to fire")
	}
	if hook.hookErr != nil {
		t.Fatalf("interleaving hook failed: %v", hook.hookErr)
	}

	// The recreated running attempt must still be indexed and returned by the next read.
	assertZSetMember(t, writerClient, activeKey, id, true)
	items, next, err := writerStore.ListActiveAttempts(ctx, "", 10)
	if err != nil {
		t.Fatalf("ListActiveAttempts after interleaving: %v", err)
	}
	if len(items) != 1 || next != "" {
		t.Fatalf("after interleaving ListActiveAttempts=(len=%d, next=%q), want len=1 next=\"\"", len(items), next)
	}
	var got struct {
		ID    string              `json:"id"`
		State domain.AttemptState `json:"state"`
	}
	if err := json.Unmarshal(items[0], &got); err != nil {
		t.Fatalf("unmarshal listed attempt: %v", err)
	}
	if got.ID != id || got.State != domain.AttemptRunning {
		t.Fatalf("listed attempt=%+v, want id=%s state=running", got, id)
	}

	// Confirm migration marker remains completed.
	rep, err := writerStore.BackfillAttemptActiveIndex(ctx, 10)
	if err != nil || !rep.AlreadyCompleted {
		t.Fatalf("BackfillAttemptActiveIndex=(%+v, %v), want AlreadyCompleted=true", rep, err)
	}
}

func TestAttemptActiveIndexEdgeCasesAndErrors(t *testing.T) {
	env := newControlTestEnv(t, 16)
	ctx := context.Background()

	// Create, Save, and Remove an attempt with no job_id (exercises AttemptJobNoopIndexKey).
	noJobActive := json.RawMessage(`{"id":"att_nojob_1","revision":1,"system_id":"sys_1","state":"offered"}`)
	if err := env.entities.Create(ctx, domain.KindAttempt, noJobActive); err != nil {
		t.Fatalf("Create no-job attempt: %v", err)
	}
	if _, err := env.entities.Save(ctx, domain.KindAttempt, noJobActive, 99); !errors.Is(err, ErrRevisionMismatch) {
		t.Fatalf("Save mismatch err=%v, want ErrRevisionMismatch", err)
	}
	if _, err := env.entities.SaveWithJournal(ctx, domain.KindAttempt, noJobActive, 99, "mut_bad", json.RawMessage(`{"ev":1}`), time.Minute, ""); !errors.Is(err, ErrRevisionMismatch) {
		t.Fatalf("SaveWithJournal mismatch err=%v, want ErrRevisionMismatch", err)
	}
	if err := env.entities.Remove(ctx, domain.KindAttempt, "att_missing", 1); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Remove missing err=%v, want ErrNotFound", err)
	}
	if err := env.entities.RemoveWithJournal(ctx, domain.KindAttempt, "att_missing", 1, "mut_rm", json.RawMessage(`{"ev":1}`), time.Minute, ""); !errors.Is(err, ErrNotFound) {
		t.Fatalf("RemoveWithJournal missing err=%v, want ErrNotFound", err)
	}
	if err := env.entities.RemoveWithJournal(ctx, domain.KindAttempt, "att_nojob_1", 1, "mut_rm2", json.RawMessage(`{"ev":2}`), time.Minute, ""); err != nil {
		t.Fatalf("RemoveWithJournal no-job attempt: %v", err)
	}

	// ListActiveAttempts returns decode error for corrupt JSON and still prunes preceding stale IDs.
	activeKey := AttemptActiveIndexKey()
	c, err := env.entities.pin.Cmdable(ctx, activeKey)
	if err != nil {
		t.Fatalf("Cmdable: %v", err)
	}
	if err := env.entities.Create(ctx, domain.KindAttempt, attemptJSON("att_a_term", "job_1", "sys_1", domain.AttemptSucceeded)); err != nil {
		t.Fatalf("Create terminal: %v", err)
	}
	corruptKey, err := EntitySlotKey(domain.KindAttempt, "att_b_corrupt")
	if err != nil {
		t.Fatalf("EntitySlotKey: %v", err)
	}
	if err := c.HSet(ctx, corruptKey, "id", "att_b_corrupt", "rev", "1", "payload", `{invalid`).Err(); err != nil {
		t.Fatalf("HSet corrupt: %v", err)
	}
	if err := c.ZAdd(ctx, activeKey,
		redis.Z{Score: 0, Member: "att_a_term"},
		redis.Z{Score: 0, Member: "att_b_corrupt"},
	).Err(); err != nil {
		t.Fatalf("ZAdd stale+corrupt: %v", err)
	}
	if _, _, err := env.entities.ListActiveAttempts(ctx, "", 10); err == nil {
		t.Fatal("expected decode error for corrupt attempt payload")
	}
	assertZSetMember(t, c, activeKey, "att_a_term", false)

	// PruneActiveAttemptIDs empty/bad-id handling.
	if err := env.entities.PruneActiveAttemptIDs(ctx); err != nil {
		t.Fatalf("PruneActiveAttemptIDs empty: %v", err)
	}
	if err := env.entities.PruneActiveAttemptIDs(ctx, "bad{id"); !errors.Is(err, ErrBadInput) {
		t.Fatalf("PruneActiveAttemptIDs bad id err=%v, want ErrBadInput", err)
	}

	// ListActiveAttempts propagates prune error.
	if err := c.ZRem(ctx, activeKey, "att_b_corrupt").Err(); err != nil {
		t.Fatalf("ZRem corrupt: %v", err)
	}
	if err := c.ZAdd(ctx, activeKey, redis.Z{Score: 0, Member: "att_a_term"}).Err(); err != nil {
		t.Fatalf("ZAdd stale: %v", err)
	}
	errPrune := errors.New("injected active prune failure")
	wrapped, err := NewEntityStore(
		&failingScriptPin{
			SlotClientProvider: env.entities.pin,
			scriptName:         ControlAttemptActiveIndexPrune.Name,
			err:                errPrune,
		},
		env.entities.clock,
		env.entities.writePin,
	)
	if err != nil {
		t.Fatalf("NewEntityStore: %v", err)
	}
	if _, _, err := wrapped.ListActiveAttempts(ctx, "", 10); !errors.Is(err, errPrune) {
		t.Fatalf("ListActiveAttempts prune err=%v, want %v", err, errPrune)
	}
}

func seed10kTerminalAndActiveAttempts(tb testing.TB, store *EntityStore, terminalCount, activeCount int) {
	tb.Helper()
	ctx := context.Background()
	idxKey, err := EntityIndexKey(domain.KindAttempt)
	if err != nil {
		tb.Fatalf("EntityIndexKey: %v", err)
	}
	activeKey := AttemptActiveIndexKey()
	c, err := store.pin.Cmdable(ctx, idxKey)
	if err != nil {
		tb.Fatalf("Cmdable: %v", err)
	}

	// Seed terminal attempts directly in batches to keep test/benchmark setup fast.
	const batch = 500
	terminalStates := []domain.AttemptState{domain.AttemptSucceeded, domain.AttemptFailed, domain.AttemptCancelled}
	for start := 0; start < terminalCount; start += batch {
		end := min(start+batch, terminalCount)
		pipe := c.Pipeline()
		zMembers := make([]redis.Z, 0, end-start)
		for i := start; i < end; i++ {
			id := fmt.Sprintf("att_term_%06d", i)
			entKey, err := EntitySlotKey(domain.KindAttempt, id)
			if err != nil {
				tb.Fatalf("EntitySlotKey: %v", err)
			}
			state := terminalStates[i%len(terminalStates)]
			raw := string(attemptJSON(id, "job_hist", "sys_1", state))
			pipe.HSet(ctx, entKey, "id", id, "rev", "1", "payload", raw)
			zMembers = append(zMembers, redis.Z{Score: 0, Member: id})
		}
		pipe.ZAdd(ctx, idxKey, zMembers...)
		if _, err := pipe.Exec(ctx); err != nil {
			tb.Fatalf("seed terminal batch: %v", err)
		}
	}

	activeStates := []domain.AttemptState{domain.AttemptOffered, domain.AttemptClaimed, domain.AttemptRunning, domain.AttemptReconciling}
	for i := 0; i < activeCount; i++ {
		id := fmt.Sprintf("att_zactive_%04d", i)
		state := activeStates[i%len(activeStates)]
		if err := store.Create(ctx, domain.KindAttempt, attemptJSON(id, "job_live", "sys_live", state)); err != nil {
			tb.Fatalf("Create active attempt %s: %v", id, err)
		}
	}
	if card, err := c.ZCard(ctx, activeKey).Result(); err != nil || int(card) != activeCount {
		tb.Fatalf("active index card=%d err=%v, want %d", card, err, activeCount)
	}
}

func TestListActiveAttemptsConstantCommandsWith10kTerminal(t *testing.T) {
	f := newFakeServer(t)
	client := newClient(t, f.addr)
	hook := &cmdCountHook{}
	client.AddHook(hook)
	store, err := NewEntityStore(NewStandalonePin(client), newTestClock(), Pin{})
	if err != nil {
		t.Fatalf("NewEntityStore: %v", err)
	}

	const terminalCount = 10_000
	const activeCount = 5
	seed10kTerminalAndActiveAttempts(t, store, terminalCount, activeCount)

	ctx := context.Background()
	hook.reset()
	items, next, err := store.ListActiveAttempts(ctx, "", 50)
	if err != nil {
		t.Fatalf("ListActiveAttempts: %v", err)
	}
	if len(items) != activeCount || next != "" {
		t.Fatalf("ListActiveAttempts len=%d next=%q, want %d and empty", len(items), next, activeCount)
	}
	activeCmds := hook.total()
	// 1 ZRangeArgs + 5 pipelined HMGet = 6 commands regardless of 10,000 terminal attempts.
	if activeCmds > 10 {
		t.Fatalf("ListActiveAttempts issued %d Valkey commands with %d terminal attempts, want <= 10 (O(page_limit))", activeCmds, terminalCount)
	}

	// Verify idle cluster (0 active attempts, 10,000 terminal attempts) takes a single ZRange command.
	for i := 0; i < activeCount; i++ {
		id := fmt.Sprintf("att_zactive_%04d", i)
		if _, err := store.Save(ctx, domain.KindAttempt, attemptJSON(id, "job_live", "sys_live", domain.AttemptSucceeded), 1); err != nil {
			t.Fatalf("Save terminal %s: %v", id, err)
		}
	}
	hook.reset()
	idleItems, idleNext, err := store.ListActiveAttempts(ctx, "", 50)
	if err != nil || len(idleItems) != 0 || idleNext != "" {
		t.Fatalf("idle ListActiveAttempts=(%d, %q, %v)", len(idleItems), idleNext, err)
	}
	if idleCmds := hook.total(); idleCmds != 1 {
		t.Fatalf("idle ListActiveAttempts issued %d commands, want 1", idleCmds)
	}
}

func newBenchEntityStore(b *testing.B) *EntityStore {
	b.Helper()
	f := newFakeServerTB(b)
	client := redis.NewClient(&redis.Options{Addr: f.addr})
	b.Cleanup(func() { _ = client.Close() })
	store, err := NewEntityStore(NewStandalonePin(client), newTestClock(), Pin{})
	if err != nil {
		b.Fatalf("NewEntityStore: %v", err)
	}
	return store
}

func BenchmarkEntityStoreAttemptsWith10kTerminal(b *testing.B) {
	store := newBenchEntityStore(b)
	seed10kTerminalAndActiveAttempts(b, store, 10_000, 5)
	ctx := context.Background()

	b.Run("FullScan_Before", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			cursor := ""
			activeFound := 0
			for {
				raws, next, err := store.Scan(ctx, domain.KindAttempt, cursor, 256)
				if err != nil {
					b.Fatalf("Scan: %v", err)
				}
				for _, raw := range raws {
					var att struct {
						State domain.AttemptState `json:"state"`
					}
					if err := json.Unmarshal(raw, &att); err != nil {
						b.Fatalf("Unmarshal: %v", err)
					}
					if att.State.IsActive() {
						activeFound++
					}
				}
				if next == "" {
					break
				}
				cursor = next
			}
			if activeFound != 5 {
				b.Fatalf("activeFound=%d, want 5", activeFound)
			}
		}
	})

	b.Run("ActiveIndex_After", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			raws, next, err := store.ListActiveAttempts(ctx, "", 50)
			if err != nil {
				b.Fatalf("ListActiveAttempts: %v", err)
			}
			if len(raws) != 5 || next != "" {
				b.Fatalf("len=%d next=%q, want 5 and empty", len(raws), next)
			}
		}
	})
}
