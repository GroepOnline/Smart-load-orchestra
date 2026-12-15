package redisstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

// fakeRedisErr satisfies the public redis.Error marker interface.
type fakeRedisErr string

func (e fakeRedisErr) Error() string { return string(e) }
func (e fakeRedisErr) RedisError()   {}

func TestTranslate(t *testing.T) {
	if translate(nil) != nil {
		t.Fatal("nil input")
	}
	errRaw := errors.New("connection refused")
	if got := translate(errRaw); got != errRaw {
		t.Fatalf("non-script error rewritten: %v", got)
	}
	scriptErr := error(fakeRedisErr("ERR_FENCE_MISMATCH token expired"))
	if !errors.Is(translate(scriptErr), ErrFenceMismatch) {
		t.Fatal("fence mismatch not mapped")
	}
	unknown := error(fakeRedisErr("ERR_WHATEVER new code"))
	if errors.Is(translate(unknown), ErrFenceMismatch) || !strings.Contains(translate(unknown).Error(), "ERR_WHATEVER") {
		t.Fatalf("unknown error not passed through: %v", translate(unknown))
	}
}

type stubConn struct {
	evalSha    []*redis.Cmd
	scriptLoad *redis.StringCmd
	waitAOF    *redis.IntSliceCmd
	calls      []string
}

func (s *stubConn) EvalSha(ctx context.Context, sha string, keys []string, args ...interface{}) *redis.Cmd {
	s.calls = append(s.calls, "evalsha")
	if len(s.evalSha) == 0 {
		cmd := redis.NewCmd(ctx)
		cmd.SetErr(errors.New("exhausted"))
		return cmd
	}
	cmd := s.evalSha[0]
	s.evalSha = s.evalSha[1:]
	return cmd
}

func (s *stubConn) Eval(ctx context.Context, script string, keys []string, args ...interface{}) *redis.Cmd {
	cmd := redis.NewCmd(ctx)
	cmd.SetErr(errors.New("eval not expected"))
	return cmd
}

func (s *stubConn) ScriptLoad(ctx context.Context, script string) *redis.StringCmd {
	s.calls = append(s.calls, "load")
	if s.scriptLoad != nil {
		return s.scriptLoad
	}
	cmd := redis.NewStringCmd(ctx)
	cmd.SetVal("abc")
	return cmd
}

func (s *stubConn) WaitAOF(ctx context.Context, a, b int, d time.Duration) *redis.IntSliceCmd {
	s.calls = append(s.calls, "waitaof")
	return s.waitAOF
}

func noscriptCmd(ctx context.Context) *redis.Cmd {
	cmd := redis.NewCmd(ctx)
	cmd.SetErr(redis.ErrNoScript)
	return cmd
}

func TestEvalShaReloadBranches(t *testing.T) {
	ctx := context.Background()

	t.Run("reload then ok", func(t *testing.T) {
		ok := redis.NewCmd(ctx)
		ok.SetVal(int64(7))
		conn := &stubConn{evalSha: []*redis.Cmd{noscriptCmd(ctx), ok}}
		v, err := evalShaReload(ctx, conn, ClaimAttempt, []string{"k"}, nil)
		if err != nil || v != int64(7) {
			t.Fatalf("v=%v err=%v", v, err)
		}
	})

	t.Run("load fails", func(t *testing.T) {
		bad := redis.NewStringCmd(ctx)
		bad.SetErr(errors.New("oom"))
		conn := &stubConn{evalSha: []*redis.Cmd{noscriptCmd(ctx)}, scriptLoad: bad}
		if _, err := evalShaReload(ctx, conn, ClaimAttempt, []string{"k"}, nil); err == nil ||
			!strings.Contains(err.Error(), "reload") {
			t.Fatalf("err=%v", err)
		}
	})

	t.Run("still noscript", func(t *testing.T) {
		conn := &stubConn{evalSha: []*redis.Cmd{noscriptCmd(ctx), noscriptCmd(ctx)}}
		_, err := evalShaReload(ctx, conn, ClaimAttempt, []string{"k"}, nil)
		if err == nil || !strings.Contains(err.Error(), "NOSCRIPT") {
			t.Fatalf("err=%v", err)
		}
	})

	t.Run("non-noscript error", func(t *testing.T) {
		bad := redis.NewCmd(ctx)
		bad.SetErr(fakeRedisErr("ERR_BUDGET_EXCEEDED"))
		conn := &stubConn{evalSha: []*redis.Cmd{bad}}
		_, err := evalShaReload(ctx, conn, BudgetReserve, []string{"k"}, nil)
		if !redis.HasErrorPrefix(err, "ERR_BUDGET_EXCEEDED") {
			t.Fatalf("err=%v", err)
		}
		if len(conn.calls) != 1 {
			t.Fatalf("calls=%v, want single evalsha", conn.calls)
		}
	})
}

func TestRunPinnedWaitAOFShape(t *testing.T) {
	ctx := context.Background()
	ok := redis.NewCmd(ctx)
	ok.SetVal(int64(1))
	short := redis.NewIntSliceCmd(ctx)
	short.SetVal([]int64{1})
	conn := &stubConn{evalSha: []*redis.Cmd{ok}, waitAOF: short}
	_, err := runPinned(ctx, conn, ClaimAttempt, []string{"k"}, nil, Pin{Local: 1, Timeout: time.Second})
	if !errors.Is(err, ErrDurabilityNotMet) {
		t.Fatalf("err=%v, want ErrDurabilityNotMet", err)
	}
}

func TestDecodeHelpers(t *testing.T) {
	if _, err := int64At("not-a-slice", 0); err == nil {
		t.Fatal("non-slice accepted")
	}
	if _, err := int64At([]interface{}{}, 0); err == nil {
		t.Fatal("empty slice accepted")
	}
	if _, err := int64At([]interface{}{1.5}, 0); err == nil {
		t.Fatal("float accepted")
	}
	if n, err := int64At([]interface{}{"42"}, 0); err != nil || n != 42 {
		t.Fatalf("string decode n=%d err=%v", n, err)
	}
	if _, err := int64At([]interface{}{"x"}, 0); err == nil {
		t.Fatal("bad string accepted")
	}
	if _, err := int64Reply(nil); err == nil {
		t.Fatal("nil accepted")
	}
	if n, err := int64Reply(int64(9)); err != nil || n != 9 {
		t.Fatalf("int reply n=%d err=%v", n, err)
	}
	if _, err := int64Reply("nan"); err == nil {
		t.Fatal("bad string accepted")
	}
}

func TestOfferAttemptInputValidationAndReplyParsing(t *testing.T) {
	base := OfferAttemptInput{
		PoolID: "p1", SystemID: "s1", AttemptID: "a1", JobID: "j1",
		HandoffMode: domain.HandoffJITEphemeral, Isolation: "moby-rootless", EstimatedUnits: 1,
		Resources: domain.Resources{CPUMillis: 100, MemoryBytes: 100}, RequiredCapabilities: []string{"linux"},
		AcceptTTL: 30 * time.Second,
	}
	valid := base
	negativeDisk := int64(-1)
	valid.Resources.DiskBytes = &negativeDisk
	if _, err := validateOfferAttemptInput(valid); !errors.Is(err, ErrBadInput) {
		t.Fatalf("negative disk err=%v", err)
	}
	valid = base
	valid.RequiredCapabilities = []string{""}
	if _, err := validateOfferAttemptInput(valid); !errors.Is(err, ErrBadInput) {
		t.Fatalf("empty capability err=%v", err)
	}
	valid = base
	positiveDisk := int64(128)
	valid.Resources.DiskBytes = &positiveDisk
	disk, err := validateOfferAttemptInput(valid)
	if err != nil || disk != positiveDisk {
		t.Fatalf("positive disk=%d err=%v", disk, err)
	}
	if _, err := parseOfferedAttempt(nil); err == nil {
		t.Fatal("malformed offer reply unexpectedly parsed")
	}
	if _, err := parseOfferedAttempt([]interface{}{"", "1", "2"}); err == nil {
		t.Fatal("empty system reply unexpectedly parsed")
	}
	if _, err := parseOfferedAttempt([]interface{}{"s1", "bad", "2"}); err == nil {
		t.Fatal("non-numeric fence unexpectedly parsed")
	}
	offer, err := parseOfferedAttempt([]interface{}{"s1", "2", "3"})
	if err != nil || offer != (OfferedAttempt{SystemID: "s1", FenceToken: 2, LeaseExpiresAtMs: 3}) {
		t.Fatalf("offer=%#v err=%v", offer, err)
	}
}

func JobConcurrencyKeyForIdentityForTest(repositoryID int64, group string) (string, error) {
	return jobConcurrencyKeyForIdentity(repositoryID, group)
}

func LegacyJobConcurrencyKeyForIdentityForTest(repo, group string) (string, error) {
	return legacyJobConcurrencyKeyForIdentity(repo, group)
}

func JobConcurrencyKeyForExistingForTest(ctx context.Context, s *EntityStore, entKey string) (string, bool, error) {
	return s.jobConcurrencyKeyForExisting(ctx, entKey)
}

func JobAdmissionScriptKeysForTest(ctx context.Context, s *EntityStore, id string, payload json.RawMessage, superseded []JobSupersedeMutation) ([]string, bool, error) {
	return s.jobAdmissionScriptKeys(ctx, id, payload, superseded)
}

func TestEntityStoreRejectsRevisionAndLimitOverflow(t *testing.T) {
	if _, err := scanBatchCount(math.MaxInt); !errors.Is(err, ErrBadInput) {
		t.Fatalf("scanBatchCount(MaxInt) err=%v, want ErrBadInput", err)
	}
	if got, err := scanBatchCount(1); err != nil || got != 2 {
		t.Fatalf("scanBatchCount(1)=%d,%v", got, err)
	}
	payload := json.RawMessage(`{"id":"polp_01ARZ3NDEKTSV4RRFFQ69G5FZZ"}`)
	if _, err := (&EntityStore{}).Save(context.Background(), domain.KindPool, payload, math.MaxInt64); !errors.Is(err, ErrBadInput) {
		t.Fatalf("Save MaxInt64 err=%v, want ErrBadInput", err)
	}
}

func TestJobConcurrencyScriptKeyValidation(t *testing.T) {
	if _, _, err := jobConcurrencyScriptKey(json.RawMessage(`{`)); !errors.Is(err, ErrBadInput) {
		t.Fatalf("invalid JSON err=%v, want ErrBadInput", err)
	}
	key, enabled, err := jobConcurrencyScriptKey(json.RawMessage(`{"id":"job_01ARZ3NDEKTSV4RRFFQ69G5FB0"}`))
	if err != nil || enabled || key == "" {
		t.Fatalf("missing concurrency key=%q enabled=%v err=%v", key, enabled, err)
	}
	payload := func(repo string, repositoryID int64, group string) json.RawMessage {
		return json.RawMessage(fmt.Sprintf(`{"impact":{"repo":%q,"repository_id":%d,"source_event":{"concurrency":{"group":%q,"cancel_in_progress":true}}}}`, repo, repositoryID, group))
	}
	missingID := json.RawMessage(`{"impact":{"repo":"GroepOnline/cloudflare","source_event":{"concurrency":{"group":"group","cancel_in_progress":true}}}}`)
	for name, raw := range map[string]json.RawMessage{
		"negative repository id": payload("GroepOnline/cloudflare", -1, "group"),
		"unsafe repository id":   payload("GroepOnline/cloudflare", 9007199254740992, "group"),
		"empty group":            payload("GroepOnline/cloudflare", 1001, ""),
		"group whitespace":       payload("GroepOnline/cloudflare", 1001, "group "),
		"group non ascii":        payload("GroepOnline/cloudflare", 1001, "groep€"),
	} {
		if _, _, err := jobConcurrencyScriptKey(raw); !errors.Is(err, ErrBadInput) {
			t.Fatalf("%s err=%v, want ErrBadInput", name, err)
		}
	}
	legacyMissing, legacyMissingEnabled, err := jobConcurrencyScriptKey(missingID)
	if err != nil || !legacyMissingEnabled {
		t.Fatalf("legacy missing repository id key enabled=%v err=%v", legacyMissingEnabled, err)
	}
	legacyZero, legacyZeroEnabled, err := jobConcurrencyScriptKey(payload("GroepOnline/cloudflare", 0, "group"))
	if err != nil || !legacyZeroEnabled || legacyZero != legacyMissing {
		t.Fatalf("zero repository id does not preserve legacy occupancy key missing=%q zero=%q err=%v", legacyMissing, legacyZero, err)
	}
	for name, raw := range map[string]json.RawMessage{
		"missing repository id": missingID,
		"zero repository id":    payload("GroepOnline/cloudflare", 0, "group"),
	} {
		if _, _, err := jobConcurrencyScriptKeyForAdmission(raw); !errors.Is(err, ErrBadInput) {
			t.Fatalf("admission %s err=%v, want ErrBadInput", name, err)
		}
	}
	first, firstEnabled, err := jobConcurrencyScriptKey(payload("GroepOnline/cloudflare", 1001, "Deployment verifier CI-19"))
	if err != nil || !firstEnabled {
		t.Fatalf("valid key enabled=%v err=%v", firstEnabled, err)
	}
	renamed, renamedEnabled, err := jobConcurrencyScriptKey(payload("GroepOnline/renamed-cloudflare", 1001, "deployment verifier ci-19"))
	if err != nil || !renamedEnabled || first != renamed {
		t.Fatalf("same exact repository id keys first=%q renamed=%q enabled=%v/%v err=%v", first, renamed, firstEnabled, renamedEnabled, err)
	}
	contradictory, contradictoryEnabled, err := jobConcurrencyScriptKey(payload("GroepOnline/cloudflare", 2002, "deployment verifier ci-19"))
	if err != nil || !contradictoryEnabled || first == contradictory {
		t.Fatalf("different exact repository ids collide first=%q contradictory=%q enabled=%v/%v err=%v", first, contradictory, firstEnabled, contradictoryEnabled, err)
	}
}

func TestDecodeJobConcurrencyPendingBoundaries(t *testing.T) {
	if pending, err := decodeJobConcurrencyPending(""); err != nil || len(pending) != 0 {
		t.Fatalf("empty pending=%+v err=%v", pending, err)
	}
	pending, err := decodeJobConcurrencyPending(`[{"id":"job_a","since_ms":1},{"id":"job_b","since_ms":2}]`)
	if err != nil || len(pending) != 2 || pending[0].ID != "job_a" || pending[1].ID != "job_b" {
		t.Fatalf("valid pending=%+v err=%v", pending, err)
	}
	for name, raw := range map[string]string{
		"malformed json":  `[{`,
		"empty id":        `[{"id":"","since_ms":1}]`,
		"negative millis": `[{"id":"job_a","since_ms":-1}]`,
		"unsafe millis":   `[{"id":"job_a","since_ms":9007199254740992}]`,
		"duplicate id":    `[{"id":"job_a","since_ms":1},{"id":"job_a","since_ms":2}]`,
	} {
		if _, err := decodeJobConcurrencyPending(raw); !errors.Is(err, ErrConcurrencyConflict) {
			t.Fatalf("%s err=%v, want ErrConcurrencyConflict", name, err)
		}
	}
}

func TestValidateJobSupersedeMutationsBoundaries(t *testing.T) {
	id := "job_01ARZ3NDEKTSV4RRFFQ69G5FD0"
	supersededID := "job_01ARZ3NDEKTSV4RRFFQ69G5FD1"
	validPayload := fmt.Sprintf(`{"id":%q,"revision":2,"tenant_id":"t1","state":"cancelled"}`, supersededID)
	valid := JobSupersedeMutation{ID: supersededID, IfMatch: 1, TenantID: "t1", Payload: validPayload}
	if err := validateJobSupersedeMutations("t1", id, []JobSupersedeMutation{valid}); err != nil {
		t.Fatalf("valid mutation: %v", err)
	}
	for name, mutations := range map[string][]JobSupersedeMutation{
		"empty id":            {{ID: "", IfMatch: 1, TenantID: "t1", Payload: validPayload}},
		"admitted id":         {{ID: id, IfMatch: 1, TenantID: "t1", Payload: validPayload}},
		"tenant mismatch":     {{ID: supersededID, IfMatch: 1, TenantID: "other", Payload: validPayload}},
		"zero revision":       {{ID: supersededID, IfMatch: 0, TenantID: "t1", Payload: validPayload}},
		"overflow revision":   {{ID: supersededID, IfMatch: math.MaxInt64, TenantID: "t1", Payload: validPayload}},
		"empty payload":       {{ID: supersededID, IfMatch: 1, TenantID: "t1"}},
		"invalid payload":     {{ID: supersededID, IfMatch: 1, TenantID: "t1", Payload: `{`}},
		"payload id mismatch": {{ID: supersededID, IfMatch: 1, TenantID: "t1", Payload: fmt.Sprintf(`{"id":%q}`, id)}},
		"duplicate":           {valid, valid},
	} {
		if err := validateJobSupersedeMutations("t1", id, mutations); !errors.Is(err, ErrBadInput) {
			t.Fatalf("%s err=%v, want ErrBadInput", name, err)
		}
	}
	if err := validateJobSupersedeMutations("", id, []JobSupersedeMutation{valid}); !errors.Is(err, ErrBadInput) {
		t.Fatalf("empty tenant err=%v, want ErrBadInput", err)
	}
}

func EntityStoreCmdableForTest(ctx context.Context, s *EntityStore, key string) (redis.Cmdable, error) {
	return s.pin.Cmdable(ctx, key)
}

func TestPullRequestAdmissionBarrierScriptKeyBoundaries(t *testing.T) {
	noop := "{tenant:ctl-job}:pr-cancel:none"
	key, enabled, err := pullRequestAdmissionBarrierScriptKey(json.RawMessage(`{"id":"job_01ARZ3NDEKTSV4RRFFQ69G5FE1"}`))
	if err != nil || enabled || key != noop {
		t.Fatalf("non-pull key=%q enabled=%v err=%v, want noop", key, enabled, err)
	}
	if _, _, err := pullRequestAdmissionBarrierScriptKey(json.RawMessage(`{`)); !errors.Is(err, ErrBadInput) {
		t.Fatalf("malformed payload err=%v", err)
	}
	if _, _, err := pullRequestAdmissionBarrierScriptKey(json.RawMessage(`{"impact":{"repository_id":0,"source_event":{"event_type":"pull_request","pull_number":7}}}`)); !errors.Is(err, ErrBadInput) {
		t.Fatalf("missing repository identity err=%v", err)
	}
	key, enabled, err = pullRequestAdmissionBarrierScriptKey(json.RawMessage(`{"impact":{"repository_id":1001,"source_event":{"event_type":"pull_request","pull_number":7}}}`))
	if err != nil || !enabled || key == noop {
		t.Fatalf("pull key=%q enabled=%v err=%v, want exact barrier", key, enabled, err)
	}
	want, err := PullRequestAdmissionBarrierKey(1001, 7)
	if err != nil {
		t.Fatal(err)
	}
	if key != want {
		t.Fatalf("pull key=%q, want %q", key, want)
	}
}
