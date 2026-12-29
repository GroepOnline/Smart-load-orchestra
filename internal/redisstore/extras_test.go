package redisstore

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

func TestNewStoreValidation(t *testing.T) {
	if _, err := NewStore(nil, newTestClock()); err == nil {
		t.Fatal("nil pin accepted")
	}
	if _, err := NewStore(NewStandalonePin(newClient(t, "127.0.0.1:0")), nil); err == nil {
		t.Fatal("nil clock accepted")
	}
}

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

func (s *stubConn) EvalSha(ctx context.Context, sha string, keys []string, args ...any) *redis.Cmd {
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

func (s *stubConn) Eval(ctx context.Context, script string, keys []string, args ...any) *redis.Cmd {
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
		v, err := evalShaReloadAttempt(ctx, conn, ClaimAttempt, []string{"k"}, nil, false)
		if err != nil || v != int64(7) {
			t.Fatalf("v=%v err=%v", v, err)
		}
	})

	t.Run("load fails", func(t *testing.T) {
		bad := redis.NewStringCmd(ctx)
		bad.SetErr(errors.New("oom"))
		conn := &stubConn{evalSha: []*redis.Cmd{noscriptCmd(ctx)}, scriptLoad: bad}
		if _, err := evalShaReloadAttempt(ctx, conn, ClaimAttempt, []string{"k"}, nil, false); err == nil ||
			!strings.Contains(err.Error(), "reload") {
			t.Fatalf("err=%v", err)
		}
	})

	t.Run("still noscript", func(t *testing.T) {
		conn := &stubConn{evalSha: []*redis.Cmd{noscriptCmd(ctx), noscriptCmd(ctx)}}
		_, err := evalShaReloadAttempt(ctx, conn, ClaimAttempt, []string{"k"}, nil, false)
		if err == nil || !strings.Contains(err.Error(), "NOSCRIPT") {
			t.Fatalf("err=%v", err)
		}
	})

	t.Run("non-noscript error", func(t *testing.T) {
		bad := redis.NewCmd(ctx)
		bad.SetErr(fakeRedisErr("ERR_BUDGET_EXCEEDED"))
		conn := &stubConn{evalSha: []*redis.Cmd{bad}}
		_, err := evalShaReloadAttempt(ctx, conn, BudgetReserve, []string{"k"}, nil, false)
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
	if _, err := int64At([]any{}, 0); err == nil {
		t.Fatal("empty slice accepted")
	}
	if _, err := int64At([]any{1.5}, 0); err == nil {
		t.Fatal("float accepted")
	}
	if n, err := int64At([]any{"42"}, 0); err != nil || n != 42 {
		t.Fatalf("string decode n=%d err=%v", n, err)
	}
	if _, err := int64At([]any{"x"}, 0); err == nil {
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

func TestStoreBadReplies(t *testing.T) {
	env := newEnv(t, nil)
	ctx := context.Background()
	env.seedSystem(t, "p1", "s1", "online")
	env.seedAttempt(t, "p1", "a1", "offered", "cd")

	env.fake.mu.Lock()
	orig := env.fake.scripts[ClaimAttempt.SHA]
	env.fake.scripts[ClaimAttempt.SHA] = func(*fakeServer, []string, []string) (any, *replyError) {
		return "bogus", nil
	}
	env.fake.mu.Unlock()
	_, _, err := env.claimWithTTL(ctx, "p1", "s1", "a1", time.Second, "", Pin{})
	if err == nil || !strings.Contains(err.Error(), "malformed") {
		t.Fatalf("err=%v, want malformed", err)
	}
	env.fake.mu.Lock()
	env.fake.scripts[ClaimAttempt.SHA] = orig
	env.fake.mu.Unlock()
}
