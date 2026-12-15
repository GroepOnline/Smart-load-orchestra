package redisstore_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore/redistest"
)

func TestNewStoreValidation(t *testing.T) {
	if _, err := redisstore.NewStore(nil, newTestClock()); err == nil {
		t.Fatal("nil pin accepted")
	}
	if _, err := redisstore.NewStore(redisstore.NewStandalonePin(newClient(t, "127.0.0.1:0")), nil); err == nil {
		t.Fatal("nil clock accepted")
	}
}

// fakeRedisErr satisfies the public redis.Error marker interface.
type fakeRedisErr string

func (e fakeRedisErr) Error() string { return string(e) }
func (e fakeRedisErr) RedisError()   {}

func TestTranslate(t *testing.T) {
	if redisstore.TranslateForTest(nil) != nil {
		t.Fatal("nil input")
	}
	errRaw := errors.New("connection refused")
	if got := redisstore.TranslateForTest(errRaw); got != errRaw {
		t.Fatalf("non-script error rewritten: %v", got)
	}
	scriptErr := error(fakeRedisErr("ERR_FENCE_MISMATCH token expired"))
	if !errors.Is(redisstore.TranslateForTest(scriptErr), redisstore.ErrFenceMismatch) {
		t.Fatal("fence mismatch not mapped")
	}
	unknown := error(fakeRedisErr("ERR_WHATEVER new code"))
	if errors.Is(redisstore.TranslateForTest(unknown), redisstore.ErrFenceMismatch) || !strings.Contains(redisstore.TranslateForTest(unknown).Error(), "ERR_WHATEVER") {
		t.Fatalf("unknown error not passed through: %v", redisstore.TranslateForTest(unknown))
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
		v, err := redisstore.EvalShaReloadForTest(ctx, conn, redisstore.ClaimAttempt, []string{"k"}, nil)
		if err != nil || v != int64(7) {
			t.Fatalf("v=%v err=%v", v, err)
		}
	})

	t.Run("load fails", func(t *testing.T) {
		bad := redis.NewStringCmd(ctx)
		bad.SetErr(errors.New("oom"))
		conn := &stubConn{evalSha: []*redis.Cmd{noscriptCmd(ctx)}, scriptLoad: bad}
		if _, err := redisstore.EvalShaReloadForTest(ctx, conn, redisstore.ClaimAttempt, []string{"k"}, nil); err == nil ||
			!strings.Contains(err.Error(), "reload") {
			t.Fatalf("err=%v", err)
		}
	})

	t.Run("still noscript", func(t *testing.T) {
		conn := &stubConn{evalSha: []*redis.Cmd{noscriptCmd(ctx), noscriptCmd(ctx)}}
		_, err := redisstore.EvalShaReloadForTest(ctx, conn, redisstore.ClaimAttempt, []string{"k"}, nil)
		if err == nil || !strings.Contains(err.Error(), "NOSCRIPT") {
			t.Fatalf("err=%v", err)
		}
	})

	t.Run("non-noscript error", func(t *testing.T) {
		bad := redis.NewCmd(ctx)
		bad.SetErr(fakeRedisErr("ERR_BUDGET_EXCEEDED"))
		conn := &stubConn{evalSha: []*redis.Cmd{bad}}
		_, err := redisstore.EvalShaReloadForTest(ctx, conn, redisstore.BudgetReserve, []string{"k"}, nil)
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
	_, err := redisstore.RunPinnedForTest(ctx, conn, redisstore.ClaimAttempt, []string{"k"}, nil, redisstore.Pin{Local: 1, Timeout: time.Second})
	if !errors.Is(err, redisstore.ErrDurabilityNotMet) {
		t.Fatalf("err=%v, want ErrDurabilityNotMet", err)
	}
}

func TestDecodeHelpers(t *testing.T) {
	if _, err := redisstore.Int64AtForTest("not-a-slice", 0); err == nil {
		t.Fatal("non-slice accepted")
	}
	if _, err := redisstore.Int64AtForTest([]interface{}{}, 0); err == nil {
		t.Fatal("empty slice accepted")
	}
	if _, err := redisstore.Int64AtForTest([]interface{}{1.5}, 0); err == nil {
		t.Fatal("float accepted")
	}
	if n, err := redisstore.Int64AtForTest([]interface{}{"42"}, 0); err != nil || n != 42 {
		t.Fatalf("string decode n=%d err=%v", n, err)
	}
	if _, err := redisstore.Int64AtForTest([]interface{}{"x"}, 0); err == nil {
		t.Fatal("bad string accepted")
	}
	if _, err := redisstore.Int64ReplyForTest(nil); err == nil {
		t.Fatal("nil accepted")
	}
	if n, err := redisstore.Int64ReplyForTest(int64(9)); err != nil || n != 9 {
		t.Fatalf("int reply n=%d err=%v", n, err)
	}
	if _, err := redisstore.Int64ReplyForTest("nan"); err == nil {
		t.Fatal("bad string accepted")
	}
}

func TestStoreBadReplies(t *testing.T) {
	env := newEnv(t, nil)
	ctx := context.Background()
	env.seedSystem(t, "p1", "s1", "online")
	env.seedAttempt(t, "p1", "a1", "offered", "cd")

	restore := env.fake.OverrideScript(redisstore.ClaimAttempt.SHA, func(*redistest.Server, []string, []string) (any, *redistest.ReplyError) {
		return "bogus", nil
	})
	defer restore()
	_, _, err := env.store.ClaimAttempt(ctx, "p1", "s1", "a1", time.Second, redisstore.Pin{})
	if err == nil || !strings.Contains(err.Error(), "malformed") {
		t.Fatalf("err=%v, want malformed", err)
	}
}
