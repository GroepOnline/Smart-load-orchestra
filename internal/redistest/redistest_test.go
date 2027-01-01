package redistest_test

import (
	"context"
	"crypto/sha1"
	"encoding/hex"
	"io"
	"math"
	"net"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/redistest"
)

func testSHA(name string) string {
	sum := sha1.Sum([]byte("redistest-unit:" + name))
	return hex.EncodeToString(sum[:])
}

func newTestClient(t *testing.T, addr string) *redis.Client {
	t.Helper()
	c := redis.NewClient(&redis.Options{Addr: addr, Protocol: 2, MaxRetries: -1})
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func TestHasMirrorAndFaultHooks(t *testing.T) {
	if !redistest.HasMirror("offer_attempt") || !redistest.HasMirror("control_event_reap") {
		t.Fatal("expected built-in core and control mirrors to be registered")
	}
	if redistest.HasMirror("nonexistent_script_name") {
		t.Fatal("unexpected mirror for nonexistent_script_name")
	}

	srv := redistest.NewServer(t,
		redistest.ScriptSpec{Name: "control_cred_handle_put", SHA: testSHA("control_cred_handle_put")},
		redistest.ScriptSpec{Name: "control_cred_handle_del", SHA: testSHA("control_cred_handle_del")},
	)
	client := newTestClient(t, srv.Addr)
	ctx := context.Background()

	// PTTL tracking via control_cred_handle_put and control_cred_handle_del.
	if err := client.EvalSha(ctx, testSHA("control_cred_handle_put"), []string{"{cred}:att1"}, "hdl1", "sealed", "45000").Err(); err != nil {
		t.Fatalf("control_cred_handle_put: %v", err)
	}
	srv.Mu.Lock()
	gotTTL := srv.PTTL["{cred}:att1"]
	srv.Mu.Unlock()
	if gotTTL != 45_000 {
		t.Fatalf("PTTL=%d, want 45000", gotTTL)
	}
	if err := client.EvalSha(ctx, testSHA("control_cred_handle_del"), []string{"{cred}:att1"}, "hdl1").Err(); err != nil {
		t.Fatalf("control_cred_handle_del: %v", err)
	}
	srv.Mu.Lock()
	_, ttlStillSet := srv.PTTL["{cred}:att1"]
	srv.Mu.Unlock()
	if ttlStillSet {
		t.Fatal("expected PTTL entry to be cleared when last handle deleted")
	}

	// CommandError hook.
	if err := client.Set(ctx, "{k}:1", "v1", 0).Err(); err != nil {
		t.Fatalf("SET: %v", err)
	}
	srv.Mu.Lock()
	srv.CommandError = func(args []string) *redistest.ReplyError {
		if strings.EqualFold(args[0], "GET") {
			return redistest.ErrReply("ERR injected-fault")
		}
		return nil
	}
	srv.Mu.Unlock()
	if err := client.Get(ctx, "{k}:1").Err(); err == nil || !strings.Contains(err.Error(), "injected-fault") {
		t.Fatalf("GET with CommandError=%v, want injected-fault", err)
	}
	srv.Mu.Lock()
	srv.CommandError = nil
	srv.Mu.Unlock()

	// OnConnCommand hook receives non-zero connection IDs.
	var sawConnID atomic.Int64
	srv.Mu.Lock()
	srv.OnConnCommand = func(connID int, args []string) {
		if strings.EqualFold(args[0], "PING") {
			sawConnID.Store(int64(connID))
		}
	}
	srv.Mu.Unlock()
	if err := client.Ping(ctx).Err(); err != nil {
		t.Fatalf("PING: %v", err)
	}
	if sawConnID.Load() <= 0 {
		t.Fatalf("OnConnCommand connID=%d, want > 0", sawConnID.Load())
	}

	// DropOnCommand closes the TCP connection without writing a reply.
	srv.Mu.Lock()
	srv.DropOnCommand = func(args []string) bool {
		return strings.EqualFold(args[0], "ECHO")
	}
	srv.Mu.Unlock()
	if err := client.Echo(ctx, "drop-me").Err(); err == nil {
		t.Fatal("expected connection drop error on ECHO")
	}
}

func TestEventJobIndexAndNegativeRetentionBounds(t *testing.T) {
	specs := []redistest.ScriptSpec{
		{Name: "control_entity_create_lifecycle", SHA: testSHA("control_entity_create_lifecycle")},
		{Name: "control_entity_remove", SHA: testSHA("control_entity_remove")},
		{Name: "control_event_reap", SHA: testSHA("control_event_reap")},
		{Name: "control_decision_trace_reap", SHA: testSHA("control_decision_trace_reap")},
		{Name: "control_webhook_dlq_reap", SHA: testSHA("control_webhook_dlq_reap")},
	}
	srv := redistest.NewServer(t, specs...)
	client := newTestClient(t, srv.Addr)
	ctx := context.Background()

	jobIdx := "{ev:events}:idx:job:job_1"
	entKey := "{ev:events}:ent:ev1"
	idxKey := "{ev:events}:idx"
	lifeKey := "{ev:events}:life:ev1"

	// Create entity with :idx:job: secondary index.
	if err := client.EvalSha(ctx, testSHA("control_entity_create_lifecycle"), []string{entKey, idxKey, lifeKey, jobIdx}, "1000", "ev1", `{"id":"ev1"}`).Err(); err != nil {
		t.Fatalf("create lifecycle with :idx:job:: %v", err)
	}
	srv.Mu.Lock()
	_, inJobIdx := srv.ZSets[jobIdx]["ev1"]
	srv.Mu.Unlock()
	if !inJobIdx {
		t.Fatal("expected ev1 to be indexed in :idx:job:")
	}

	// Invalid :idx:job: prefix must be rejected.
	if err := client.EvalSha(ctx, testSHA("control_entity_remove"), []string{entKey, idxKey, "{ev:events}:bad:job_1"}, "ev1", "1").Err(); err == nil || !strings.Contains(err.Error(), "ERR_BAD_INPUT") {
		t.Fatalf("remove with invalid :idx:job: err=%v, want ERR_BAD_INPUT", err)
	}

	// Remove entity clears :idx:job:.
	if err := client.EvalSha(ctx, testSHA("control_entity_remove"), []string{entKey, idxKey, jobIdx}, "ev1", "1").Err(); err != nil {
		t.Fatalf("remove with :idx:job:: %v", err)
	}
	srv.Mu.Lock()
	_, stillInJobIdx := srv.ZSets[jobIdx]["ev1"]
	srv.Mu.Unlock()
	if stillInJobIdx {
		t.Fatal("expected ev1 to be removed from :idx:job:")
	}

	// Negative retention bounds must be rejected with ERR_BAD_INPUT.
	err := client.EvalSha(ctx, testSHA("control_event_reap"),
		[]string{"{ev:events}:idx", "{ev:events}:idx:arrival", "{ev:events}:arrival:meta"},
		"1000", "-1", "10").Err()
	if err == nil || !strings.Contains(err.Error(), "ERR_BAD_INPUT") {
		t.Fatalf("control_event_reap negative maxAge err=%v, want ERR_BAD_INPUT", err)
	}
	err = client.EvalSha(ctx, testSHA("control_decision_trace_reap"),
		[]string{"{ev:traces}:idx"},
		"1000", "10", "10", "-5").Err()
	if err == nil || !strings.Contains(err.Error(), "ERR_BAD_INPUT") {
		t.Fatalf("control_decision_trace_reap negative minRet err=%v, want ERR_BAD_INPUT", err)
	}
	err = client.EvalSha(ctx, testSHA("control_webhook_dlq_reap"),
		[]string{"{dlq:wh}", "{dlq:wh}:idx", "{dlq:wh}:idx:ready"},
		"-1", "2026-01-01T00:00:00Z", "10").Err()
	if err == nil || !strings.Contains(err.Error(), "ERR_BAD_INPUT") {
		t.Fatalf("control_webhook_dlq_reap negative maxEntries err=%v, want ERR_BAD_INPUT", err)
	}
}

func TestMalformedRESPLengthsDoNotCrashServer(t *testing.T) {
	srv := redistest.NewServer(t)
	payloads := []string{
		"*-1\r\n",
		"*2000000\r\n",
		"*1\r\n$-1\r\n",
		"*1\r\n$-2\r\n",
		"*1\r\n$100000000\r\n",
	}
	for _, payload := range payloads {
		conn, err := net.Dial("tcp", srv.Addr)
		if err != nil {
			t.Fatalf("dial %q: %v", payload, err)
		}
		_, _ = io.WriteString(conn, payload)
		buf := make([]byte, 16)
		_, _ = conn.Read(buf)
		_ = conn.Close()
	}
	client := newTestClient(t, srv.Addr)
	if err := client.Ping(context.Background()).Err(); err != nil {
		t.Fatalf("server unhealthy after malformed RESP inputs: %v", err)
	}
}

func TestScanLargeCountAndMirrorBoundsValidation(t *testing.T) {
	specs := []redistest.ScriptSpec{
		{Name: "renew_lease", SHA: testSHA("renew_lease")},
		{Name: "reap_expired_leases", SHA: testSHA("reap_expired_leases")},
		{Name: "append_attempt_logs", SHA: testSHA("append_attempt_logs")},
		{Name: "control_idem_begin", SHA: testSHA("control_idem_begin")},
		{Name: "control_idem_commit", SHA: testSHA("control_idem_commit")},
		{Name: "control_entity_save_journal", SHA: testSHA("control_entity_save_journal")},
		{Name: "control_pr_admission_barrier_acquire", SHA: testSHA("control_pr_admission_barrier_acquire")},
		{Name: "control_pool_sync_sys", SHA: testSHA("control_pool_sync_sys")},
		{Name: "control_job_concurrency_activate_migration", SHA: testSHA("control_job_concurrency_activate_migration")},
	}
	srv := redistest.NewServer(t, specs...)
	client := newTestClient(t, srv.Addr)
	ctx := context.Background()

	// SCAN with cursor=1 and COUNT=MaxInt64 must not overflow or panic.
	for _, k := range []string{"{s}:a", "{s}:b", "{s}:c"} {
		if err := client.Set(ctx, k, "1", 0).Err(); err != nil {
			t.Fatalf("SET %s: %v", k, err)
		}
	}
	keys, next, err := client.Scan(ctx, 1, "{s}:*", math.MaxInt64).Result()
	if err != nil || next != 0 || len(keys) != 2 {
		t.Fatalf("SCAN(1, MaxInt64) = (%v, %d, %v), want 2 keys and cursor 0", keys, next, err)
	}

	maxStr := strconv.FormatInt(math.MaxInt64, 10)
	cases := []struct {
		name string
		keys []string
		args []any
	}{
		{"renew_lease", []string{"{p}:sys:s1"}, []any{"1000"}},
		{"append_attempt_logs", []string{"{p}:sys:s1"}, []any{"1000"}},
		{
			"append_attempt_logs",
			[]string{"{p}:sys:s1", "{p}:att:a1", "{p}:att:a1:logs"},
			[]any{"1000", "1", "s1", "a1", "0", maxStr, "100", "60000"},
		},
		{"control_idem_begin", []string{"{t}:idem:k1"}, []any{maxStr, "10", "h1", "r1", "p1"}},
		{"control_idem_commit", []string{"{t}:idem:k1"}, []any{maxStr, "10", "h1", "200", "e1", "{}"}},
		{
			"control_entity_save_journal",
			[]string{"{t}:ent:e1", "{t}:idx", "{t}:outbox:items", "{t}:outbox:pending", "{t}:outbox:expires", "{t}:outbox:meta"},
			[]any{maxStr, "e1", "1", `{"id":"e1"}`, "m1", `{"op":"save"}`, "10", ""},
		},
		{
			"control_pr_admission_barrier_acquire",
			[]string{"{t}:pr-cancel:1:2", "{t}:adm"},
			[]any{maxStr, "1", "2", "holder1", "10"},
		},
		{
			"control_pool_sync_sys",
			[]string{"{p}:sys:s1"},
			[]any{"online", "1", "4", "8192", "10000", "0", maxStr, "0", "0", "0"},
		},
		{
			"reap_expired_leases",
			[]string{"{pool:p1}:ctr", "{pool:p1}:leases", "{pool:p1}:budget_actions"},
			[]any{"1000", "4294967296"},
		},
		{
			"control_job_concurrency_activate_migration",
			[]string{"prefix:{tag}:conc-id-migration-complete", "prefix:{tag}:conc-id-activated"},
			nil,
		},
	}
	for _, tc := range cases {
		err := client.EvalSha(ctx, testSHA(tc.name), tc.keys, tc.args...).Err()
		if err == nil || !strings.Contains(err.Error(), "ERR_BAD_INPUT") {
			t.Fatalf("%s(%v, %v): err=%v, want ERR_BAD_INPUT", tc.name, tc.keys, tc.args, err)
		}
	}
}
