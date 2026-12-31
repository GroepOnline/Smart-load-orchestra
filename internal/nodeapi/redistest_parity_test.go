package nodeapi

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redistest"
)

func TestRedistestDriftRegressionParity(t *testing.T) {
	srv := newFakeServer(t)
	client := redis.NewClient(&redis.Options{Addr: srv.Addr, Protocol: 2, MaxRetries: -1})
	t.Cleanup(func() { _ = client.Close() })
	ctx := context.Background()

	// 1. :idx:job: validation & updates on create/remove (previously missing in nodeapi fake).
	jobIdx := "{ev:events}:idx:job:job_1"
	createKeys := []string{"{ev:events}:ent:e1", "{ev:events}:idx", "{ev:events}:life:e1", jobIdx}
	if err := client.EvalSha(ctx, redisstore.MustControlScript("control_entity_create_lifecycle").SHA, createKeys, "1000", "e1", `{"id":"e1"}`).Err(); err != nil {
		t.Fatalf("create lifecycle: %v", err)
	}
	srv.Mu.Lock()
	_, indexed := srv.ZSets[jobIdx]["e1"]
	srv.Mu.Unlock()
	if !indexed {
		t.Fatal("expected e1 in :idx:job:")
	}
	removeKeys := []string{"{ev:events}:ent:e1", "{ev:events}:idx", jobIdx}
	if err := client.EvalSha(ctx, redisstore.MustControlScript("control_entity_remove").SHA, removeKeys, "e1", "1").Err(); err != nil {
		t.Fatalf("remove lifecycle: %v", err)
	}
	srv.Mu.Lock()
	_, remaining := srv.ZSets[jobIdx]["e1"]
	srv.Mu.Unlock()
	if remaining {
		t.Fatal("expected e1 removed from :idx:job:")
	}

	// 2. Non-negative retention bounds across all 3 retention scripts (previously missing in nodeapi fake).
	if err := client.EvalSha(ctx, redisstore.MustControlScript("control_event_reap").SHA,
		[]string{"{ev:events}:idx", "{ev:events}:idx:arrival", "{ev:events}:arrival:meta"},
		"1000", "-1", "10").Err(); err == nil || !strings.Contains(err.Error(), "ERR_BAD_INPUT") {
		t.Fatalf("event reap err=%v, want ERR_BAD_INPUT", err)
	}
	if err := client.EvalSha(ctx, redisstore.MustControlScript("control_decision_trace_reap").SHA,
		[]string{"{ev:traces}:idx"},
		"1000", "10", "-1", "0").Err(); err == nil || !strings.Contains(err.Error(), "ERR_BAD_INPUT") {
		t.Fatalf("trace reap err=%v, want ERR_BAD_INPUT", err)
	}
	if err := client.EvalSha(ctx, redisstore.MustControlScript("control_webhook_dlq_reap").SHA,
		[]string{"{dlq:wh}", "{dlq:wh}:idx", "{dlq:wh}:idx:ready"},
		"-1", "2026-01-01T00:00:00Z", "10").Err(); err == nil || !strings.Contains(err.Error(), "ERR_BAD_INPUT") {
		t.Fatalf("dlq reap err=%v, want ERR_BAD_INPUT", err)
	}

	// 3. PTTL, CommandError, OnConnCommand, DropOnCommand hooks (previously missing in nodeapi fake).
	if err := client.EvalSha(ctx, redisstore.MustControlScript("control_cred_handle_put").SHA, []string{"{cred}:a1"}, "h1", "sealed", "12345").Err(); err != nil {
		t.Fatalf("cred handle put: %v", err)
	}
	srv.Mu.Lock()
	gotTTL := srv.PTTL["{cred}:a1"]
	srv.Mu.Unlock()
	if gotTTL != 12345 {
		t.Fatalf("PTTL=%d, want 12345", gotTTL)
	}
	var connID atomic.Int64
	srv.Mu.Lock()
	srv.OnConnCommand = func(id int, args []string) {
		if strings.EqualFold(args[0], "PING") {
			connID.Store(int64(id))
		}
	}
	srv.CommandError = func(args []string) *redistest.ReplyError {
		if strings.EqualFold(args[0], "GET") {
			return errReply("ERR fault-get")
		}
		return nil
	}
	srv.DropOnCommand = func(args []string) bool {
		return strings.EqualFold(args[0], "ECHO")
	}
	srv.Mu.Unlock()
	if err := client.Ping(ctx).Err(); err != nil || connID.Load() <= 0 {
		t.Fatalf("PING err=%v connID=%d", err, connID.Load())
	}
	if err := client.Get(ctx, "{p}:k").Err(); err == nil || !strings.Contains(err.Error(), "fault-get") {
		t.Fatalf("GET err=%v, want fault-get", err)
	}
	if err := client.Echo(ctx, "bye").Err(); err == nil {
		t.Fatal("expected DropOnCommand error on ECHO")
	}
}
