package redisstore

import (
	"context"
	"errors"
	"net"
	"os"
	"os/exec"
	"strconv"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

// TestRealValkey runs the embedded Lua against a real server when a binary is
// available (CHEF_TEST_VALKEY_BIN, then PATH). All mandated branch coverage
// lives in the fake tests; this run proves the Lua text itself is correct.
func TestRealValkey(t *testing.T) {
	bin := os.Getenv("CHEF_TEST_VALKEY_BIN")
	if bin == "" {
		for _, name := range []string{"valkey-server", "redis-server"} {
			if path, err := exec.LookPath(name); err == nil {
				bin = path
				break
			}
		}
	}
	if bin == "" {
		t.Skip("no valkey-server/redis-server binary available")
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()

	dir := t.TempDir()
	portStr := strconv.Itoa(port)
	cmd := exec.CommandContext(t.Context(), bin,
		"--port", portStr,
		"--bind", "127.0.0.1",
		"--save", "",
		"--appendonly", "yes",
		"--appendfsync", "always",
		"--dir", dir,
		"--daemonize", "no",
		"--enable-debug-command", "no",
		"--loglevel", "warning",
	)
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cmd.Process.Kill(); _ = cmd.Wait() })

	addr := "127.0.0.1:" + portStr
	client := redis.NewClient(&redis.Options{Addr: addr})
	t.Cleanup(func() { _ = client.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	for {
		if err := client.Ping(ctx).Err(); err == nil {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("valkey did not come up")
		case <-time.After(50 * time.Millisecond):
		}
	}

	clock := newTestClock()
	store, err := NewStore(NewStandalonePin(client), clock)
	if err != nil {
		t.Fatal(err)
	}

	sysKey, _ := PoolSystemKey("rv", "s1")
	attKey, _ := PoolAttemptKey("rv", "a1")
	budKey, _ := BudgetKey("rb")

	if err := client.HSet(ctx, sysKey, "status", "online").Err(); err != nil {
		t.Fatal(err)
	}
	if err := client.HSet(ctx, attKey, "state", "offered", "kind", "cd").Err(); err != nil {
		t.Fatal(err)
	}
	if err := client.HSet(ctx, budKey, "limit", 100).Err(); err != nil {
		t.Fatal(err)
	}

	fence, exp, err := store.ClaimAttempt(ctx, "rv", "s1", "a1", 20*time.Second,
		Pin{Local: 1, Timeout: 2 * time.Second})
	if err != nil {
		t.Fatalf("real claim: %v", err)
	}
	if fence != 1 || exp != clock.Now().UnixMilli()+20_000 {
		t.Fatalf("fence=%d exp=%d", fence, exp)
	}
	if _, err := store.RenewLease(ctx, "rv", "s1", "a1", fence, 45*time.Second, Pin{Local: 1, Timeout: 2 * time.Second}); err != nil {
		t.Fatalf("real renew: %v", err)
	}
	if _, err := store.RenewLease(ctx, "rv", "s1", "a1", fence+9, time.Second, Pin{}); !errors.Is(err, ErrFenceMismatch) {
		t.Fatalf("real stale renew: %v", err)
	}
	if err := store.CompleteAttempt(ctx, "rv", "s1", "a1", fence, OutcomeFailed, "boom", Pin{}); err != nil {
		t.Fatalf("real complete: %v", err)
	}
	if got := client.HGet(ctx, attKey, "state").Val(); got != "failed" {
		t.Fatalf("state=%q", got)
	}
	if got := client.HGet(ctx, sysKey, "err_streak").Val(); got != "1" {
		t.Fatalf("err_streak=%q", got)
	}

	// Live-dispatch offer path: an online system gets an offered attempt, a
	// duplicate offer is rejected, and an offline system refuses the offer.
	// Dedicated attempt ids keep the shared pool fixtures untouched.
	offerSysKey, _ := PoolSystemKey("rv", "s2")
	offerAttKey, _ := PoolAttemptKey("rv", "a4")
	if err := client.HSet(ctx, offerSysKey, "status", "online").Err(); err != nil {
		t.Fatal(err)
	}
	if err := store.OfferAttempt(ctx, "rv", "s2", "a4", "job_rv_1", domain.HandoffJITEphemeral, "container", 3, Pin{Local: 1, Timeout: 2 * time.Second}); err != nil {
		t.Fatalf("real offer: %v", err)
	}
	if got := client.HGet(ctx, offerAttKey, "state").Val(); got != "offered" {
		t.Fatalf("offer state=%q", got)
	}
	if err := store.OfferAttempt(ctx, "rv", "s2", "a4", "job_rv_1", domain.HandoffJITEphemeral, "container", 3, Pin{}); !errors.Is(err, ErrAttemptExists) {
		t.Fatalf("real duplicate offer err=%v, want ErrAttemptExists", err)
	}
	if err := client.HSet(ctx, offerSysKey, "status", "offline").Err(); err != nil {
		t.Fatal(err)
	}
	if err := store.OfferAttempt(ctx, "rv", "s2", "a5", "job_rv_2", domain.HandoffJITEphemeral, "container", 1, Pin{}); !errors.Is(err, ErrSystemNotOnline) {
		t.Fatalf("real offline offer err=%v, want ErrSystemNotOnline", err)
	}

	if _, _, err := store.BudgetReserve(ctx, "rb", "r1", 30, time.Minute, Pin{}); err != nil {
		t.Fatalf("real reserve: %v", err)
	}
	if _, _, err := store.BudgetSettle(ctx, "rb", "r1", 25, Pin{Local: 1, Timeout: 2 * time.Second}); err != nil {
		t.Fatalf("real settle: %v", err)
	}
	applied, spent, err := store.BudgetSettle(ctx, "rb", "r1", 25, Pin{})
	if err != nil || applied || spent != 25 {
		t.Fatalf("real idempotent settle applied=%v spent=%d err=%v", applied, spent, err)
	}

	// NOSCRIPT path on a real server after SCRIPT FLUSH.
	if err := client.ScriptFlush(ctx).Err(); err != nil {
		t.Fatal(err)
	}
	att2, _ := PoolAttemptKey("rv", "a2")
	if err := client.HSet(ctx, att2, "state", "offered", "kind", "cd").Err(); err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.ClaimAttempt(ctx, "rv", "s1", "a2", time.Second, Pin{}); err != nil {
		t.Fatalf("claim after real SCRIPT FLUSH: %v", err)
	}
	clock.Advance(time.Second)
	reaped, err := store.ReapExpiredLeases(ctx, "rv", 1, Pin{})
	if err != nil || len(reaped) != 1 || reaped[0] != "a2" {
		t.Fatalf("reap %v: %v", reaped, err)
	}

	// Lease re-check and key/ARGV shape checks in the real Lua text.
	att3, _ := PoolAttemptKey("rv", "a3")
	if err := client.HSet(ctx, att3, "state", "offered", "kind", "cd").Err(); err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.ClaimAttempt(ctx, "rv", "s1", "a3", time.Minute, Pin{}); err != nil {
		t.Fatalf("claim a3: %v", err)
	}
	ctr, sys, _, leases, err := poolKeys("rv", "s1", "a3")
	if err != nil {
		t.Fatal(err)
	}
	now := clock.Now().UnixMilli()
	live, err := store.pin.Run(ctx, ReapExpiredLeases, []string{ctr, leases, att3}, []any{now, "a3"}, Pin{})
	if items, ok := live.([]interface{}); err != nil || !ok || len(items) != 0 {
		t.Fatalf("reap of a live lease=%v err=%v, want none", live, err)
	}
	if got := client.HGet(ctx, att3, "state").Val(); got != "claimed" {
		t.Fatalf("live lease state=%q, want claimed", got)
	}
	if err := client.ZAdd(ctx, leases, redis.Z{Score: float64(now - 1), Member: "bad{1}"}).Err(); err != nil {
		t.Fatal(err)
	}
	if reaped, err := store.ReapExpiredLeases(ctx, "rv", 1, Pin{}); err != nil || len(reaped) != 0 {
		t.Fatalf("reap of an unaddressable member=%v err=%v, want none", reaped, err)
	}
	if err := client.ZScore(ctx, leases, "bad{1}").Err(); !errors.Is(err, redis.Nil) {
		t.Fatalf("unaddressable member still leased: %v", err)
	}
	if got := client.HGet(ctx, att3, "state").Val(); got != "claimed" {
		t.Fatalf("a3 state=%q after dropping an unaddressable member, want claimed", got)
	}
	for name, call := range map[string]struct {
		script *Script
		keys   []string
		args   []any
	}{
		"reap":     {ReapExpiredLeases, []string{ctr, leases, att3}, []any{now, "a9"}},
		"strays":   {ReapExpiredLeases, []string{ctr, leases, att3}, []any{now, "a3", "a9"}},
		"claim":    {ClaimAttempt, []string{ctr, sys, att3, leases}, []any{now, 1000, "s1", "a9"}},
		"renew":    {RenewLease, []string{sys, att3, leases}, []any{now, 1000, 1, "s9", "a3"}},
		"complete": {CompleteAttempt, []string{ctr, att3, leases, sys}, []any{now, 1, "s1", "a9", "failed", ""}},
	} {
		if _, err := store.pin.Run(ctx, call.script, call.keys, call.args, Pin{}); !errors.Is(err, ErrBadInput) {
			t.Fatalf("real %s shape mismatch err=%v, want ErrBadInput", name, err)
		}
	}

	for _, id := range []string{"r2", "r3"} {
		if _, _, err := store.BudgetReserve(ctx, "rb", id, 10, time.Second, Pin{}); err != nil {
			t.Fatal(err)
		}
	}
	if released, err := store.BudgetRelease(ctx, "rb", "r2", Pin{}); err != nil || !released {
		t.Fatalf("release %v: %v", released, err)
	}
	clock.Advance(time.Second)
	if count, err := store.ReapExpiredReservations(ctx, "rb", 1, Pin{}); err != nil || count != 1 {
		t.Fatalf("reap %d: %v", count, err)
	}

}
