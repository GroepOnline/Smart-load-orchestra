package redisstore

import (
	"context"
	"errors"
	"net"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/redis/go-redis/v9/maintnotifications"
)

func TestClusterPinDisabledRetryAndBackoffPolicy(t *testing.T) {
	ctx := context.Background()
	srv := newFakeServer(t)

	var evals, scans atomic.Int32
	var mode atomic.Value
	mode.Store("TRYAGAIN slot migrating")

	srv.mu.Lock()
	srv.commandError = func(args []string) *replyError {
		switch strings.ToUpper(args[0]) {
		case "EVALSHA":
			evals.Add(1)
			return errReply(mode.Load().(string))
		case "SCAN":
			scans.Add(1)
			return errReply(mode.Load().(string))
		}
		return nil
	}
	srv.mu.Unlock()

	cluster := redis.NewClusterClient(&redis.ClusterOptions{
		Addrs:                    []string{srv.addr},
		MaxRedirects:             -1,
		MinRetryBackoff:          -1,
		MaxRetryBackoff:          -1,
		MaintNotificationsConfig: &maintnotifications.Config{Mode: maintnotifications.ModeDisabled},
		ClusterSlots: func(context.Context) ([]redis.ClusterSlot, error) {
			return []redis.ClusterSlot{{
				Start: 0, End: 16383,
				Nodes: []redis.ClusterNode{{ID: "n1", Addr: srv.addr}},
			}}, nil
		},
	})
	t.Cleanup(func() { _ = cluster.Close() })

	pin := NewClusterPin(cluster)
	if got := pin.maxRedirects(); got != 0 {
		t.Fatalf("maxRedirects()=%d for ClusterOptions{MaxRedirects:-1}, want 0", got)
	}
	for _, attempt := range []int{0, 1, 5} {
		if got := pin.retryBackoff(attempt); got != 0 {
			t.Fatalf("retryBackoff(%d)=%s for Min/MaxRetryBackoff:-1, want 0", attempt, got)
		}
	}

	key, _ := PoolCtrKey("p1")
	for _, tc := range []struct {
		name  string
		reply string
	}{
		{"MOVED", "MOVED 1234 " + srv.addr},
		{"ASK", "ASK 1234 " + srv.addr},
		{"READONLY", "READONLY You can't write against a read only replica."},
		{"TRYAGAIN", "TRYAGAIN slot migrating"},
	} {
		t.Run("Run "+tc.name, func(t *testing.T) {
			evals.Store(0)
			mode.Store(tc.reply)
			if _, err := pin.Run(ctx, ClaimAttempt, []string{key}, nil, Pin{}); err == nil {
				t.Fatalf("Run(%s) succeeded, want error with MaxRedirects:-1", tc.name)
			}
			if got := evals.Load(); got != 1 {
				t.Fatalf("Run(%s) executed %d attempts with MaxRedirects:-1, want 1", tc.name, got)
			}
		})
	}

	for _, tc := range []struct {
		name  string
		reply string
	}{
		{"MOVED", "MOVED 1234 " + srv.addr},
		{"READONLY", "READONLY You can't write against a read only replica."},
	} {
		t.Run("ScanSlot "+tc.name, func(t *testing.T) {
			scans.Store(0)
			mode.Store(tc.reply)
			if _, err := pin.ScanSlot(ctx, key, "*", 10); err == nil {
				t.Fatalf("ScanSlot(%s) succeeded, want error with MaxRedirects:-1", tc.name)
			}
			if got := scans.Load(); got != 1 {
				t.Fatalf("ScanSlot(%s) executed %d attempts with MaxRedirects:-1, want 1", tc.name, got)
			}
		})
	}
}

func TestClusterPinConfiguredBackoffSchedule(t *testing.T) {
	srv := newFakeServer(t)
	cluster := redis.NewClusterClient(&redis.ClusterOptions{
		Addrs:                    []string{srv.addr},
		MaxRedirects:             4,
		MinRetryBackoff:          15 * time.Millisecond,
		MaxRetryBackoff:          50 * time.Millisecond,
		MaintNotificationsConfig: &maintnotifications.Config{Mode: maintnotifications.ModeDisabled},
	})
	t.Cleanup(func() { _ = cluster.Close() })

	pin := NewClusterPin(cluster)
	if got := pin.maxRedirects(); got != 4 {
		t.Fatalf("maxRedirects()=%d, want 4", got)
	}
	want := []time.Duration{
		15 * time.Millisecond,
		30 * time.Millisecond,
		50 * time.Millisecond,
		50 * time.Millisecond,
	}
	for i, w := range want {
		if got := pin.retryBackoff(i); got != w {
			t.Fatalf("retryBackoff(%d)=%s, want %s", i, got, w)
		}
	}
}

// TestClusterPinReadonlySyncRefreshAgainstReachableStalePrimary verifies that
// ClusterPin.Run and ClusterPin.ScanSlot synchronously discover a promoted
// primary on READONLY even when the old primary stays reachable, backoff is
// disabled (-1 -> 0ms), and go-redis LazyReload has not updated MasterForKey.
func TestClusterPinReadonlySyncRefreshAgainstReachableStalePrimary(t *testing.T) {
	ctx := context.Background()
	oldSrv := newFakeServer(t)
	newSrv := newFakeServer(t)

	clock := newTestClock()
	seedEnv := &env{fake: newSrv, clock: clock}
	seedEnv.seedSystem(t, "p1", "s1", "online")
	seedEnv.seedAttempt(t, "p1", "a1", "offered", "cd")

	base, _ := TenantKey("ctl-job")
	concKey1 := base + ":conc:one"
	concKey2 := base + ":conc:two"
	newSrv.mu.Lock()
	newSrv.hash(concKey1)["holder"] = "job-1"
	newSrv.hash(concKey2)["holder"] = "job-2"
	newSrv.waitAOF = func(local, replicas int, _ int64) []int64 {
		return []int64{int64(local), int64(replicas)}
	}
	newSrv.mu.Unlock()

	var oldEvalHits, oldScanHits atomic.Int32
	oldSrv.mu.Lock()
	oldSrv.commandError = func(args []string) *replyError {
		switch strings.ToUpper(args[0]) {
		case "EVALSHA":
			oldEvalHits.Add(1)
			return errReply("READONLY You can't write against a read only replica.")
		case "SCAN":
			oldScanHits.Add(1)
			return errReply("READONLY You can't write against a read only replica.")
		}
		return nil
	}
	oldSrv.mu.Unlock()

	var currentAddr atomic.Value
	currentAddr.Store(oldSrv.addr)

	cluster := redis.NewClusterClient(&redis.ClusterOptions{
		Addrs:                      []string{oldSrv.addr, newSrv.addr},
		MaxRedirects:               2,
		MinRetryBackoff:            -1,
		MaxRetryBackoff:            -1,
		ClusterStateReloadInterval: time.Hour,
		MaintNotificationsConfig:   &maintnotifications.Config{Mode: maintnotifications.ModeDisabled},
		ClusterSlots: func(context.Context) ([]redis.ClusterSlot, error) {
			addr := currentAddr.Load().(string)
			return []redis.ClusterSlot{{
				Start: 0, End: 16383,
				Nodes: []redis.ClusterNode{{ID: "n-" + addr, Addr: addr}},
			}}, nil
		},
	})
	t.Cleanup(func() { _ = cluster.Close() })

	// Warm cluster state while oldSrv is still primary.
	key, _ := PoolCtrKey("p1")
	initialMaster, err := cluster.MasterForKey(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	if initialMaster.Options().Addr != oldSrv.addr {
		t.Fatalf("initial master=%s, want %s", initialMaster.Options().Addr, oldSrv.addr)
	}

	// Simulate failover: newSrv is promoted in ClusterSlots while oldSrv stays
	// reachable and returns READONLY. Because MinRetryBackoff is -1 (0ms),
	// synchronous slot discovery must immediately route the retry to newSrv.
	currentAddr.Store(newSrv.addr)

	pin := NewClusterPin(cluster)
	store, err := NewStore(pin, clock)
	if err != nil {
		t.Fatal(err)
	}
	runEnv := &env{fake: newSrv, store: store, clock: clock}
	fence, _, err := runEnv.claimWithTTL(ctx, "p1", "s1", "a1", time.Second, "", Pin{Local: 1, Timeout: time.Second})
	if err != nil {
		t.Fatalf("Run after READONLY failover: %v", err)
	}
	if fence != 1 {
		t.Fatalf("fence=%d, want 1", fence)
	}
	if hits := oldEvalHits.Load(); hits != 1 {
		t.Fatalf("old primary received %d EVALSHA attempts, want 1", hits)
	}

	// Reset cluster cache back to oldSrv to verify ScanSlot's synchronous refresh too.
	currentAddr.Store(oldSrv.addr)
	cluster2 := redis.NewClusterClient(&redis.ClusterOptions{
		Addrs:                      []string{oldSrv.addr, newSrv.addr},
		MaxRedirects:               2,
		MinRetryBackoff:            -1,
		MaxRetryBackoff:            -1,
		ClusterStateReloadInterval: time.Hour,
		MaintNotificationsConfig:   &maintnotifications.Config{Mode: maintnotifications.ModeDisabled},
		ClusterSlots: func(context.Context) ([]redis.ClusterSlot, error) {
			addr := currentAddr.Load().(string)
			return []redis.ClusterSlot{{
				Start: 0, End: 16383,
				Nodes: []redis.ClusterNode{{ID: "n-" + addr, Addr: addr}},
			}}, nil
		},
	})
	t.Cleanup(func() { _ = cluster2.Close() })
	if _, err := cluster2.MasterForKey(ctx, base); err != nil {
		t.Fatal(err)
	}
	currentAddr.Store(newSrv.addr)

	pin2 := NewClusterPin(cluster2)
	scanned, err := pin2.ScanSlot(ctx, base, base+":conc:*", 10)
	if err != nil {
		t.Fatalf("ScanSlot after READONLY failover: %v", err)
	}
	slices.Sort(scanned)
	if len(scanned) != 2 || scanned[0] != concKey1 || scanned[1] != concKey2 {
		t.Fatalf("ScanSlot=%v, want [%s %s]", scanned, concKey1, concKey2)
	}
	if hits := oldScanHits.Load(); hits != 1 {
		t.Fatalf("old primary received %d SCAN attempts, want 1", hits)
	}
}

func TestMasterAddrForShards(t *testing.T) {
	shards := []redis.ClusterShard{
		{
			Slots: []redis.SlotRange{{Start: 0, End: 5460}},
			Nodes: []redis.Node{
				{ID: "old", Endpoint: "10.0.0.1", Port: 7001, TLSPort: 17001, Role: "master", Health: "fail"},
				{ID: "new", Endpoint: "10.0.0.2", Port: 7002, TLSPort: 17002, Role: "master", Health: "online"},
				{ID: "rep", Endpoint: "10.0.0.3", Port: 7003, Role: "replica", Health: "online"},
			},
		},
		{
			Slots: []redis.SlotRange{{Start: 5461, End: 10922}},
			Nodes: []redis.Node{
				{ID: "ip-fallback", Endpoint: "?", IP: "2001:db8::1", Port: 6379, Role: "master", Health: "loading"},
			},
		},
		{
			Slots: []redis.SlotRange{{Start: 10923, End: 16383}},
			Nodes: []redis.Node{
				{ID: "host-fallback", Hostname: "valkey-3.internal", Port: 6379, Role: "master", Health: ""},
			},
		},
	}

	if got := masterAddrForShards(shards, 100, false); got != "10.0.0.2:7002" {
		t.Fatalf("slot 100 plain=%q, want 10.0.0.2:7002", got)
	}
	if got := masterAddrForShards(shards, 100, true); got != "10.0.0.2:17002" {
		t.Fatalf("slot 100 tls=%q, want 10.0.0.2:17002", got)
	}
	if got := masterAddrForShards(shards, 6000, false); got != "[2001:db8::1]:6379" {
		t.Fatalf("slot 6000 ipv6 fallback=%q, want [2001:db8::1]:6379", got)
	}
	if got := masterAddrForShards(shards, 12000, false); got != "valkey-3.internal:6379" {
		t.Fatalf("slot 12000 hostname fallback=%q, want valkey-3.internal:6379", got)
	}
	if got := masterAddrForShards(shards, 20000, false); got != "" {
		t.Fatalf("out-of-range slot=%q, want empty", got)
	}
	if got := shardNodeAddr(redis.Node{Endpoint: "?", Port: 6379}, false); got != "" {
		t.Fatalf("unknown endpoint=%q, want empty", got)
	}
	if got := shardNodeAddr(redis.Node{Endpoint: "10.0.0.1", Port: 0}, false); got != "" {
		t.Fatalf("zero port=%q, want empty", got)
	}
}

func TestClusterErrorClassificationDialTimeout(t *testing.T) {
	dialTimeout := &net.OpError{Op: "dial", Net: "tcp", Err: context.DeadlineExceeded}
	if !isRetryableClusterError(dialTimeout) {
		t.Fatal("isRetryableClusterError(dial timeout)=false, want true")
	}
	if !isClusterReloadError(dialTimeout) {
		t.Fatal("isClusterReloadError(dial timeout)=false, want true")
	}

	readTimeout := &net.OpError{Op: "read", Net: "tcp", Err: context.DeadlineExceeded}
	if isRetryableClusterError(readTimeout) {
		t.Fatal("isRetryableClusterError(read timeout)=true, want false (non-idempotent write safety)")
	}
	if !isClusterReloadError(readTimeout) {
		t.Fatal("isClusterReloadError(read timeout)=false, want true")
	}

	dialCanceled := &net.OpError{Op: "dial", Net: "tcp", Err: context.Canceled}
	if isRetryableClusterError(dialCanceled) || isClusterReloadError(dialCanceled) {
		t.Fatal("dial context.Canceled must not retry or reload")
	}
	if isRetryableClusterError(context.DeadlineExceeded) || isClusterReloadError(context.DeadlineExceeded) {
		t.Fatal("bare context.DeadlineExceeded must not retry or reload")
	}
}

// TestClusterPinDialTimeoutBlackholedPrimary verifies that a per-dial
// *net.OpError{Op:"dial", Err:context.DeadlineExceeded} against a dead or
// blackholed primary reloads topology and retries while the caller context is
// alive (for both Run and ScanSlot), whereas a genuinely expired caller context
// stops retrying immediately.
func TestClusterPinDialTimeoutBlackholedPrimary(t *testing.T) {
	ctx := context.Background()
	healthySrv := newFakeServer(t)

	clock := newTestClock()
	seedEnv := &env{fake: healthySrv, clock: clock}
	seedEnv.seedSystem(t, "p1", "s1", "online")
	seedEnv.seedAttempt(t, "p1", "a1", "offered", "cd")

	base, _ := TenantKey("ctl-dial")
	concKey := base + ":conc:one"
	healthySrv.mu.Lock()
	healthySrv.hash(concKey)["holder"] = "job-1"
	healthySrv.waitAOF = func(local, replicas int, _ int64) []int64 {
		return []int64{int64(local), int64(replicas)}
	}
	healthySrv.mu.Unlock()

	const blackholedAddr = "192.0.2.1:6379"
	newBlackholedClient := func(t *testing.T, dialFn func(context.Context, string, string) (net.Conn, error)) *redis.Client {
		t.Helper()
		c := redis.NewClient(&redis.Options{
			Addr:                     blackholedAddr,
			MaxRetries:               -1,
			DialerRetries:            1,
			Dialer:                   dialFn,
			MaintNotificationsConfig: &maintnotifications.Config{Mode: maintnotifications.ModeDisabled},
		})
		t.Cleanup(func() { _ = c.Close() })
		return c
	}

	t.Run("Run recovers from dial timeout with live caller context", func(t *testing.T) {
		var dialAttempts, reloads atomic.Int32
		deadClient := newBlackholedClient(t, func(context.Context, string, string) (net.Conn, error) {
			dialAttempts.Add(1)
			return nil, &net.OpError{Op: "dial", Net: "tcp", Err: context.DeadlineExceeded}
		})
		healthyClient := newClient(t, healthySrv.addr)
		resolver := &switchableResolver{master: deadClient}
		pin := &ClusterPin{
			resolver: resolver,
			reload: func(context.Context) {
				reloads.Add(1)
				resolver.setMaster(healthyClient)
			},
			maxRedirectCap: 2,
			backoff:        func(int) time.Duration { return time.Millisecond },
		}
		store, err := NewStore(pin, clock)
		if err != nil {
			t.Fatal(err)
		}
		runEnv := &env{fake: healthySrv, store: store, clock: clock}
		fence, _, err := runEnv.claimWithTTL(ctx, "p1", "s1", "a1", time.Second, "", Pin{Local: 1, Timeout: time.Second})
		if err != nil {
			t.Fatalf("Run after dial timeout: %v", err)
		}
		if fence != 1 {
			t.Fatalf("fence=%d, want 1", fence)
		}
		if got := dialAttempts.Load(); got != 1 {
			t.Fatalf("dead primary dial attempts=%d, want 1", got)
		}
		if got := reloads.Load(); got != 1 {
			t.Fatalf("reloads=%d, want 1", got)
		}
	})

	t.Run("ScanSlot recovers from dial timeout with live caller context", func(t *testing.T) {
		var dialAttempts, reloads atomic.Int32
		deadClient := newBlackholedClient(t, func(context.Context, string, string) (net.Conn, error) {
			dialAttempts.Add(1)
			return nil, &net.OpError{Op: "dial", Net: "tcp", Err: context.DeadlineExceeded}
		})
		healthyClient := newClient(t, healthySrv.addr)
		resolver := &switchableResolver{master: deadClient}
		pin := &ClusterPin{
			resolver: resolver,
			reload: func(context.Context) {
				reloads.Add(1)
				resolver.setMaster(healthyClient)
			},
			maxRedirectCap: 2,
			backoff:        func(int) time.Duration { return time.Millisecond },
		}
		got, err := pin.ScanSlot(ctx, base, base+":conc:*", 10)
		if err != nil {
			t.Fatalf("ScanSlot after dial timeout: %v", err)
		}
		if len(got) != 1 || got[0] != concKey {
			t.Fatalf("ScanSlot=%v, want [%s]", got, concKey)
		}
		if got := dialAttempts.Load(); got != 1 {
			t.Fatalf("dead primary dial attempts=%d, want 1", got)
		}
		if got := reloads.Load(); got != 1 {
			t.Fatalf("reloads=%d, want 1", got)
		}
	})

	t.Run("Run and ScanSlot stop retrying when caller context expires", func(t *testing.T) {
		var runDials, runReloads atomic.Int32
		expRunCtx, cancelRun := context.WithTimeout(ctx, 5*time.Millisecond)
		defer cancelRun()
		runDeadClient := newBlackholedClient(t, func(dialCtx context.Context, _, _ string) (net.Conn, error) {
			runDials.Add(1)
			<-dialCtx.Done()
			return nil, &net.OpError{Op: "dial", Net: "tcp", Err: dialCtx.Err()}
		})
		runPin := &ClusterPin{
			resolver:       &switchableResolver{master: runDeadClient},
			reload:         func(context.Context) { runReloads.Add(1) },
			maxRedirectCap: 3,
			backoff:        func(int) time.Duration { return time.Millisecond },
		}
		key, _ := PoolCtrKey("p1")
		if _, err := runPin.Run(expRunCtx, ClaimAttempt, []string{key}, nil, Pin{}); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Run expired ctx err=%v, want context.DeadlineExceeded", err)
		}
		if got := runDials.Load(); got != 1 {
			t.Fatalf("Run expired ctx dial attempts=%d, want 1", got)
		}
		if got := runReloads.Load(); got != 0 {
			t.Fatalf("Run expired ctx reloads=%d, want 0", got)
		}

		var scanDials, scanReloads atomic.Int32
		expScanCtx, cancelScan := context.WithTimeout(ctx, 5*time.Millisecond)
		defer cancelScan()
		scanDeadClient := newBlackholedClient(t, func(dialCtx context.Context, _, _ string) (net.Conn, error) {
			scanDials.Add(1)
			<-dialCtx.Done()
			return nil, &net.OpError{Op: "dial", Net: "tcp", Err: dialCtx.Err()}
		})
		scanPin := &ClusterPin{
			resolver:       &switchableResolver{master: scanDeadClient},
			reload:         func(context.Context) { scanReloads.Add(1) },
			maxRedirectCap: 3,
			backoff:        func(int) time.Duration { return time.Millisecond },
		}
		if _, err := scanPin.ScanSlot(expScanCtx, base, base+":conc:*", 10); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("ScanSlot expired ctx err=%v, want context.DeadlineExceeded", err)
		}
		if got := scanDials.Load(); got != 1 {
			t.Fatalf("ScanSlot expired ctx dial attempts=%d, want 1", got)
		}
		if got := scanReloads.Load(); got != 0 {
			t.Fatalf("ScanSlot expired ctx reloads=%d, want 0", got)
		}
	})
}
