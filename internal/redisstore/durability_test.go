package redisstore

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

func TestStandalonePinNOSCRIPTReload(t *testing.T) {
	env := newEnv(t, nil)
	ctx := context.Background()
	env.seedSystem(t, "p1", "s1", "online")
	env.seedAttempt(t, "p1", "a1", "offered", "cd")

	if _, _, err := env.claimWithTTL(ctx, "p1", "s1", "a1", time.Second, "", Pin{}); err != nil {
		t.Fatal(err)
	}
	env.fake.Mu.Lock()
	before := env.fake.Loads[ClaimAttempt.SHA]
	env.fake.Mu.Unlock()

	// SCRIPT FLUSH wipes the script cache; the pin must reload and retry once.
	client := newClient(t, env.fake.Addr)
	if err := client.ScriptFlush(ctx).Err(); err != nil {
		t.Fatal(err)
	}
	env.seedAttempt(t, "p1", "a2", "offered", "cd")
	if _, _, err := env.claimWithTTL(ctx, "p1", "s1", "a2", time.Second, "", Pin{}); err != nil {
		t.Fatalf("claim after flush: %v", err)
	}
	env.fake.Mu.Lock()
	after := env.fake.Loads[ClaimAttempt.SHA]
	env.fake.Mu.Unlock()
	if after != before+1 {
		t.Fatalf("script loads=%d, want %d (one reload)", after, before+1)
	}
}

func TestStandalonePinNOSCRIPTPropagates(t *testing.T) {
	env := newEnv(t, nil)
	ctx := context.Background()
	env.seedSystem(t, "p1", "s1", "online")
	env.seedAttempt(t, "p1", "a1", "offered", "cd")

	env.fake.Mu.Lock()
	env.fake.DropLoads = true
	for sha := range env.fake.Scripts {
		delete(env.fake.Scripts, sha)
	}
	env.fake.Mu.Unlock()

	_, _, err := env.claimWithTTL(ctx, "p1", "s1", "a1", time.Second, "", Pin{})
	if err == nil || !strings.Contains(err.Error(), "NOSCRIPT") {
		t.Fatalf("err=%v, want NOSCRIPT", err)
	}
}

func TestStandalonePinWaitAOF(t *testing.T) {
	env := newEnv(t, nil)
	ctx := context.Background()
	env.seedSystem(t, "p1", "s1", "online")
	env.seedAttempt(t, "p1", "a1", "offered", "cd")

	t.Run("acked", func(t *testing.T) {
		env.fake.Mu.Lock()
		env.fake.WaitAOF = func(local, replicas int, timeout int64) []int64 {
			return []int64{int64(local), int64(replicas)}
		}
		env.fake.Mu.Unlock()
		_, _, err := env.claimWithTTL(ctx, "p1", "s1", "a1", time.Second, "",
			Pin{Local: 1, Replicas: 0, Timeout: time.Second})
		if err != nil {
			t.Fatal(err)
		}
	})

	t.Run("shortfall", func(t *testing.T) {
		env.fake.Mu.Lock()
		env.fake.WaitAOF = func(_, _ int, _ int64) []int64 { return []int64{0, 0} }
		env.fake.Mu.Unlock()
		env.seedAttempt(t, "p1", "a2", "offered", "cd")
		_, _, err := env.claimWithTTL(ctx, "p1", "s1", "a2", time.Second, "",
			Pin{Local: 1, Timeout: time.Second})
		if !errors.Is(err, ErrDurabilityNotMet) {
			t.Fatalf("err=%v, want ErrDurabilityNotMet", err)
		}
	})

	t.Run("error", func(t *testing.T) {
		env.fake.Mu.Lock()
		env.fake.FailWaitAOF = true
		env.fake.WaitAOF = nil
		env.fake.Mu.Unlock()
		env.seedAttempt(t, "p1", "a3", "offered", "cd")
		_, _, err := env.claimWithTTL(ctx, "p1", "s1", "a3", time.Second, "",
			Pin{Local: 1, Timeout: time.Second})
		if err == nil || !strings.Contains(err.Error(), "WAITAOF") {
			t.Fatalf("err=%v, want WAITAOF failure", err)
		}
	})
}

func TestPinValidation(t *testing.T) {
	env := newEnv(t, nil)
	ctx := context.Background()
	for _, pin := range []Pin{
		{Local: -1, Timeout: time.Second},
		{Replicas: -1, Timeout: time.Second},
		{Local: 1},
		{Replicas: 2},
	} {
		_, _, err := env.claimWithTTL(ctx, "p1", "s1", "a1", time.Second, "", pin)
		if !errors.Is(err, ErrPinConfig) {
			t.Fatalf("pin=%+v err=%v, want ErrPinConfig", pin, err)
		}
	}
}

// WAITAOF numlocal above 1 can never be acknowledged, so such a pin must be
// rejected before the script mutates anything on the server.
func TestPinRejectsUnmeetableLocalBeforeWrite(t *testing.T) {
	ctx := context.Background()
	pin := Pin{Local: 2, Timeout: time.Second}

	t.Run("standalone", func(t *testing.T) {
		env := newEnv(t, nil)
		env.seedSystem(t, "p1", "s1", "online")
		env.seedAttempt(t, "p1", "a1", "offered", "cd")
		writes := 0
		env.fake.Mu.Lock()
		env.fake.OnCommand = func(args []string) {
			switch strings.ToUpper(args[0]) {
			case "EVALSHA", "EVAL", "WAITAOF":
				writes++
			}
		}
		env.fake.Mu.Unlock()
		_, _, err := env.claimWithTTL(ctx, "p1", "s1", "a1", time.Second, "", pin)
		if !errors.Is(err, ErrPinConfig) {
			t.Fatalf("err=%v, want ErrPinConfig", err)
		}
		env.fake.Mu.Lock()
		n := writes
		env.fake.Mu.Unlock()
		if n != 0 {
			t.Fatalf("%d script/WAITAOF commands reached the server", n)
		}
		if state, _ := env.attemptField(t, "p1", "a1", "state"); state != "offered" {
			t.Fatalf("state=%q, want offered", state)
		}
	})

	t.Run("cluster", func(t *testing.T) {
		r := &countingResolver{}
		key, _ := PoolCtrKey("p1")
		if _, err := (&ClusterPin{resolver: r}).Run(ctx, ClaimAttempt, []string{key}, nil, pin); !errors.Is(err, ErrPinConfig) {
			t.Fatalf("err=%v, want ErrPinConfig", err)
		}
		if r.calls != 0 {
			t.Fatalf("MasterForKey called %d times before pin validation", r.calls)
		}
	})
}

func TestClusterPin(t *testing.T) {
	f := newFakeServer(t)
	ctx := context.Background()
	cluster := redis.NewClusterClient(&redis.ClusterOptions{
		Addrs: []string{f.Addr},
		ClusterSlots: func(context.Context) ([]redis.ClusterSlot, error) {
			return []redis.ClusterSlot{{
				Start: 0, End: 16383,
				Nodes: []redis.ClusterNode{{ID: "n1", Addr: f.Addr}},
			}}, nil
		},
	})
	t.Cleanup(func() { _ = cluster.Close() })

	clock := newTestClock()
	store, err := NewStore(NewClusterPin(cluster), clock)
	if err != nil {
		t.Fatal(err)
	}
	env := &env{fake: f, store: store, clock: clock}
	env.seedSystem(t, "p1", "s1", "online")
	env.seedAttempt(t, "p1", "a1", "offered", "cd")

	fence, _, err := env.claimWithTTL(ctx, "p1", "s1", "a1", time.Second, "", Pin{Local: 1, Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	if fence != 1 {
		t.Fatalf("fence=%d, want 1", fence)
	}
}

func TestClusterPinResolverError(t *testing.T) {
	pin := &ClusterPin{resolver: stubResolver{err: errors.New("no slots")}}
	_, err := pin.Run(context.Background(), ClaimAttempt, []string{"{p}:k"}, nil, Pin{})
	if err == nil || !strings.Contains(err.Error(), "resolve master") {
		t.Fatalf("err=%v", err)
	}
}

func TestPinsRejectMixedSlots(t *testing.T) {
	ctx := context.Background()
	a, _ := PoolCtrKey("p1")
	b, _ := PoolCtrKey("p2")
	if SameSlot(a, b) {
		t.Fatal("fixture keys share a slot")
	}

	t.Run("standalone", func(t *testing.T) {
		env := newEnv(t, nil)
		evals := 0
		env.fake.Mu.Lock()
		env.fake.OnCommand = func(args []string) {
			if strings.EqualFold(args[0], "EVALSHA") || strings.EqualFold(args[0], "EVAL") {
				evals++
			}
		}
		env.fake.Mu.Unlock()
		_, err := env.store.pin.Run(ctx, ReapExpiredLeases, []string{a, b}, []any{int64(1)}, Pin{})
		if !errors.Is(err, ErrKey) {
			t.Fatalf("err=%v, want ErrKey", err)
		}
		env.fake.Mu.Lock()
		defer env.fake.Mu.Unlock()
		if evals != 0 {
			t.Fatalf("script reached the server %d times", evals)
		}
	})

	t.Run("cluster", func(t *testing.T) {
		r := &countingResolver{}
		pin := &ClusterPin{resolver: r}
		_, err := pin.Run(ctx, ClaimAttempt, []string{a, b}, nil, Pin{})
		if !errors.Is(err, ErrKey) {
			t.Fatalf("err=%v, want ErrKey", err)
		}
		if r.calls != 0 {
			t.Fatalf("MasterForKey called %d times before slot preflight", r.calls)
		}
	})
}

func TestRangeByScoreContracts(t *testing.T) {
	ctx := context.Background()
	env := newEnv(t, nil)
	leases, _ := PoolLeasesKey("p1")
	if _, err := env.store.pin.RangeByScore(ctx, leases, 1, 0); !errors.Is(err, ErrBadInput) {
		t.Fatalf("standalone limit 0 err=%v", err)
	}
	pin := &ClusterPin{resolver: stubResolver{err: errors.New("no slots")}}
	if _, err := pin.RangeByScore(ctx, leases, 1, 1); err == nil || !strings.Contains(err.Error(), "resolve master") {
		t.Fatalf("cluster resolver err=%v", err)
	}
	env.fake.Mu.Lock()
	env.fake.ZSet(leases)["a"] = 5
	env.fake.ZSet(leases)["b"] = 7
	env.fake.ZSet(leases)["c"] = 9
	env.fake.Mu.Unlock()
	got, err := env.store.pin.RangeByScore(ctx, leases, 8, 1)
	if err != nil || len(got) != 1 || got[0] != "a" {
		t.Fatalf("range=%v err=%v, want [a]", got, err)
	}
	got, err = env.store.pin.RangeByScore(ctx, leases, 8, 10)
	if err != nil || len(got) != 2 || got[1] != "b" {
		t.Fatalf("range=%v err=%v, want [a b]", got, err)
	}
}

type countingResolver struct{ calls int }

func (r *countingResolver) MasterForKey(context.Context, string) (*redis.Client, error) {
	r.calls++
	return nil, errors.New("unexpected resolve")
}

type stubResolver struct{ err error }

func (r stubResolver) MasterForKey(context.Context, string) (*redis.Client, error) {
	return nil, r.err
}

func TestPinNoKeys(t *testing.T) {
	env := newEnv(t, nil)
	_, err := env.store.pin.Run(context.Background(), ClaimAttempt, nil, nil, Pin{})
	if !errors.Is(err, ErrPinConfig) {
		t.Fatalf("err=%v, want ErrPinConfig", err)
	}
}

type switchableResolver struct {
	mu     sync.Mutex
	master *redis.Client
	err    error
	calls  int
}

func (r *switchableResolver) MasterForKey(context.Context, string) (*redis.Client, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls++
	if r.err != nil {
		return nil, r.err
	}
	return r.master, nil
}

func (r *switchableResolver) setMaster(c *redis.Client) {
	r.mu.Lock()
	r.master = c
	r.err = nil
	r.mu.Unlock()
}

func newSingleSlotCluster(t *testing.T, addr *atomic.Value) *redis.ClusterClient {
	t.Helper()
	cluster := redis.NewClusterClient(&redis.ClusterOptions{
		Addrs:        []string{addr.Load().(string)},
		MaxRedirects: 3,
		ClusterSlots: func(context.Context) ([]redis.ClusterSlot, error) {
			current := addr.Load().(string)
			return []redis.ClusterSlot{{
				Start: 0, End: 16383,
				Nodes: []redis.ClusterNode{{ID: "n-" + current, Addr: current}},
			}}, nil
		},
	})
	t.Cleanup(func() { _ = cluster.Close() })
	return cluster
}

func TestClusterPinRunRecoversFromMOVED(t *testing.T) {
	ctx := context.Background()
	oldSrv := newFakeServer(t)
	newSrv := newFakeServer(t)

	clock := newTestClock()
	seedEnv := &env{fake: newSrv, clock: clock}
	seedEnv.seedSystem(t, "p1", "s1", "online")
	seedEnv.seedAttempt(t, "p1", "a1", "offered", "cd")

	oldSrv.Mu.Lock()
	oldSrv.CommandError = func(args []string) *replyError {
		if strings.EqualFold(args[0], "EVALSHA") {
			return errReply("MOVED 1234 " + newSrv.Addr)
		}
		return nil
	}
	oldSrv.Mu.Unlock()

	var waitAOFSeen atomic.Int32
	newSrv.Mu.Lock()
	newSrv.WaitAOF = func(local, replicas int, _ int64) []int64 {
		waitAOFSeen.Add(1)
		return []int64{int64(local), int64(replicas)}
	}
	newSrv.Mu.Unlock()

	oldClient := newClient(t, oldSrv.Addr)
	newClientTarget := newClient(t, newSrv.Addr)
	resolver := &switchableResolver{master: oldClient}
	var reloads atomic.Int32
	pin := &ClusterPin{
		resolver: resolver,
		reload: func(context.Context) {
			reloads.Add(1)
			resolver.setMaster(newClientTarget)
		},
		maxRedirectCap: 3,
		backoff:        func(int) time.Duration { return 0 },
	}
	store, err := NewStore(pin, clock)
	if err != nil {
		t.Fatal(err)
	}
	runEnv := &env{fake: newSrv, store: store, clock: clock}
	fence, _, err := runEnv.claimWithTTL(ctx, "p1", "s1", "a1", time.Second, "", Pin{Local: 1, Timeout: time.Second})
	if err != nil {
		t.Fatalf("MOVED recovery failed: %v", err)
	}
	if fence != 1 {
		t.Fatalf("fence=%d, want 1", fence)
	}
	if reloads.Load() != 1 {
		t.Fatalf("reloads=%d, want 1", reloads.Load())
	}
	if waitAOFSeen.Load() != 1 {
		t.Fatalf("waitAOF=%d, want 1", waitAOFSeen.Load())
	}
}

func TestClusterPinRunRecoversFromASKOnSingleConnection(t *testing.T) {
	ctx := context.Background()
	srcSrv := newFakeServer(t)
	dstSrv := newFakeServer(t)

	clock := newTestClock()
	seedEnv := &env{fake: dstSrv, clock: clock}
	seedEnv.seedSystem(t, "p1", "s1", "online")
	seedEnv.seedAttempt(t, "p1", "a1", "offered", "cd")

	// Flush scripts on destination so ASK also proves ASKING is re-sent after NOSCRIPT+SCRIPT LOAD.
	dstSrv.Mu.Lock()
	delete(dstSrv.Scripts, ClaimAttempt.SHA)
	dstSrv.WaitAOF = func(local, replicas int, _ int64) []int64 {
		return []int64{int64(local), int64(replicas)}
	}
	type connCmd struct {
		connID int
		name   string
	}
	var trace []connCmd
	dstSrv.OnConnCommand = func(connID int, args []string) {
		name := strings.ToUpper(args[0])
		switch name {
		case "ASKING", "EVALSHA", "SCRIPT", "WAITAOF":
			trace = append(trace, connCmd{connID: connID, name: name})
		}
	}
	dstSrv.Mu.Unlock()

	srcSrv.Mu.Lock()
	srcSrv.CommandError = func(args []string) *replyError {
		if strings.EqualFold(args[0], "EVALSHA") {
			return errReply("ASK 1234 " + dstSrv.Addr)
		}
		return nil
	}
	srcSrv.Mu.Unlock()

	var reloads atomic.Int32
	resolver := &switchableResolver{master: newClient(t, srcSrv.Addr)}
	pin := &ClusterPin{
		resolver:       resolver,
		reload:         func(context.Context) { reloads.Add(1) },
		maxRedirectCap: 3,
		backoff:        func(int) time.Duration { return 0 },
	}
	store, err := NewStore(pin, clock)
	if err != nil {
		t.Fatal(err)
	}
	runEnv := &env{fake: dstSrv, store: store, clock: clock}
	fence, _, err := runEnv.claimWithTTL(ctx, "p1", "s1", "a1", time.Second, "", Pin{Local: 1, Timeout: time.Second})
	if err != nil {
		t.Fatalf("ASK recovery failed: %v", err)
	}
	if fence != 1 {
		t.Fatalf("fence=%d, want 1", fence)
	}
	if reloads.Load() != 0 {
		t.Fatalf("ASK unexpectedly mutated topology via ReloadState (%d calls)", reloads.Load())
	}

	dstSrv.Mu.Lock()
	gotTrace := append([]connCmd(nil), trace...)
	dstSrv.Mu.Unlock()
	wantNames := []string{"ASKING", "EVALSHA", "SCRIPT", "ASKING", "EVALSHA", "WAITAOF"}
	if len(gotTrace) != len(wantNames) {
		t.Fatalf("dst trace=%v, want %v", gotTrace, wantNames)
	}
	connID := gotTrace[0].connID
	for i, want := range wantNames {
		if gotTrace[i].name != want || gotTrace[i].connID != connID {
			t.Fatalf("dst trace[%d]=%+v, want name=%s on connID=%d (full=%+v)", i, gotTrace[i], want, connID, gotTrace)
		}
	}
}

func TestClusterPinRunRecoversFromTransientAndDeadNodeErrors(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		name  string
		reply string
	}{
		{name: "READONLY", reply: "READONLY You can't write against a read only replica."},
		{name: "TRYAGAIN", reply: "TRYAGAIN Multiple keys request during rehashing of slot"},
		{name: "CLUSTERDOWN", reply: "CLUSTERDOWN Hash slot not served"},
		{name: "LOADING", reply: "LOADING Valkey is loading the dataset in memory"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			oldSrv := newFakeServer(t)
			newSrv := newFakeServer(t)
			clock := newTestClock()
			seedEnv := &env{fake: newSrv, clock: clock}
			seedEnv.seedSystem(t, "p1", "s1", "online")
			seedEnv.seedAttempt(t, "p1", "a1", "offered", "cd")

			oldSrv.Mu.Lock()
			oldSrv.CommandError = func(args []string) *replyError {
				if strings.EqualFold(args[0], "EVALSHA") {
					return errReply(tc.reply)
				}
				return nil
			}
			oldSrv.Mu.Unlock()

			resolver := &switchableResolver{master: newClient(t, oldSrv.Addr)}
			newClientTarget := newClient(t, newSrv.Addr)
			var reloads atomic.Int32
			pin := &ClusterPin{
				resolver: resolver,
				reload: func(context.Context) {
					reloads.Add(1)
					resolver.setMaster(newClientTarget)
				},
				maxRedirectCap: 3,
				backoff:        func(int) time.Duration { return 0 },
			}
			store, err := NewStore(pin, clock)
			if err != nil {
				t.Fatal(err)
			}
			runEnv := &env{fake: newSrv, store: store, clock: clock}
			if _, _, err := runEnv.claimWithTTL(ctx, "p1", "s1", "a1", time.Second, "", Pin{Local: 1, Timeout: time.Second}); err != nil {
				t.Fatalf("%s recovery failed: %v", tc.name, err)
			}
			if reloads.Load() == 0 {
				t.Fatalf("%s did not trigger ReloadState", tc.name)
			}
		})
	}

	t.Run("dead node dial error", func(t *testing.T) {
		newSrv := newFakeServer(t)
		clock := newTestClock()
		seedEnv := &env{fake: newSrv, clock: clock}
		seedEnv.seedSystem(t, "p1", "s1", "online")
		seedEnv.seedAttempt(t, "p1", "a1", "offered", "cd")

		// Port 0 cannot be bound by any listener, so dialing 127.0.0.1:0
		// always returns a real TCP dial error and can never collide with
		// newFakeServer(t) or concurrent tests via ephemeral port reuse.
		deadClient := redis.NewClient(&redis.Options{
			Addr:        "127.0.0.1:0",
			MaxRetries:  -1,
			DialTimeout: 200 * time.Millisecond,
		})
		t.Cleanup(func() { _ = deadClient.Close() })
		newClientTarget := newClient(t, newSrv.Addr)

		resolver := &switchableResolver{master: deadClient}
		var reloads atomic.Int32
		pin := &ClusterPin{
			resolver: resolver,
			reload: func(context.Context) {
				reloads.Add(1)
				resolver.setMaster(newClientTarget)
			},
			maxRedirectCap: 3,
			backoff:        func(int) time.Duration { return 0 },
		}
		store, err := NewStore(pin, clock)
		if err != nil {
			t.Fatal(err)
		}
		runEnv := &env{fake: newSrv, store: store, clock: clock}
		if _, _, err := runEnv.claimWithTTL(ctx, "p1", "s1", "a1", time.Second, "", Pin{Local: 1, Timeout: time.Second}); err != nil {
			t.Fatalf("dead-node recovery failed: %v", err)
		}
		if reloads.Load() == 0 {
			t.Fatal("dead-node dial error did not trigger ReloadState")
		}
	})
}

func TestClusterPinRunBoundsRetriesAndDoesNotReexecuteAfterEvalSha(t *testing.T) {
	ctx := context.Background()

	t.Run("bounded by maxRedirects", func(t *testing.T) {
		srv := newFakeServer(t)
		var evals atomic.Int32
		srv.Mu.Lock()
		srv.CommandError = func(args []string) *replyError {
			if strings.EqualFold(args[0], "EVALSHA") {
				evals.Add(1)
				return errReply("TRYAGAIN slot migrating")
			}
			return nil
		}
		srv.Mu.Unlock()

		client := redis.NewClient(&redis.Options{Addr: srv.Addr, MaxRetries: -1})
		t.Cleanup(func() { _ = client.Close() })
		pin := &ClusterPin{
			resolver:       &switchableResolver{master: client},
			reload:         func(context.Context) {},
			maxRedirectCap: 2,
			backoff:        func(int) time.Duration { return 0 },
		}
		key, _ := PoolCtrKey("p1")
		_, err := pin.Run(ctx, ClaimAttempt, []string{key}, nil, Pin{})
		if err == nil || !strings.Contains(err.Error(), "TRYAGAIN") {
			t.Fatalf("err=%v, want TRYAGAIN", err)
		}
		if got := evals.Load(); got != 3 {
			t.Fatalf("eval attempts=%d, want 3 (initial + 2 retries)", got)
		}
	})

	t.Run("waitaof shortfall returns ErrDurabilityNotMet without re-executing script", func(t *testing.T) {
		srv := newFakeServer(t)
		clock := newTestClock()
		seedEnv := &env{fake: srv, clock: clock}
		seedEnv.seedSystem(t, "p1", "s1", "online")
		seedEnv.seedAttempt(t, "p1", "a1", "offered", "cd")

		var evals atomic.Int32
		srv.Mu.Lock()
		srv.OnCommand = func(args []string) {
			if strings.EqualFold(args[0], "EVALSHA") {
				evals.Add(1)
			}
		}
		srv.WaitAOF = func(_, _ int, _ int64) []int64 { return []int64{0, 0} }
		srv.Mu.Unlock()

		pin := &ClusterPin{
			resolver: &switchableResolver{master: newClient(t, srv.Addr)},
			reload:   func(context.Context) {},
			backoff:  func(int) time.Duration { return 0 },
		}
		store, err := NewStore(pin, clock)
		if err != nil {
			t.Fatal(err)
		}
		runEnv := &env{fake: srv, store: store, clock: clock}
		_, _, err = runEnv.claimWithTTL(ctx, "p1", "s1", "a1", time.Second, "", Pin{Local: 1, Timeout: time.Second})
		if !errors.Is(err, ErrDurabilityNotMet) {
			t.Fatalf("err=%v, want ErrDurabilityNotMet", err)
		}
		if got := evals.Load(); got != 1 {
			t.Fatalf("evals=%d, want 1 (must not re-execute after WAITAOF shortfall)", got)
		}
	})

	t.Run("waitaof connection error reloads state without re-executing script", func(t *testing.T) {
		srv := newFakeServer(t)
		clock := newTestClock()
		seedEnv := &env{fake: srv, clock: clock}
		seedEnv.seedSystem(t, "p1", "s1", "online")
		seedEnv.seedAttempt(t, "p1", "a1", "offered", "cd")

		var evals atomic.Int32
		srv.Mu.Lock()
		srv.OnCommand = func(args []string) {
			if strings.EqualFold(args[0], "EVALSHA") {
				evals.Add(1)
			}
		}
		srv.DropOnCommand = func(args []string) bool {
			return strings.EqualFold(args[0], "WAITAOF")
		}
		srv.Mu.Unlock()

		var reloads atomic.Int32
		pin := &ClusterPin{
			resolver: &switchableResolver{master: newClient(t, srv.Addr)},
			reload:   func(context.Context) { reloads.Add(1) },
			backoff:  func(int) time.Duration { return 0 },
		}
		store, err := NewStore(pin, clock)
		if err != nil {
			t.Fatal(err)
		}
		runEnv := &env{fake: srv, store: store, clock: clock}
		_, _, err = runEnv.claimWithTTL(ctx, "p1", "s1", "a1", time.Second, "", Pin{Local: 1, Timeout: time.Second})
		if err == nil || !strings.Contains(err.Error(), "WAITAOF") {
			t.Fatalf("err=%v, want WAITAOF error", err)
		}
		if got := evals.Load(); got != 1 {
			t.Fatalf("evals=%d, want 1 (must not re-execute after WAITAOF connection drop)", got)
		}
		if reloads.Load() == 0 {
			t.Fatal("expected ReloadState on WAITAOF connection error")
		}
	})

	t.Run("mid-flight evalsha EOF does not re-execute script", func(t *testing.T) {
		srv := newFakeServer(t)
		var evals atomic.Int32
		srv.Mu.Lock()
		srv.OnCommand = func(args []string) {
			if strings.EqualFold(args[0], "EVALSHA") {
				evals.Add(1)
			}
		}
		srv.DropOnCommand = func(args []string) bool {
			return strings.EqualFold(args[0], "EVALSHA")
		}
		srv.Mu.Unlock()

		client := redis.NewClient(&redis.Options{Addr: srv.Addr, MaxRetries: -1})
		t.Cleanup(func() { _ = client.Close() })
		var reloads atomic.Int32
		pin := &ClusterPin{
			resolver: &switchableResolver{master: client},
			reload:   func(context.Context) { reloads.Add(1) },
			backoff:  func(int) time.Duration { return 0 },
		}
		key, _ := PoolCtrKey("p1")
		_, err := pin.Run(ctx, ClaimAttempt, []string{key}, nil, Pin{})
		if err == nil {
			t.Fatal("expected mid-flight EOF error")
		}
		if got := evals.Load(); got != 1 {
			t.Fatalf("evals=%d, want 1 (must not re-execute ambiguous mid-flight EVALSHA)", got)
		}
		if reloads.Load() == 0 {
			t.Fatal("expected ReloadState on mid-flight EOF")
		}
	})
}

func TestClusterPinReadsAndSlotScanRecoverAfterTopologyChange(t *testing.T) {
	ctx := context.Background()
	oldSrv := newFakeServer(t)
	newSrv := newFakeServer(t)

	leases, _ := PoolLeasesKey("p1")
	base, _ := TenantKey("ctl-job")
	concKey1 := base + ":conc:one"
	concKey2 := base + ":conc:two"

	newSrv.Mu.Lock()
	newSrv.ZSet(leases)["a1"] = 5
	newSrv.ZSet(leases)["a2"] = 8
	newSrv.Hash(concKey1)["holder"] = "job-1"
	newSrv.Hash(concKey2)["holder"] = "job-2"
	newSrv.Mu.Unlock()

	oldSrv.Mu.Lock()
	oldSrv.CommandError = func(args []string) *replyError {
		switch strings.ToUpper(args[0]) {
		case "ZRANGE", "HGETALL", "SCAN":
			return errReply("MOVED 1234 " + newSrv.Addr)
		}
		return nil
	}
	oldSrv.Mu.Unlock()

	var currentAddr atomic.Value
	currentAddr.Store(oldSrv.Addr)
	cluster := newSingleSlotCluster(t, &currentAddr)
	pin := NewClusterPin(cluster)

	// Verify ClusterPin.Cmdable returns *redis.ClusterClient.
	cmdable, err := pin.Cmdable(ctx, leases)
	if err != nil {
		t.Fatalf("Cmdable: %v", err)
	}
	if _, ok := cmdable.(*redis.ClusterClient); !ok {
		t.Fatalf("Cmdable returned %T, want *redis.ClusterClient", cmdable)
	}

	// RangeByScore follows MOVED via ClusterClient.
	currentAddr.Store(newSrv.Addr)
	gotRange, err := pin.RangeByScore(ctx, leases, 10, 5)
	if err != nil {
		t.Fatalf("RangeByScore after MOVED: %v", err)
	}
	if len(gotRange) != 2 || gotRange[0] != "a1" || gotRange[1] != "a2" {
		t.Fatalf("RangeByScore=%v, want [a1 a2]", gotRange)
	}

	// Cmdable keyed read follows MOVED via ClusterClient.
	fields, err := cmdable.HGetAll(ctx, concKey1).Result()
	if err != nil || fields["holder"] != "job-1" {
		t.Fatalf("Cmdable HGetAll=%v err=%v, want holder=job-1", fields, err)
	}

	// ScanSlot recovers from old primary returning MOVED and scans keys on new primary.
	resolver := &switchableResolver{master: newClient(t, oldSrv.Addr)}
	newClientTarget := newClient(t, newSrv.Addr)
	var reloads atomic.Int32
	scanPin := &ClusterPin{
		resolver: resolver,
		reload: func(context.Context) {
			reloads.Add(1)
			resolver.setMaster(newClientTarget)
		},
		maxRedirectCap: 3,
		backoff:        func(int) time.Duration { return 0 },
	}
	scanned, err := scanPin.ScanSlot(ctx, base, base+":conc:*", 10)
	if err != nil {
		t.Fatalf("ScanSlot after MOVED: %v", err)
	}
	slices.Sort(scanned)
	if len(scanned) != 2 || scanned[0] != concKey1 || scanned[1] != concKey2 {
		t.Fatalf("ScanSlot=%v, want [%s %s]", scanned, concKey1, concKey2)
	}
	if reloads.Load() == 0 {
		t.Fatal("ScanSlot did not trigger ReloadState on MOVED")
	}
}

func TestClusterPinHelpersAndEdgeCases(t *testing.T) {
	ctx := context.Background()
	key, _ := PoolCtrKey("p1")

	t.Run("nil pin guards", func(t *testing.T) {
		var nilSP *StandalonePin
		if _, err := nilSP.ScanSlot(ctx, key, "*", 10); !errors.Is(err, ErrPinConfig) {
			t.Fatalf("nil standalone ScanSlot err=%v", err)
		}
		sp := NewStandalonePin(newClient(t, newFakeServer(t).Addr))
		if _, err := sp.ScanSlot(ctx, key, "*", 0); !errors.Is(err, ErrBadInput) {
			t.Fatalf("standalone ScanSlot count=0 err=%v", err)
		}

		nilCP := NewClusterPin(nil)
		if _, err := nilCP.Run(ctx, ClaimAttempt, []string{key}, nil, Pin{}); !errors.Is(err, ErrPinConfig) {
			t.Fatalf("nil cluster Run err=%v", err)
		}
		if _, err := nilCP.RangeByScore(ctx, key, 10, 5); !errors.Is(err, ErrPinConfig) {
			t.Fatalf("nil cluster RangeByScore err=%v", err)
		}
		if _, err := nilCP.ScanSlot(ctx, key, "*", 10); !errors.Is(err, ErrPinConfig) {
			t.Fatalf("nil cluster ScanSlot err=%v", err)
		}
	})

	t.Run("ScanSlot validation and transient retry", func(t *testing.T) {
		srv := newFakeServer(t)
		srv.Mu.Lock()
		srv.Hash("{s}:k1")["a"] = "1"
		var calls atomic.Int32
		srv.CommandError = func(args []string) *replyError {
			if strings.EqualFold(args[0], "SCAN") && calls.Add(1) == 1 {
				return errReply("CLUSTERDOWN Hash slot not served")
			}
			return nil
		}
		srv.Mu.Unlock()

		pin := &ClusterPin{
			resolver:       &switchableResolver{master: newClient(t, srv.Addr)},
			reload:         func(context.Context) {},
			maxRedirectCap: 3,
			backoff:        func(int) time.Duration { return time.Millisecond },
		}
		if _, err := pin.ScanSlot(ctx, "", "*", 10); !errors.Is(err, ErrKey) {
			t.Fatalf("empty slotKey err=%v, want ErrKey", err)
		}
		if _, err := pin.ScanSlot(ctx, "{s}:base", "*", 0); !errors.Is(err, ErrBadInput) {
			t.Fatalf("count=0 err=%v, want ErrBadInput", err)
		}
		got, err := pin.ScanSlot(ctx, "{s}:base", "{s}:*", 10)
		if err != nil || len(got) != 1 || got[0] != "{s}:k1" {
			t.Fatalf("ScanSlot after CLUSTERDOWN=%v err=%v", got, err)
		}
	})

	t.Run("real ClusterClient ASK and stale-cache MOVED fallback", func(t *testing.T) {
		oldSrv := newFakeServer(t)
		newSrv := newFakeServer(t)
		clock := newTestClock()
		seedEnv := &env{fake: newSrv, clock: clock}
		seedEnv.seedSystem(t, "p1", "s1", "online")
		seedEnv.seedAttempt(t, "p1", "a1", "offered", "cd")
		seedEnv.seedAttempt(t, "p1", "a2", "offered", "cd")

		// Keep ClusterSlots pinned to oldSrv so MOVED exercises direct movedAddr
		// fallback while LazyReload runs, and ASK exercises nodeOptions(cluster).
		var mode atomic.Value
		mode.Store("MOVED")
		oldSrv.Mu.Lock()
		oldSrv.CommandError = func(args []string) *replyError {
			if strings.EqualFold(args[0], "EVALSHA") {
				return errReply(mode.Load().(string) + " 1234 " + newSrv.Addr)
			}
			return nil
		}
		oldSrv.Mu.Unlock()

		var currentAddr atomic.Value
		currentAddr.Store(oldSrv.Addr)
		cluster := newSingleSlotCluster(t, &currentAddr)
		pin := NewClusterPin(cluster)
		store, err := NewStore(pin, clock)
		if err != nil {
			t.Fatal(err)
		}
		runEnv := &env{fake: newSrv, store: store, clock: clock}
		if _, _, err := runEnv.claimWithTTL(ctx, "p1", "s1", "a1", time.Second, "", Pin{Local: 1, Timeout: time.Second}); err != nil {
			t.Fatalf("stale-cache MOVED fallback failed: %v", err)
		}
		mode.Store("ASK")
		if _, _, err := runEnv.claimWithTTL(ctx, "p1", "s1", "a2", time.Second, "", Pin{Local: 1, Timeout: time.Second}); err != nil {
			t.Fatalf("real ClusterClient ASK failed: %v", err)
		}
	})

	t.Run("backoff bounds and sleepContext cancellation", func(t *testing.T) {
		pin := &ClusterPin{}
		if d := pin.retryBackoff(0); d != 0 {
			t.Fatalf("nil-cluster backoff(0)=%s, want 0", d)
		}
		if err := sleepContext(ctx, time.Millisecond); err != nil {
			t.Fatalf("sleepContext(1ms)=%v", err)
		}
		canceled, cancel := context.WithCancel(ctx)
		cancel()
		if err := sleepContext(canceled, time.Second); !errors.Is(err, context.Canceled) {
			t.Fatalf("sleepContext(canceled)=%v, want context.Canceled", err)
		}
	})
}
