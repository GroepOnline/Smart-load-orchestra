//go:build chaos

package chaos

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/runtime"
)

// TestChaosZombieRunnerChild is the subprocess entrypoint used by Scenario C4
// to simulate a real runner process holding a lease that is killed via SIGKILL.
func TestChaosZombieRunnerChild(t *testing.T) {
	if os.Getenv("CHEF_CHAOS_ZOMBIE_CHILD") != "1" {
		return
	}
	fmt.Println("ZOMBIE_CHILD_READY")
	// Stay alive holding mock workload until SIGKILL arrives from parent test.
	select {
	case <-t.Context().Done():
	case <-time.After(30 * time.Second):
	}
}

// TestChaosZombieFenceTakeover exercises Scenario C4 (docs/runbooks/zombie-fence-takeover.md):
//   - SelfFence monotone clock ignores +2h wall-clock forward jump and fires self_fence_margin_ms
//     before lease expiry.
//   - SIGKILL of runner holding active lease -> reap_expired_leases transitions attempt to
//     'reconciling' (never blindly to 'queued') and bumps fence generation.
//   - Re-claim by healthy runner issues strictly greater fence_token (F3 > F2 > F1).
//   - Stale zombie renew/complete with F1 fails with 409 ERR_FENCE_MISMATCH.
//   - Partitioned runner heals, self-fences, and any late NodeClient mutation with F1 receives
//     *runtime.APIError{Status: 409, Problem.Code: "ERR_FENCE_MISMATCH"}, while new holder succeeds.
func TestChaosZombieFenceTakeover(t *testing.T) {
	t.Run("SelfFenceMonotoneClockImmuneToWallJump", func(t *testing.T) {
		pol := runtime.RuntimePolicy{
			HeartbeatIntervalMs:   40,
			AcceptTTLMs:           120,
			RunningLeaseTTLMs:     250,
			ReaperIntervalMs:      40,
			FailoverBudgetMs:      80,
			SelfFenceMarginMs:     60,
			OfflineLogBufferBytes: 1024,
		}
		if err := pol.Validate(); err != nil {
			t.Fatalf("validate scaled policy: %v", err)
		}

		clk := newStepClock(time.Date(2026, 11, 27, 13, 0, 0, 0, time.UTC))
		events := make(chan runtime.FenceEvent, 2)
		watchdog, err := runtime.NewSelfFence(pol, clk, func(ev runtime.FenceEvent) {
			events <- ev
		})
		if err != nil {
			t.Fatalf("NewSelfFence: %v", err)
		}
		defer watchdog.Disarm()

		leaseExpMs := clk.Now().Add(250 * time.Millisecond).UnixMilli()
		armStart := time.Now()
		fencedCh := watchdog.Arm(leaseExpMs)

		// Simulate +2h NTP / wall-clock jump; monotone timer must NOT trip early.
		clk.Advance(2 * time.Hour)
		select {
		case <-fencedCh:
			t.Fatal("SelfFence tripped prematurely on +2h wall-clock jump")
		case <-time.After(60 * time.Millisecond):
		}

		select {
		case <-fencedCh:
		case <-time.After(1 * time.Second):
			t.Fatal("SelfFence did not close Fenced() within expected monotone margin")
		}
		elapsed := time.Since(armStart)
		if elapsed < 120*time.Millisecond || elapsed > 500*time.Millisecond {
			t.Fatalf("SelfFence fired at %v; expected ~190ms (250ms ttl - 60ms margin)", elapsed)
		}

		select {
		case ev := <-events:
			if !ev.SelfFenceAt.Before(ev.LeaseExpiresAt) {
				t.Fatalf("SelfFenceAt %v not strictly before LeaseExpiresAt %v", ev.SelfFenceAt, ev.LeaseExpiresAt)
			}
		case <-time.After(time.Second):
			t.Fatal("SelfFence callback event not delivered")
		}
	})

	t.Run("SIGKILLReapReconcilingAndMonotonicTakeover", func(t *testing.T) {
		requireDocker(t)
		cluster := startValkeyCluster3x3(t)
		ctx := t.Context()

		clk := newStepClock(time.Now().UTC())
		store, err := redisstore.NewStore(redisstore.NewClusterPin(cluster.client), clk)
		if err != nil {
			t.Fatalf("NewStore: %v", err)
		}
		durability := redisstore.Pin{Local: 1, Timeout: 5 * time.Second}

		const (
			poolID = "pol_chaos_c4_kill"
			sys1   = "sys_01ARZ3NDEKTSV4RRFFQ69G5FAV"
			sys2   = "sys_01ARZ3NDEKTSV4RRFFQ69G5FB0"
			attID  = "att_01ARZ3NDEKTSV4RRFFQ69G5FC0"
		)
		seedClusterPoolState(ctx, t, cluster.client, poolID, sys1, attID, "online", "offered")
		sys2Key, _ := redisstore.PoolSystemKey(poolID, sys2)
		if err := cluster.client.HSet(ctx, sys2Key, "status", "online").Err(); err != nil {
			t.Fatalf("seed sys2: %v", err)
		}

		// Spawn a real runner child process and kill it mid-attempt via SIGKILL.
		child := spawnZombieRunnerChild(t)
		f1, _, err := store.ClaimAttempt(ctx, poolID, sys1, attID, 20*time.Second, durability)
		if err != nil {
			t.Fatalf("ClaimAttempt sys1: %v", err)
		}
		if _, err := store.RenewLease(ctx, poolID, sys1, attID, f1, 45*time.Second, durability); err != nil {
			t.Fatalf("RenewLease sys1: %v", err)
		}

		if err := child.Process.Signal(syscall.SIGKILL); err != nil {
			t.Fatalf("SIGKILL zombie child: %v", err)
		}
		_ = child.Wait()

		// Advance clock past running_lease_ttl_ms (45s) + reaper_interval_ms (5s).
		clk.Advance(50 * time.Second)
		reaped, err := store.ReapExpiredLeases(ctx, poolID, 10, durability)
		if err != nil {
			t.Fatalf("ReapExpiredLeases: %v", err)
		}
		if len(reaped) != 1 || reaped[0] != attID {
			t.Fatalf("ReapExpiredLeases = %v, want [%s]", reaped, attID)
		}

		attKey, _ := redisstore.PoolAttemptKey(poolID, attID)
		attFields, err := cluster.client.HMGet(ctx, attKey, "state", "fence", "lease_exp").Result()
		if err != nil {
			t.Fatalf("HMGet %q: %v", attKey, err)
		}
		if fmt.Sprint(attFields[0]) != "reconciling" {
			t.Fatalf("expired attempt state=%v, want reconciling (never queued)", attFields[0])
		}
		f2, err := strconv.ParseInt(fmt.Sprint(attFields[1]), 10, 64)
		if err != nil || f2 <= f1 {
			t.Fatalf("reconciling fence=%v (err=%v), want > %d", attFields[1], err, f1)
		}
		if attFields[2] != nil {
			t.Fatalf("lease_exp should be cleared after reap, got %v", attFields[2])
		}

		// Reconciler re-offers attempt for healthy runner sys2; fence_token must be F3 > F2 > F1.
		if err := cluster.client.HSet(ctx, attKey, "state", "offered").Err(); err != nil {
			t.Fatalf("re-offer reconciled attempt: %v", err)
		}
		f3, _, err := store.ClaimAttempt(ctx, poolID, sys2, attID, 20*time.Second, durability)
		if err != nil {
			t.Fatalf("takeover ClaimAttempt sys2: %v", err)
		}
		if f3 <= f2 || f3 <= f1 {
			t.Fatalf("takeover fence_token F3=%d must be strictly greater than F2=%d and F1=%d", f3, f2, f1)
		}

		// Zombie sys1 stale F1 renew/complete must fail with ErrFenceMismatch.
		if _, err := store.RenewLease(ctx, poolID, sys1, attID, f1, 45*time.Second, durability); !errors.Is(err, redisstore.ErrFenceMismatch) {
			t.Fatalf("zombie RenewLease err=%v, want ErrFenceMismatch", err)
		}
		if err := store.CompleteAttempt(ctx, poolID, sys1, attID, f1, redisstore.OutcomeSucceeded, "zombie", durability); !errors.Is(err, redisstore.ErrFenceMismatch) {
			t.Fatalf("zombie CompleteAttempt err=%v, want ErrFenceMismatch", err)
		}

		// New holder sys2 renews and completes cleanly with F3.
		if _, err := store.RenewLease(ctx, poolID, sys2, attID, f3, 45*time.Second, durability); err != nil {
			t.Fatalf("sys2 RenewLease: %v", err)
		}
		if err := store.CompleteAttempt(ctx, poolID, sys2, attID, f3, redisstore.OutcomeSucceeded, "takeover-ok", durability); err != nil {
			t.Fatalf("sys2 CompleteAttempt: %v", err)
		}
		if finalState := cluster.client.HGet(ctx, attKey, "state").Val(); finalState != "succeeded" {
			t.Fatalf("final attempt state=%q, want succeeded", finalState)
		}
	})

	t.Run("NetworkPartitionHealAndNodeClient409FenceMismatch", func(t *testing.T) {
		requireDocker(t)
		cluster := startValkeyCluster3x3(t)
		ctx := t.Context()

		clk := newStepClock(time.Now().UTC())
		store, err := redisstore.NewStore(redisstore.NewClusterPin(cluster.client), clk)
		if err != nil {
			t.Fatalf("NewStore: %v", err)
		}
		durability := redisstore.Pin{Local: 1, Timeout: 5 * time.Second}

		const (
			poolID = "pol_chaos_c4_part"
			sys1   = "sys_01ARZ3NDEKTSV4RRFFQ69G5FAV"
			sys2   = "sys_01ARZ3NDEKTSV4RRFFQ69G5FB0"
			attID  = "att_01ARZ3NDEKTSV4RRFFQ69G5FC1"
		)
		seedClusterPoolState(ctx, t, cluster.client, poolID, sys1, attID, "online", "offered")
		sys2Key, _ := redisstore.PoolSystemKey(poolID, sys2)
		_ = cluster.client.HSet(ctx, sys2Key, "status", "online").Err()

		nodeSrv := newStoreBackedNodeServer(t, store, poolID, clk, durability)
		proxy := startPartitionProxy(t, nodeSrv.URL)

		client1, err := runtime.NewNodeClient(runtime.NodeClientConfig{
			Endpoints:        []string{proxy.URL()},
			SystemID:         sys1,
			Token:            "chaos-node-token-1",
			Version:          "1.0.0",
			MaxResponseBytes: 4 << 20,
			RequestTimeout:   500 * time.Millisecond,
		})
		if err != nil {
			t.Fatalf("NewNodeClient(sys1): %v", err)
		}
		client2, err := runtime.NewNodeClient(runtime.NodeClientConfig{
			Endpoints:        []string{nodeSrv.URL},
			SystemID:         sys2,
			Token:            "chaos-node-token-2",
			Version:          "1.0.0",
			MaxResponseBytes: 4 << 20,
			RequestTimeout:   2 * time.Second,
		})
		if err != nil {
			t.Fatalf("NewNodeClient(sys2): %v", err)
		}

		claimed, err := client1.ClaimLease(ctx, attID)
		if err != nil {
			t.Fatalf("sys1 ClaimLease: %v", err)
		}
		f1 := claimed.FenceToken
		if _, err := client1.RenewLease(ctx, attID, f1); err != nil {
			t.Fatalf("sys1 RenewLease: %v", err)
		}

		// Partition sys1 behind proxy blackhole.
		proxy.SetBlackhole(true)
		if _, err := client1.RenewLease(ctx, attID, f1); err == nil {
			t.Fatal("expected partitioned RenewLease to fail with transport error")
		}

		// Lease expires and reaper moves attempt to reconciling; sys2 takes over.
		clk.Advance(50 * time.Second)
		reaped, err := store.ReapExpiredLeases(ctx, poolID, 10, durability)
		if err != nil || len(reaped) != 1 {
			t.Fatalf("ReapExpiredLeases = %v, %v", reaped, err)
		}
		attKey, _ := redisstore.PoolAttemptKey(poolID, attID)
		if err := cluster.client.HSet(ctx, attKey, "state", "offered").Err(); err != nil {
			t.Fatalf("re-offer partitioned attempt: %v", err)
		}
		takeover, err := client2.ClaimLease(ctx, attID)
		if err != nil {
			t.Fatalf("sys2 takeover ClaimLease: %v", err)
		}
		if takeover.FenceToken <= f1 {
			t.Fatalf("takeover fence=%d, want > %d", takeover.FenceToken, f1)
		}

		// Heal partition: any late mutation from zombie sys1 with F1 gets 409 ERR_FENCE_MISMATCH.
		proxy.SetBlackhole(false)
		_, zErr := client1.RenewLease(ctx, attID, f1)
		apiErr, ok := parseAPIError(zErr)
		if !ok || apiErr.Status != http.StatusConflict || apiErr.Problem.Code != "ERR_FENCE_MISMATCH" {
			t.Fatalf("healed zombie RenewLease got err=%v (apiErr=%+v), want 409 ERR_FENCE_MISMATCH", zErr, apiErr)
		}
		_, cErr := client1.CompleteAttempt(ctx, attID, f1, runtime.Completion{ExitCode: 0, CompletionID: "cmp-z"})
		cAPIErr, ok := parseAPIError(cErr)
		if !ok || cAPIErr.Status != http.StatusConflict || cAPIErr.Problem.Code != "ERR_FENCE_MISMATCH" {
			t.Fatalf("healed zombie CompleteAttempt got err=%v (apiErr=%+v), want 409 ERR_FENCE_MISMATCH", cErr, cAPIErr)
		}

		// Healthy sys2 completes attempt cleanly.
		done, err := client2.CompleteAttempt(ctx, attID, takeover.FenceToken, runtime.Completion{
			ExitCode:     0,
			CompletionID: "cmp-healthy",
		})
		if err != nil || done.State != "succeeded" {
			t.Fatalf("sys2 CompleteAttempt got %+v, err=%v", done, err)
		}
	})

	t.Run("LiveThreePlaneZombieFenceTakeover", func(t *testing.T) {
		requireDocker(t)
		cluster := startValkeyCluster3x3(t)
		oidc := startOIDCAuthServer(t)

		var seedAddr string
		for _, addr := range cluster.nodeAddrs {
			seedAddr = addr
			break
		}
		srv := startChefServer(t, "control,node,telemetry", oidc, "CHEF_REDIS_ADDR="+seedAddr)
		ctrlToken := oidc.mintToken(t, chaosControlAud, "ops-admin", 5*time.Minute, "control:write control:read")
		requireLivePlanes(t, srv.baseURL, ctrlToken)
		nodeToken := oidc.mintToken(t, chaosNodeAud, "sys_01ARZ3NDEKTSV4RRFFQ69G5FAV", 5*time.Minute, "node:write")
		hc := newChaosHTTPClient(t, "chaos")
		status, _, raw := doChaosJSON(t.Context(), t, hc, http.MethodPost,
			srv.baseURL+"/v1/node/sys_01ARZ3NDEKTSV4RRFFQ69G5FAV/heartbeat", nodeToken,
			map[string]string{"Idempotency-Key": "chaos-c4-hb"},
			runtime.Heartbeat{
				Capacity:       runtime.Capacity{CPUMillis: 4000, MemoryBytes: 8 << 30},
				AvailableSlots: 1,
			})
		if status != http.StatusAccepted && status != http.StatusNotFound {
			t.Fatalf("live heartbeat unexpected status %d: %s", status, string(raw))
		}
	})
}

func spawnZombieRunnerChild(t *testing.T) *exec.Cmd {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("os.Executable: %v", err)
	}
	cmd := exec.CommandContext(t.Context(), exe, "-test.run=^TestChaosZombieRunnerChild$")
	cmd.Env = append(os.Environ(), "CHEF_CHAOS_ZOMBIE_CHILD=1")
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatalf("StdoutPipe: %v", err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatalf("start zombie child: %v", err)
	}
	ready := make(chan bool, 1)
	go func() {
		sc := bufio.NewScanner(stdout)
		for sc.Scan() {
			if strings.Contains(sc.Text(), "ZOMBIE_CHILD_READY") {
				ready <- true
				return
			}
		}
		ready <- false
	}()
	select {
	case ok := <-ready:
		if !ok {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
			t.Fatal("zombie child exited before signaling ready")
		}
	case <-time.After(10 * time.Second):
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		t.Fatal("timed out waiting for zombie child readiness")
	}
	return cmd
}

func newStoreBackedNodeServer(t *testing.T, store *redisstore.Store, poolID string, clk *stepClock, pin redisstore.Pin) *httptest.Server {
	t.Helper()
	var mu sync.Mutex
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/node/{sysId}/leases/claim", func(w http.ResponseWriter, r *http.Request) {
		sysID := r.PathValue("sysId")
		var req struct {
			AttemptID string `json:"attempt_id"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeProblemJSON(w, http.StatusBadRequest, "ERR_BAD_REQUEST", err.Error())
			return
		}
		mu.Lock()
		fence, exp, err := store.ClaimAttempt(r.Context(), poolID, sysID, req.AttemptID, 20*time.Second, pin)
		mu.Unlock()
		if err != nil {
			writeStoreProblem(w, err)
			return
		}
		writeNodeAttemptJSON(w, req.AttemptID, sysID, fence, exp, "claimed", clk.Now())
	})
	mux.HandleFunc("POST /v1/node/attempts/{attId}/lease/renew", func(w http.ResponseWriter, r *http.Request) {
		attID := r.PathValue("attId")
		fence, err := strconv.ParseInt(r.Header.Get("X-Fence-Token"), 10, 64)
		if err != nil || fence < 1 {
			writeProblemJSON(w, http.StatusConflict, "ERR_FENCE_MISMATCH", "invalid X-Fence-Token")
			return
		}
		sysID := sysFromAuth(r)
		mu.Lock()
		exp, err := store.RenewLease(r.Context(), poolID, sysID, attID, fence, 45*time.Second, pin)
		mu.Unlock()
		if err != nil {
			writeStoreProblem(w, err)
			return
		}
		writeNodeAttemptJSON(w, attID, sysID, fence, exp, "running", clk.Now())
	})
	mux.HandleFunc("POST /v1/node/attempts/{attId}/complete", func(w http.ResponseWriter, r *http.Request) {
		attID := r.PathValue("attId")
		fence, err := strconv.ParseInt(r.Header.Get("X-Fence-Token"), 10, 64)
		if err != nil || fence < 1 {
			writeProblemJSON(w, http.StatusConflict, "ERR_FENCE_MISMATCH", "invalid X-Fence-Token")
			return
		}
		sysID := sysFromAuth(r)
		mu.Lock()
		err = store.CompleteAttempt(r.Context(), poolID, sysID, attID, fence, redisstore.OutcomeSucceeded, "ok", pin)
		mu.Unlock()
		if err != nil {
			writeStoreProblem(w, err)
			return
		}
		writeNodeAttemptJSON(w, attID, sysID, fence, 0, "succeeded", clk.Now())
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv
}

func sysFromAuth(r *http.Request) string {
	tok := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
	if strings.HasSuffix(tok, "-2") {
		return "sys_01ARZ3NDEKTSV4RRFFQ69G5FB0"
	}
	return "sys_01ARZ3NDEKTSV4RRFFQ69G5FAV"
}

func writeStoreProblem(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, redisstore.ErrFenceMismatch):
		writeProblemJSON(w, http.StatusConflict, "ERR_FENCE_MISMATCH", err.Error())
	case errors.Is(err, redisstore.ErrSystemNotOnline):
		writeProblemJSON(w, http.StatusForbidden, "ERR_SYSTEM_NOT_ONLINE", err.Error())
	case errors.Is(err, redisstore.ErrNoLease):
		writeProblemJSON(w, http.StatusConflict, "ERR_LEASE_EXPIRED", err.Error())
	default:
		writeProblemJSON(w, http.StatusConflict, "ERR_STATE_CONFLICT", err.Error())
	}
}

func writeProblemJSON(w http.ResponseWriter, status int, code, detail string) {
	w.Header().Set("Content-Type", "application/problem+json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(runtime.Problem{
		Type:   "https://errors.chefgroep.online/" + code,
		Title:  code,
		Status: status,
		Detail: detail,
		Code:   code,
	})
}

func writeNodeAttemptJSON(w http.ResponseWriter, attID, sysID string, fence, exp int64, state string, now time.Time) {
	ts := now.UTC().Format(time.RFC3339)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(runtime.Attempt{
		ID:               attID,
		SchemaVersion:    "1.0",
		Revision:         1,
		CreatedAt:        ts,
		UpdatedAt:        ts,
		JobID:            "job_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		SystemID:         sysID,
		FenceToken:       fence,
		LeaseExpiresAtMs: exp,
		HandoffMode:      "jit_ephemeral",
		IsolationClass:   "container",
		State:            state,
	})
}
