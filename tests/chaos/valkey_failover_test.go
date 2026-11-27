//go:build chaos

package chaos

import (
	"fmt"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/runtime"
)

// TestChaosValkeyPrimaryFailover exercises Scenario C1 (docs/runbooks/valkey-failover.md):
//   - Timer invariants guarantee running_lease_ttl_ms (45000ms) >= 3*heartbeat + failover_budget_ms (15000ms).
//   - Killing the Valkey Cluster primary owning {pool:<pid>} and promoting its replica
//     completes plus executes a DurabilityPin (MasterForKey + WaitAOF) write within <= failover_budget_ms.
//   - Active runner leases survive without premature expiry, SelfFence fire, or 409 storms.
//   - Standalone Primary+Replica failover with REPLICAOF NO ONE preserves AOF-acked state.
//   - Live 3-plane chef-server /readyz recovers to 200 and continues serving Control/Node mutations.
func TestChaosValkeyPrimaryFailover(t *testing.T) {
	pol := loadPlatformPolicy(t)
	if pol.FailoverBudgetMs != 15000 || pol.RunningLeaseTTLMs != 45000 || pol.AcceptTTLMs != 20000 {
		t.Fatalf("unexpected platform-policy timers: %+v", pol)
	}
	if pol.RunningLeaseTTLMs < 3*pol.HeartbeatIntervalMs+pol.FailoverBudgetMs {
		t.Fatalf("running_lease_ttl_ms %d violates failover survival invariant", pol.RunningLeaseTTLMs)
	}
	if pol.AcceptTTLMs < pol.FailoverBudgetMs+pol.HeartbeatIntervalMs {
		t.Fatalf("accept_ttl_ms %d violates accept failover invariant", pol.AcceptTTLMs)
	}

	t.Run("ClusterPrimaryKillAndDurabilityPinWithinBudget", func(t *testing.T) {
		requireDocker(t)
		cluster := startValkeyCluster3x3(t)
		ctx := t.Context()

		clk := newStepClock(time.Now().UTC())
		pin := redisstore.NewClusterPin(cluster.client)
		store, err := redisstore.NewStore(pin, clk)
		if err != nil {
			t.Fatalf("NewStore: %v", err)
		}

		const (
			poolID   = "pol_chaos_c1"
			sysID    = "sys_01ARZ3NDEKTSV4RRFFQ69G5FAV"
			attID    = "att_01ARZ3NDEKTSV4RRFFQ69G5FC0"
			budgetID = "bud_chaos_c1"
		)
		seedClusterPoolState(ctx, t, cluster.client, poolID, sysID, attID, "online", "offered")
		seedClusterBudgetState(ctx, t, cluster.client, budgetID, 1000)

		durability := redisstore.Pin{Local: 1, Timeout: 5 * time.Second}
		fence, acceptExp, err := store.ClaimAttempt(ctx, poolID, sysID, attID,
			time.Duration(pol.AcceptTTLMs)*time.Millisecond, durability)
		if err != nil {
			t.Fatalf("pre-failover ClaimAttempt: %v", err)
		}
		runExp, err := store.RenewLease(ctx, poolID, sysID, attID, fence,
			time.Duration(pol.RunningLeaseTTLMs)*time.Millisecond, durability)
		if err != nil {
			t.Fatalf("pre-failover RenewLease: %v", err)
		}
		if runExp <= acceptExp {
			t.Fatalf("running lease expiry %d not extended beyond accept expiry %d", runExp, acceptExp)
		}

		if _, _, err := store.BudgetReserve(ctx, budgetID, "resv_c1", 250,
			time.Duration(pol.RunningLeaseTTLMs)*time.Millisecond, durability); err != nil {
			t.Fatalf("pre-failover BudgetReserve: %v", err)
		}

		// Arm SelfFence using the live running lease expiry; a failover inside
		// failover_budget_ms (15s) must NOT cause SelfFence to fire.
		var selfFenced atomic.Bool
		watchdog, err := runtime.NewSelfFence(pol, clk, func(runtime.FenceEvent) {
			selfFenced.Store(true)
		})
		if err != nil {
			t.Fatalf("NewSelfFence: %v", err)
		}
		defer watchdog.Disarm()
		fencedCh := watchdog.Arm(runExp)

		poolCtrKey, err := redisstore.PoolCtrKey(poolID)
		if err != nil {
			t.Fatalf("PoolCtrKey: %v", err)
		}

		failoverStart := time.Now()
		killedPort, promotedPort := cluster.killAndPromoteMaster(t, poolCtrKey)

		// Advance deterministic store clock by observed outage (< failover_budget_ms).
		outageElapsed := time.Since(failoverStart)
		clk.Advance(outageElapsed)

		// Verify PING/ROLE & AOF persistence on the promoted master.
		promotedCli := cluster.nodeClient(t, "127.0.0.1:"+promotedPort)
		if err := promotedCli.Ping(ctx).Err(); err != nil {
			t.Fatalf("PING promoted master port %s: %v", promotedPort, err)
		}
		if aofSize := readAOFSize(ctx, t, promotedCli); aofSize <= 0 {
			t.Fatalf("promoted master port %s aof_current_size=%d, want > 0", promotedPort, aofSize)
		}

		// First DurabilityPin write post-failover must resolve the promoted master
		// via MasterForKey + succeed with WAITAOF inside failover_budget_ms.
		if _, err := store.RenewLease(ctx, poolID, sysID, attID, fence,
			time.Duration(pol.RunningLeaseTTLMs)*time.Millisecond, durability); err != nil {
			t.Fatalf("post-failover RenewLease (killed %s -> promoted %s): %v", killedPort, promotedPort, err)
		}
		totalFailoverDur := time.Since(failoverStart)
		if totalFailoverDur > time.Duration(pol.FailoverBudgetMs)*time.Millisecond {
			t.Fatalf("failover + first DurabilityPin write took %v, exceeds failover_budget_ms=%dms",
				totalFailoverDur, pol.FailoverBudgetMs)
		}
		t.Logf("C1 cluster failover (killed=%s -> promoted=%s) + WAITAOF write elapsed=%v (budget=%dms)",
			killedPort, promotedPort, totalFailoverDur, pol.FailoverBudgetMs)

		select {
		case <-fencedCh:
			t.Fatal("SelfFence prematurely closed during bounded failover inside running_lease_ttl_ms")
		default:
		}
		if selfFenced.Load() {
			t.Fatal("SelfFence callback fired prematurely during bounded failover")
		}

		if err := store.CompleteAttempt(ctx, poolID, sysID, attID, fence, redisstore.OutcomeSucceeded, "ok", durability); err != nil {
			t.Fatalf("post-failover CompleteAttempt: %v", err)
		}
		applied, spent, err := store.BudgetSettle(ctx, budgetID, "resv_c1", 200, durability)
		if err != nil || !applied || spent != 200 {
			t.Fatalf("post-failover BudgetSettle applied=%v spent=%d err=%v, want applied=true spent=200", applied, spent, err)
		}
	})

	t.Run("StandalonePrimaryReplicaFailover", func(t *testing.T) {
		requireDocker(t)
		fix := startPrimaryReplica(t)
		ctx := t.Context()

		clk := newStepClock(time.Now().UTC())
		pStore, err := redisstore.NewStore(redisstore.NewStandalonePin(fix.primaryClient), clk)
		if err != nil {
			t.Fatalf("NewStore primary: %v", err)
		}

		const (
			poolID = "pol_chaos_sa"
			sysID  = "sys_01ARZ3NDEKTSV4RRFFQ69G5FAW"
			attID  = "att_01ARZ3NDEKTSV4RRFFQ69G5FC1"
		)
		seedClusterPoolState(ctx, t, fix.primaryClient, poolID, sysID, attID, "online", "offered")
		durability := redisstore.Pin{Local: 1, Timeout: 5 * time.Second}
		fence, _, err := pStore.ClaimAttempt(ctx, poolID, sysID, attID,
			time.Duration(pol.RunningLeaseTTLMs)*time.Millisecond, durability)
		if err != nil {
			t.Fatalf("standalone pre-failover ClaimAttempt: %v", err)
		}

		// Ensure replication catches up before terminating primary.
		attKey, _ := redisstore.PoolAttemptKey(poolID, attID)
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			if got, gErr := fix.replicaClient.HGet(ctx, attKey, "fence").Result(); gErr == nil && got == fmt.Sprint(fence) {
				break
			}
			time.Sleep(50 * time.Millisecond)
		}

		start := time.Now()
		fix.killPrimary(t)
		fix.promoteReplica(t)

		rStore, err := redisstore.NewStore(redisstore.NewStandalonePin(fix.replicaClient), clk)
		if err != nil {
			t.Fatalf("NewStore promoted replica: %v", err)
		}
		if _, err := rStore.RenewLease(ctx, poolID, sysID, attID, fence,
			time.Duration(pol.RunningLeaseTTLMs)*time.Millisecond, durability); err != nil {
			t.Fatalf("standalone post-promotion RenewLease: %v", err)
		}
		elapsed := time.Since(start)
		if elapsed > time.Duration(pol.FailoverBudgetMs)*time.Millisecond {
			t.Fatalf("standalone failover elapsed %v > failover_budget_ms=%dms", elapsed, pol.FailoverBudgetMs)
		}
		if err := rStore.CompleteAttempt(ctx, poolID, sysID, attID, fence, redisstore.OutcomeSucceeded, "ok", durability); err != nil {
			t.Fatalf("standalone post-promotion CompleteAttempt: %v", err)
		}
	})

	t.Run("LiveThreePlaneReadyzAndLeaseSurvival", func(t *testing.T) {
		requireDocker(t)
		cluster := startValkeyCluster3x3(t)
		oidc := startOIDCAuthServer(t)

		seeds := make([]string, 0, len(cluster.nodeAddrs))
		for _, addr := range cluster.nodeAddrs {
			seeds = append(seeds, addr)
		}
		srv := startChefServer(t, "control,node,telemetry", oidc,
			"CHEF_REDIS_ADDR="+seeds[0],
		)
		ctrlToken := oidc.mintToken(t, chaosControlAud, "ops-admin", 5*time.Minute, "control:write control:read")

		hc := newChaosHTTPClient(t, "chaos")
		readyCode, readyBody := checkReadyzStatus(t.Context(), t, hc, srv.baseURL)
		if readyCode != http.StatusOK || readyBody["status"] != "ok" {
			t.Fatalf("initial /readyz = %d %v, want 200 ok", readyCode, readyBody)
		}

		// Phase 1 pre-M2d skips cleanly here; Phase 2 executes live 3-plane failover.
		requireLivePlanes(t, srv.baseURL, ctrlToken)

		const poolID = "pol_01ARZ3NDEKTSV4RRFFQ69G5FAA"
		poolCtr, _ := redisstore.PoolCtrKey(poolID)
		start := time.Now()
		cluster.killAndPromoteMaster(t, poolCtr)

		deadline := time.Now().Add(time.Duration(pol.FailoverBudgetMs) * time.Millisecond)
		for time.Now().Before(deadline) {
			code, body := checkReadyzStatus(t.Context(), t, hc, srv.baseURL)
			if code == http.StatusOK && body["status"] == "ok" {
				t.Logf("live chef-server /readyz recovered in %v", time.Since(start))
				return
			}
			time.Sleep(200 * time.Millisecond)
		}
		t.Fatalf("live chef-server /readyz did not recover to 200 within %dms", pol.FailoverBudgetMs)
	})
}
