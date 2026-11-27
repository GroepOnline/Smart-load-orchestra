//go:build chaos

package chaos

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

// TestChaosScriptFlushRecovery exercises Scenario C2 (docs/runbooks/script-flush-recovery.md):
//   - SCRIPT FLUSH across all Valkey Cluster masters invalidates every cached Lua SHA.
//   - DurabilityPin automatically catches NOSCRIPT, executes SCRIPT LOAD, and retries EVALSHA
//     with zero server/client restart and zero state corruption across all 8 Lua scripts.
func TestChaosScriptFlushRecovery(t *testing.T) {
	if got := len(redisstore.Scripts); got != 8 {
		t.Fatalf("expected 8 embedded Lua scripts, got %d", got)
	}

	t.Run("AllEightLuaScriptsRecoverAfterClusterFlush", func(t *testing.T) {
		requireDocker(t)
		cluster := startValkeyCluster3x3(t)
		ctx := t.Context()

		clk := newStepClock(time.Now().UTC())
		pin := redisstore.NewClusterPin(cluster.client)
		store, err := redisstore.NewStore(pin, clk)
		if err != nil {
			t.Fatalf("NewStore: %v", err)
		}
		durability := redisstore.Pin{Local: 1, Timeout: 5 * time.Second}

		const (
			poolID   = "pol_chaos_c2"
			sysID    = "sys_01ARZ3NDEKTSV4RRFFQ69G5FAV"
			budgetID = "bud_chaos_c2"
		)

		// Pre-warm scripts on their respective cluster masters.
		seedClusterPoolState(ctx, t, cluster.client, poolID, sysID, "att_warm", "online", "offered")
		seedClusterBudgetState(ctx, t, cluster.client, budgetID, 500)

		warmFence, _, err := store.ClaimAttempt(ctx, poolID, sysID, "att_warm", 20*time.Second, durability)
		if err != nil {
			t.Fatalf("pre-warm ClaimAttempt: %v", err)
		}
		if _, err := store.RenewLease(ctx, poolID, sysID, "att_warm", warmFence, 45*time.Second, durability); err != nil {
			t.Fatalf("pre-warm RenewLease: %v", err)
		}
		if err := store.CompleteAttempt(ctx, poolID, sysID, "att_warm", warmFence, redisstore.OutcomeSucceeded, "warm", durability); err != nil {
			t.Fatalf("pre-warm CompleteAttempt: %v", err)
		}
		if _, _, err := store.BudgetReserve(ctx, budgetID, "resv_warm", 50, 10*time.Second, durability); err != nil {
			t.Fatalf("pre-warm BudgetReserve: %v", err)
		}
		if _, err := store.BudgetRelease(ctx, budgetID, "resv_warm", durability); err != nil {
			t.Fatalf("pre-warm BudgetRelease: %v", err)
		}

		// Flush script cache on EVERY master in the Valkey Cluster.
		if err := cluster.client.ForEachMaster(ctx, func(mCtx context.Context, master *redis.Client) error {
			return master.ScriptFlush(mCtx).Err()
		}); err != nil {
			t.Fatalf("cluster ForEachMaster SCRIPT FLUSH: %v", err)
		}

		// Confirm every script SHA is genuinely evicted before testing recovery.
		shas := make([]string, 0, len(redisstore.Scripts))
		for _, sc := range redisstore.Scripts {
			shas = append(shas, sc.SHA)
		}
		poolCtrKey, _ := redisstore.PoolCtrKey(poolID)
		poolMaster, err := cluster.client.MasterForKey(ctx, poolCtrKey)
		if err != nil {
			t.Fatalf("MasterForKey(%q): %v", poolCtrKey, err)
		}
		existsBefore, err := poolMaster.ScriptExists(ctx, shas...).Result()
		if err != nil {
			t.Fatalf("ScriptExists pre-recovery: %v", err)
		}
		for i, ok := range existsBefore {
			if ok {
				t.Fatalf("script %s still cached after SCRIPT FLUSH", redisstore.Scripts[i].Name)
			}
		}

		// 1-3: claim_attempt, renew_lease, complete_attempt must auto-reload on NOSCRIPT.
		seedClusterPoolState(ctx, t, cluster.client, poolID, sysID, "att_c2_live", "online", "offered")
		fenceLive, _, err := store.ClaimAttempt(ctx, poolID, sysID, "att_c2_live", 20*time.Second, durability)
		if err != nil {
			t.Fatalf("ClaimAttempt after SCRIPT FLUSH: %v", err)
		}
		if _, err := store.RenewLease(ctx, poolID, sysID, "att_c2_live", fenceLive, 45*time.Second, durability); err != nil {
			t.Fatalf("RenewLease after SCRIPT FLUSH: %v", err)
		}
		if err := store.CompleteAttempt(ctx, poolID, sysID, "att_c2_live", fenceLive, redisstore.OutcomeSucceeded, "ok", durability); err != nil {
			t.Fatalf("CompleteAttempt after SCRIPT FLUSH: %v", err)
		}

		// 4: reap_expired_leases after SCRIPT FLUSH must move expired attempt to reconciling.
		seedClusterPoolState(ctx, t, cluster.client, poolID, sysID, "att_c2_reap", "online", "offered")
		if _, _, err := store.ClaimAttempt(ctx, poolID, sysID, "att_c2_reap", 5*time.Second, durability); err != nil {
			t.Fatalf("ClaimAttempt att_c2_reap: %v", err)
		}
		clk.Advance(6 * time.Second)
		reaped, err := store.ReapExpiredLeases(ctx, poolID, 10, durability)
		if err != nil {
			t.Fatalf("ReapExpiredLeases after SCRIPT FLUSH: %v", err)
		}
		if len(reaped) != 1 || reaped[0] != "att_c2_reap" {
			t.Fatalf("ReapExpiredLeases returned %v, want [att_c2_reap]", reaped)
		}
		attReapKey, _ := redisstore.PoolAttemptKey(poolID, "att_c2_reap")
		if gotState := cluster.client.HGet(ctx, attReapKey, "state").Val(); gotState != "reconciling" {
			t.Fatalf("reaped attempt state=%q, want reconciling (never queued)", gotState)
		}

		// 5-8: budget_reserve, budget_release, budget_settle, reap_expired_reservations.
		if _, rem, err := store.BudgetReserve(ctx, budgetID, "resv_rel", 40, 10*time.Second, durability); err != nil || rem != 460 {
			t.Fatalf("BudgetReserve resv_rel rem=%d err=%v, want rem=460", rem, err)
		}
		if released, err := store.BudgetRelease(ctx, budgetID, "resv_rel", durability); err != nil || !released {
			t.Fatalf("BudgetRelease resv_rel released=%v err=%v", released, err)
		}
		if _, rem, err := store.BudgetReserve(ctx, budgetID, "resv_set", 100, 10*time.Second, durability); err != nil || rem != 400 {
			t.Fatalf("BudgetReserve resv_set rem=%d err=%v, want rem=400", rem, err)
		}
		if applied, spent, err := store.BudgetSettle(ctx, budgetID, "resv_set", 75, durability); err != nil || !applied || spent != 75 {
			t.Fatalf("BudgetSettle resv_set applied=%v spent=%d err=%v, want true/75", applied, spent, err)
		}
		if _, _, err := store.BudgetReserve(ctx, budgetID, "resv_exp", 30, 5*time.Second, durability); err != nil {
			t.Fatalf("BudgetReserve resv_exp: %v", err)
		}
		clk.Advance(6 * time.Second)
		reapedResv, err := store.ReapExpiredReservations(ctx, budgetID, 10, durability)
		if err != nil || reapedResv != 1 {
			t.Fatalf("ReapExpiredReservations count=%d err=%v, want 1", reapedResv, err)
		}

		// Verify final budget integrity: limit=500, spent=75, reserved=0.
		budKey, _ := redisstore.BudgetKey(budgetID)
		if reserved := cluster.client.HGet(ctx, budKey, "reserved").Val(); reserved != "0" {
			t.Fatalf("post-recovery reserved=%q, want 0", reserved)
		}
		if spent := cluster.client.HGet(ctx, budKey, "spent").Val(); spent != "75" {
			t.Fatalf("post-recovery spent=%q, want 75", spent)
		}

		// Verify pool scripts are reloaded on poolMaster and budget scripts on budMaster.
		budMaster, err := cluster.client.MasterForKey(ctx, budKey)
		if err != nil {
			t.Fatalf("MasterForKey(%q): %v", budKey, err)
		}
		poolExists, err := poolMaster.ScriptExists(ctx,
			redisstore.ClaimAttempt.SHA,
			redisstore.RenewLease.SHA,
			redisstore.CompleteAttempt.SHA,
			redisstore.ReapExpiredLeases.SHA,
		).Result()
		if err != nil {
			t.Fatalf("ScriptExists pool scripts: %v", err)
		}
		for i, ok := range poolExists {
			if !ok {
				t.Fatalf("pool script %d not reloaded in Valkey cache after NOSCRIPT", i)
			}
		}
		budExists, err := budMaster.ScriptExists(ctx,
			redisstore.BudgetReserve.SHA,
			redisstore.BudgetRelease.SHA,
			redisstore.BudgetSettle.SHA,
			redisstore.ReapExpiredReservations.SHA,
		).Result()
		if err != nil {
			t.Fatalf("ScriptExists budget scripts: %v", err)
		}
		for i, ok := range budExists {
			if !ok {
				t.Fatalf("budget script %d not reloaded in Valkey cache after NOSCRIPT", i)
			}
		}
	})

	t.Run("LiveServerZeroRestartAfterScriptFlush", func(t *testing.T) {
		requireDocker(t)
		cluster := startValkeyCluster3x3(t)
		oidc := startOIDCAuthServer(t)

		var seedAddr string
		for _, addr := range cluster.nodeAddrs {
			seedAddr = addr
			break
		}
		srv := startChefServer(t, "control,node,telemetry", oidc, "CHEF_REDIS_ADDR="+seedAddr)
		pidBefore := srv.pid()
		ctrlToken := oidc.mintToken(t, chaosControlAud, "ops-admin", 5*time.Minute, "control:write control:read")
		requireLivePlanes(t, srv.baseURL, ctrlToken)

		if err := cluster.client.ForEachMaster(t.Context(), func(mCtx context.Context, master *redis.Client) error {
			return master.ScriptFlush(mCtx).Err()
		}); err != nil {
			t.Fatalf("cluster SCRIPT FLUSH: %v", err)
		}

		if srv.pid() != pidBefore {
			t.Fatalf("chef-server PID changed from %d to %d; expected zero restart", pidBefore, srv.pid())
		}
		hc := newChaosHTTPClient(t, "chaos")
		status, _, raw := doChaosJSON(t.Context(), t, hc, http.MethodGet, srv.baseURL+"/v1/control/whoami", ctrlToken, nil, nil)
		if status != http.StatusOK {
			t.Fatalf("GET /v1/control/whoami after SCRIPT FLUSH = %d: %s", status, string(raw))
		}
	})
}
