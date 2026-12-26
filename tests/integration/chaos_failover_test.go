//go:build integration

package integration

import (
	"context"
	_ "embed"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/redis/go-redis/v9/maintnotifications"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/tests/integration/harness"
)

//go:embed testdata/m7_valkey_failover.sh
var m7FailoverScript string

// TestM7ValkeyReplicaTakeover runs without Docker host ports or any production
// endpoints. All commands are scoped to the six loopback-only fixture children.
func TestM7ValkeyReplicaTakeover(t *testing.T) {
	const passed = "M7 Valkey replica takeover verified:"
	c, err := testcontainers.Run(t.Context(), harness.ValkeyTestImage,
		testcontainers.WithEntrypoint("sh", "-ec"),
		testcontainers.WithCmd(m7FailoverScript+"\ncleanup\ntrap - EXIT\nexec tail -f /dev/null"),
		testcontainers.WithWaitStrategyAndDeadline(120*time.Second, wait.ForLog(passed).WithStartupTimeout(120*time.Second)),
	)
	if c != nil {
		t.Cleanup(func() {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
			defer cancel()
			if err := c.Terminate(ctx, testcontainers.StopTimeout(0)); err != nil {
				t.Errorf("terminate disposable Valkey takeover fixture: %v", err)
			}
		})
	}
	if err != nil {
		t.Fatal(err)
	}
}

// TestClusterPinChaosFailover kills a slot primary in a real 6-node Valkey
// Cluster while ClusterStateReloadInterval is pinned to the 60s go-redis
// default, proving ClusterPin.Run (with WAITAOF), RangeByScore, Cmdable, and
// ScanSlot recover onto the promoted replica in under 5 seconds.
func TestClusterPinChaosFailover(t *testing.T) {
	cluster := harness.StartValkeyFailoverCluster(t)
	ctx := t.Context()

	client := redis.NewClusterClient(&redis.ClusterOptions{
		Addrs:                      cluster.Addrs(),
		Dialer:                     cluster.Dial,
		Username:                   cluster.AdminUser(),
		Password:                   cluster.AdminPassword(),
		ClusterStateReloadInterval: 60 * time.Second,
		DialTimeout:                500 * time.Millisecond,
		ReadTimeout:                1 * time.Second,
		WriteTimeout:               1 * time.Second,
		MaintNotificationsConfig:   &maintnotifications.Config{Mode: maintnotifications.ModeDisabled},
	})
	t.Cleanup(func() { _ = client.Close() })

	pin := redisstore.NewClusterPin(client)
	clock := &integrationClock{now: time.Now().UTC()}
	store, err := redisstore.NewStore(pin, clock)
	if err != nil {
		t.Fatal(err)
	}

	const poolID = "pool-chaos-failover"
	const sysID = "sys-chaos-failover"
	const att1 = "att-before-kill"
	const att2 = "att-after-kill"

	sysKey, err := redisstore.PoolSystemKey(poolID, sysID)
	if err != nil {
		t.Fatal(err)
	}
	leasesKey, err := redisstore.PoolLeasesKey(poolID)
	if err != nil {
		t.Fatal(err)
	}
	slotPrefix, err := redisstore.PoolCtrKey(poolID)
	if err != nil {
		t.Fatal(err)
	}
	scanKey := slotPrefix + ":scan-probe"

	entities, err := redisstore.NewEntityStore(pin, clock, redisstore.Pin{})
	if err != nil {
		t.Fatal(err)
	}
	cmdable, err := pin.Cmdable(ctx, sysKey)
	if err != nil {
		t.Fatalf("Cmdable before failover: %v", err)
	}
	if _, ok := cmdable.(*redis.ClusterClient); !ok {
		t.Fatalf("Cmdable returned %T, want *redis.ClusterClient", cmdable)
	}
	disk := int64(1 << 30)
	if err := entities.SyncPoolSystem(ctx, domain.System{
		Envelope:           domain.Envelope{ID: sysID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: clock.Now(), UpdatedAt: clock.Now()},
		PoolID:             poolID,
		Tier:               1,
		Resources:          domain.Resources{CPUMillis: 1000, MemoryBytes: 512 << 20, DiskBytes: &disk},
		SupportedIsolation: []string{"moby-rootless"},
		HandoffModes:       []domain.HandoffMode{domain.HandoffJITEphemeral},
		MaxConcurrency:     4,
		Status:             domain.SystemOnline,
	}, 1); err != nil {
		t.Fatalf("SyncPoolSystem before failover: %v", err)
	}
	if err := cmdable.Set(ctx, scanKey, "present", 0).Err(); err != nil {
		t.Fatal(err)
	}

	prePin := redisstore.Pin{Local: 1, Replicas: 1, Timeout: 2 * time.Second}
	if _, err := store.OfferAttempt(ctx, redisstore.OfferAttemptInput{
		PoolID: poolID, SystemID: sysID, AttemptID: att1, JobID: "job-1", BudgetID: "bud-1",
		HandoffMode: domain.HandoffJITEphemeral, Isolation: "moby-rootless", EstimatedUnits: 1,
		Resources: domain.Resources{CPUMillis: 100, MemoryBytes: 64 << 20}, AcceptTTL: 5 * time.Second,
	}, prePin); err != nil {
		t.Fatalf("pre-failover OfferAttempt with WAITAOF 1 1: %v", err)
	}
	leaseExp, err := store.LeaseExpiryMs(5 * time.Second)
	if err != nil {
		t.Fatal(err)
	}
	fence1, _, err := store.ClaimAttemptWithRecoveryAt(ctx, poolID, sysID, att1, leaseExp, "", prePin)
	if err != nil || fence1 != 1 {
		t.Fatalf("pre-failover ClaimAttempt fence=%d err=%v", fence1, err)
	}
	if _, err := store.OfferAttempt(ctx, redisstore.OfferAttemptInput{
		PoolID: poolID, SystemID: sysID, AttemptID: att2, JobID: "job-2", BudgetID: "bud-1",
		HandoffMode: domain.HandoffJITEphemeral, Isolation: "moby-rootless", EstimatedUnits: 1,
		Resources: domain.Resources{CPUMillis: 100, MemoryBytes: 64 << 20}, AcceptTTL: 15 * time.Second,
	}, prePin); err != nil {
		t.Fatalf("pre-failover OfferAttempt att2 with WAITAOF 1 1: %v", err)
	}
	if members, err := pin.RangeByScore(ctx, leasesKey, leaseExp+1000, 10); err != nil || len(members) == 0 {
		t.Fatalf("pre-failover RangeByScore=%v err=%v", members, err)
	}
	if keys, err := pin.ScanSlot(ctx, slotPrefix, slotPrefix+":*", 10); err != nil || len(keys) != 1 || keys[0] != scanKey {
		t.Fatalf("pre-failover ScanSlot=%v err=%v, want [%s]", keys, err, scanKey)
	}

	oldMaster, err := client.MasterForKey(ctx, sysKey)
	if err != nil {
		t.Fatalf("resolve pre-failover master: %v", err)
	}
	oldAddr := oldMaster.Options().Addr

	// Kill the slot primary while ClusterStateReloadInterval is 60 seconds.
	if err := cluster.KillNode(ctx, oldAddr); err != nil {
		t.Fatalf("kill slot primary %s: %v", oldAddr, err)
	}
	failoverStart := time.Now()
	const recoveryBudget = 5 * time.Second
	deadline := failoverStart.Add(recoveryBudget)

	postPin := redisstore.Pin{Local: 1, Replicas: 0, Timeout: 2 * time.Second}
	var recovered bool
	var lastErr error
	for time.Now().Before(deadline) {
		iterCtx, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
		newExp, expErr := store.LeaseExpiryMs(5 * time.Second)
		if expErr != nil {
			cancel()
			t.Fatal(expErr)
		}
		if _, err := store.RenewLeaseAt(iterCtx, poolID, sysID, att1, fence1, newExp, postPin); err != nil {
			lastErr = err
			cancel()
			time.Sleep(100 * time.Millisecond)
			continue
		}
		// Verify RangeByScore, Cmdable (keyed read + pipeline), and ScanSlot all succeed on the promoted primary.
		if members, err := pin.RangeByScore(iterCtx, leasesKey, newExp+1000, 10); err != nil || len(members) == 0 {
			lastErr = err
			cancel()
			time.Sleep(100 * time.Millisecond)
			continue
		}
		c, err := pin.Cmdable(iterCtx, sysKey)
		if err != nil {
			lastErr = err
			cancel()
			time.Sleep(100 * time.Millisecond)
			continue
		}
		pipe := c.Pipeline()
		statusCmd := pipe.HGet(iterCtx, sysKey, "status")
		probeCmd := pipe.Get(iterCtx, scanKey)
		if _, err := pipe.Exec(iterCtx); err != nil {
			lastErr = err
			cancel()
			time.Sleep(100 * time.Millisecond)
			continue
		}
		if statusCmd.Val() != "online" || probeCmd.Val() != "present" {
			cancel()
			t.Fatalf("post-failover pipeline mismatch status=%q probe=%q", statusCmd.Val(), probeCmd.Val())
		}
		scanned, err := pin.ScanSlot(iterCtx, slotPrefix, slotPrefix+":*", 10)
		if err != nil || len(scanned) != 1 || scanned[0] != scanKey {
			lastErr = err
			cancel()
			time.Sleep(100 * time.Millisecond)
			continue
		}
		// Also execute a brand-new ClusterPin.Run write with WAITAOF on the promoted primary.
		if fence2, _, err := store.ClaimAttemptWithRecoveryAt(iterCtx, poolID, sysID, att2, newExp, "", postPin); err != nil || fence2 != 2 {
			lastErr = err
			cancel()
			time.Sleep(100 * time.Millisecond)
			continue
		}
		cancel()
		recovered = true
		break
	}
	elapsed := time.Since(failoverStart)
	if !recovered {
		t.Fatalf("slot did not recover within %s after killing primary %s (elapsed=%s, lastErr=%v)", recoveryBudget, oldAddr, elapsed, lastErr)
	}
	if elapsed >= recoveryBudget {
		t.Fatalf("recovery took %s, want < %s", elapsed, recoveryBudget)
	}
	newMaster, err := client.MasterForKey(ctx, sysKey)
	if err != nil {
		t.Fatalf("resolve post-failover master: %v", err)
	}
	if newMaster.Options().Addr == oldAddr {
		t.Fatalf("post-failover master remained %s, expected promoted replica", oldAddr)
	}
	t.Logf("ClusterPin chaos failover recovered from %s -> %s in %s (budget %s, reload interval 60s)",
		oldAddr, newMaster.Options().Addr, elapsed, recoveryBudget)
}
