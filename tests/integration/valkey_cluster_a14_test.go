//go:build integration

package integration

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/bootstrap"
	"github.com/GroepOnline/Smart-load-orchestra/internal/control"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/tests/integration/harness"
	"github.com/redis/go-redis/v9"
)

type integrationClock struct{ now time.Time }

func (c *integrationClock) Now() time.Time { return c.now }

func a14Client(t *testing.T, cluster *harness.ValkeyCluster, user, password string) *redis.ClusterClient {
	t.Helper()
	client := redis.NewClusterClient(&redis.ClusterOptions{
		Addrs:    cluster.Addrs(),
		Dialer:   cluster.Dial,
		Username: user,
		Password: password,
	})
	t.Cleanup(func() { _ = client.Close() })
	if err := client.Ping(t.Context()).Err(); err != nil {
		t.Fatalf("ping %s: %v", user, err)
	}
	return client
}

func a14Store(t *testing.T, client *redis.ClusterClient, clock *integrationClock) *redisstore.Store {
	t.Helper()
	store, err := redisstore.NewStore(redisstore.NewClusterPin(client), clock)
	if err != nil {
		t.Fatal(err)
	}
	return store
}

func a14Pin() redisstore.Pin {
	return redisstore.Pin{Local: 1, Timeout: 2 * time.Second}
}

func mustKey(t *testing.T, key string, err error) string {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
	return key
}

func keyMaker(t *testing.T) func(string, error) string {
	t.Helper()
	return func(key string, err error) string { return mustKey(t, key, err) }
}

func requireNoCrossSlot(t *testing.T, err error) {
	t.Helper()
	if err != nil && strings.Contains(strings.ToUpper(err.Error()), "CROSSSLOT") {
		t.Fatalf("unexpected CROSSSLOT: %v", err)
	}
}

// requireProvisionedACLRoles reads the ACL state straight from every node and
// fails when a canonical role is missing or disabled, or when Valkey's
// unrestricted `default` user is still enabled. It is the live-state half of
// the least-privilege proof: it asserts what the cluster actually provisioned
// instead of only what the harness declarations claim.
func requireProvisionedACLRoles(t *testing.T, cluster *harness.ValkeyCluster) {
	t.Helper()
	ctx := t.Context()
	published := cluster.PublishedAddrs()
	for i, port := range cluster.Ports() {
		node := redis.NewClient(&redis.Options{
			Addr:     published[i],
			Username: cluster.AdminUser(),
			Password: cluster.AdminPassword(),
		})
		t.Cleanup(func() { _ = node.Close() })
		lines, err := node.Do(ctx, "ACL", "LIST").StringSlice()
		if err != nil {
			t.Fatalf("ACL LIST on node %d: %v", port, err)
		}
		state := make(map[string]string, len(lines))
		for _, line := range lines {
			if fields := strings.Fields(line); len(fields) >= 3 && fields[0] == "user" {
				state[fields[1]] = fields[2]
			}
		}
		for _, role := range harness.CanonicalACLRoles {
			if state[role] != "on" {
				t.Fatalf("node %d canonical role %q state = %q, want on", port, role, state[role])
			}
		}
		if defaultState, ok := state["default"]; !ok || defaultState != "off" {
			t.Fatalf("node %d default user state = %q (present=%t), want off", port, defaultState, ok)
		}
	}
}

func TestA14ScriptsDurabilityPinAndFencing(t *testing.T) {
	cluster := sharedA14Cluster.Start(t)
	ctx := t.Context()
	mk := keyMaker(t)
	admin := a14Client(t, cluster, cluster.AdminUser(), cluster.AdminPassword())
	execClient := a14Client(t, cluster, "acl_exec", cluster.Password(t, "acl_exec"))
	controlClient := a14Client(t, cluster, "acl_control", cluster.Password(t, "acl_control"))
	relayClient := a14Client(t, cluster, "acl_relay", cluster.Password(t, "acl_relay"))
	clock := &integrationClock{now: time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)}
	execStore := a14Store(t, execClient, clock)
	controlStore := a14Store(t, controlClient, clock)
	pin := a14Pin()
	entityStore, err := redisstore.NewEntityStore(redisstore.NewClusterPin(controlClient), clock, pin)
	if err != nil {
		t.Fatal(err)
	}
	relayEntityStore, err := redisstore.NewEntityStore(redisstore.NewClusterPin(relayClient), clock, pin)
	if err != nil {
		t.Fatal(err)
	}
	leaseExp := func(ttl time.Duration) int64 {
		t.Helper()
		exp, err := execStore.LeaseExpiryMs(ttl)
		if err != nil {
			t.Fatal(err)
		}
		return exp
	}

	const poolID = "pa14"
	const sysID = "sysa14"
	const attemptA = "attempt-a"
	const attemptB = "attempt-b"
	const attemptNilFence = "attempt-nil-fence"
	ctr := mk(redisstore.PoolCtrKey(poolID))
	sys := mk(redisstore.PoolSystemKey(poolID, sysID))
	attA := mk(redisstore.PoolAttemptKey(poolID, attemptA))
	attB := mk(redisstore.PoolAttemptKey(poolID, attemptB))
	attNilFence := mk(redisstore.PoolAttemptKey(poolID, attemptNilFence))
	leases := mk(redisstore.PoolLeasesKey(poolID))
	if err := admin.HSet(ctx, sys, "status", "online", "err_streak", 0).Err(); err != nil {
		t.Fatal(err)
	}
	offeredLeaseExp := clock.now.Add(time.Minute).UnixMilli()
	if err := admin.HSet(ctx, attA, "state", "offered", "kind", "ci", "lease_exp", offeredLeaseExp).Err(); err != nil {
		t.Fatal(err)
	}
	if err := admin.HSet(ctx, attB, "state", "offered", "kind", "ci", "lease_exp", offeredLeaseExp).Err(); err != nil {
		t.Fatal(err)
	}
	if err := admin.HSet(ctx, attNilFence, "state", "claimed", "sys", sysID, "lease_exp", clock.now.Add(time.Minute).UnixMilli()).Err(); err != nil {
		t.Fatal(err)
	}
	if err := execStore.CompleteAttemptWithLegacyBudgetEvidence(ctx, poolID, sysID, attemptNilFence, 1, redisstore.OutcomeSucceeded, domain.OutcomeClassPassed, "missing fence", "", 1, nil, nil, "", pin); !errors.Is(err, redisstore.ErrFenceMismatch) {
		t.Fatalf("missing-fence complete error = %v, want ErrFenceMismatch", err)
	}

	fence, expiry, err := execStore.ClaimAttemptWithRecoveryAt(ctx, poolID, sysID, attemptA, leaseExp(20*time.Second), "", pin)
	requireNoCrossSlot(t, err)
	if err != nil {
		t.Fatalf("claim: %v", err)
	}
	wantExpiry := clock.now.Add(20 * time.Second).UnixMilli()
	if fence != 1 || expiry != wantExpiry {
		t.Fatalf("claim = fence %d expiry %d, want 1/%d", fence, expiry, wantExpiry)
	}
	if err := admin.HSet(ctx, sys, "status", "paused").Err(); err != nil {
		t.Fatal(err)
	}
	if _, err := execStore.RenewLeaseAt(ctx, poolID, sysID, attemptA, fence, leaseExp(30*time.Second), pin); !errors.Is(err, redisstore.ErrSystemNotOnline) {
		t.Fatalf("paused renew error = %v, want ErrSystemNotOnline", err)
	}
	if err := admin.HSet(ctx, sys, "status", "online").Err(); err != nil {
		t.Fatal(err)
	}
	clock.now = clock.now.Add(time.Second)
	renewed, err := execStore.RenewLeaseAt(ctx, poolID, sysID, attemptA, fence, leaseExp(30*time.Second), pin)
	requireNoCrossSlot(t, err)
	if err != nil {
		t.Fatalf("renew: %v", err)
	}
	if renewed != clock.now.Add(30*time.Second).UnixMilli() {
		t.Fatalf("renew expiry = %d", renewed)
	}
	if err := execStore.CompleteAttemptWithLegacyBudgetEvidence(ctx, poolID, sysID, attemptA, fence+1, redisstore.OutcomeSucceeded, domain.OutcomeClassPassed, "wrong fence", "", 1, nil, nil, "", pin); !errors.Is(err, redisstore.ErrFenceMismatch) {
		t.Fatalf("stale complete error = %v, want ErrFenceMismatch", err)
	}
	if err := execStore.CompleteAttemptWithLegacyBudgetEvidence(ctx, poolID, sysID, attemptA, fence, redisstore.OutcomeSucceeded, domain.OutcomeClassPassed, "proof", "", 1, nil, nil, "", pin); err != nil {
		t.Fatalf("complete: %v", err)
	}
	if state, err := admin.HGet(ctx, attA, "state").Result(); err != nil || state != "succeeded" {
		t.Fatalf("terminal state = %q, %v", state, err)
	}

	clock.now = clock.now.Add(time.Second)
	fenceB, _, err := execStore.ClaimAttemptWithRecoveryAt(ctx, poolID, sysID, attemptB, leaseExp(time.Second), "", pin)
	if err != nil {
		t.Fatalf("claim expiring attempt: %v", err)
	}
	clock.now = clock.now.Add(2 * time.Second)
	reaped, err := execStore.ReapExpiredLeases(ctx, poolID, 10, pin)
	requireNoCrossSlot(t, err)
	if err != nil {
		t.Fatalf("reap leases: %v", err)
	}
	if len(reaped) != 1 || reaped[0] != attemptB {
		t.Fatalf("reaped = %v, want [%s]", reaped, attemptB)
	}
	if err := execStore.CompleteAttemptWithLegacyBudgetEvidence(ctx, poolID, sysID, attemptB, fenceB, redisstore.OutcomeFailed, domain.OutcomeClassFailed, "stale holder", "", 1, nil, nil, "", pin); !errors.Is(err, redisstore.ErrFenceMismatch) {
		t.Fatalf("reaped stale complete error = %v, want ErrFenceMismatch", err)
	}

	syncedSystem := domain.System{
		Envelope: domain.Envelope{ID: "sysa14sync", SchemaVersion: domain.SchemaV1, Revision: 1},
		PoolID:   "pa14sync", Tier: 1, Resources: domain.Resources{CPUMillis: 1000, MemoryBytes: 1024},
		SupportedIsolation: []string{"moby-rootless"}, HandoffModes: []domain.HandoffMode{domain.HandoffJITEphemeral},
		Capabilities: []string{"linux"}, TrustPolicy: "trusted", MaxConcurrency: 1, Status: domain.SystemOnline,
	}
	if err := entityStore.SyncPoolSystem(ctx, syncedSystem, 1); err != nil {
		t.Fatalf("sync projection: %v", err)
	}
	syncedSystem.Status = domain.SystemDecommissioned
	if err := entityStore.SyncPoolSystem(ctx, syncedSystem, 1); err != nil {
		t.Fatalf("same-revision tombstone projection: %v", err)
	}
	tombstoneStatus, err := admin.HGet(ctx, mk(redisstore.PoolSystemKey(syncedSystem.PoolID, syncedSystem.ID)), "status").Result()
	if err != nil || tombstoneStatus != "decommissioned" {
		t.Fatalf("same-revision tombstone status = %q, %v", tombstoneStatus, err)
	}

	const offerPool = "pa14offer"
	offerSysKey := mk(redisstore.PoolSystemKey(offerPool, sysID))
	if err := admin.HSet(ctx, offerSysKey,
		"status", "online",
		"max_concurrency", 1,
		"capacity_cpu_millis", 1000,
		"capacity_memory_bytes", 1024,
		"capacity_disk_bytes", 128,
		"hm:jit_ephemeral", "1",
		"iso:moby-rootless", "1",
		"cap:linux", "1",
	).Err(); err != nil {
		t.Fatal(err)
	}
	offerIn := redisstore.OfferAttemptInput{
		PoolID: offerPool, SystemID: sysID, AttemptID: "offer-a", JobID: "job-offer-a",
		HandoffMode: domain.HandoffJITEphemeral, Isolation: "moby-rootless", EstimatedUnits: 1,
		Resources: domain.Resources{CPUMillis: 100, MemoryBytes: 100}, RequiredCapabilities: []string{"linux"}, AcceptTTL: time.Minute,
	}
	offer, err := execStore.OfferAttempt(ctx, offerIn, pin)
	requireNoCrossSlot(t, err)
	if err != nil {
		t.Fatalf("atomic offer: %v", err)
	}
	if offer.SystemID != sysID || offer.FenceToken != 1 || offer.LeaseExpiresAtMs != clock.now.Add(time.Minute).UnixMilli() {
		t.Fatalf("atomic offer = %+v", offer)
	}
	replay, err := execStore.OfferAttempt(ctx, offerIn, pin)
	requireNoCrossSlot(t, err)
	if err != nil || replay != offer {
		t.Fatalf("atomic offer replay = %+v, %v; want %+v", replay, err, offer)
	}
	full := offerIn
	full.AttemptID = "offer-b"
	full.JobID = "job-offer-b"
	if _, err := execStore.OfferAttempt(ctx, full, pin); !errors.Is(err, redisstore.ErrSystemAtCapacity) {
		t.Fatalf("capacity offer error = %v, want ErrSystemAtCapacity", err)
	}

	const budgetID = "ba14"
	budget := mk(redisstore.BudgetKey(budgetID))
	if err := admin.HSet(ctx, budget, "limit", 100, "spent", 0, "reserved", 0).Err(); err != nil {
		t.Fatal(err)
	}
	reserved, remaining, err := entityStore.ReserveBudget(ctx, budgetID, "resv-release", 40, clock.now.Add(time.Minute).UnixMilli())
	requireNoCrossSlot(t, err)
	if err != nil || reserved != 40 || remaining != 60 {
		t.Fatalf("reserve = %d/%d, %v", reserved, remaining, err)
	}
	ok, err := controlStore.BudgetRelease(ctx, budgetID, "resv-release", pin)
	if err != nil || !ok {
		t.Fatalf("release = %v, %v", ok, err)
	}
	ok, err = controlStore.BudgetRelease(ctx, budgetID, "resv-release", pin)
	if err != nil || ok {
		t.Fatalf("release replay = %v, %v", ok, err)
	}
	if _, _, err := entityStore.ReserveBudget(ctx, budgetID, "resv-settle", 30, clock.now.Add(time.Minute).UnixMilli()); err != nil {
		t.Fatalf("reserve settle: %v", err)
	}
	applied, spent, err := relayEntityStore.SettleBudget(ctx, budgetID, "resv-settle", 25)
	if err != nil || !applied || spent != 25 {
		t.Fatalf("settle = %v/%d, %v", applied, spent, err)
	}
	applied, spent, err = relayEntityStore.SettleBudget(ctx, budgetID, "resv-settle", 25)
	if err != nil || applied || spent != 25 {
		t.Fatalf("settle replay = %v/%d, %v", applied, spent, err)
	}
	if _, _, err := entityStore.ReserveBudget(ctx, budgetID, "resv-expire", 10, clock.now.Add(time.Second).UnixMilli()); err != nil {
		t.Fatalf("reserve expire: %v", err)
	}
	clock.now = clock.now.Add(2 * time.Second)
	count, err := controlStore.ReapExpiredReservations(ctx, budgetID, 10, pin)
	requireNoCrossSlot(t, err)
	if err != nil || count != 1 {
		t.Fatalf("reap reservations = %d, %v", count, err)
	}

	families := map[string][]string{
		"pool":   {mk(redisstore.PoolBase(poolID)), ctr, sys, attA, leases},
		"budget": {budget, mk(redisstore.BudgetReservationsKey(budgetID)), mk(redisstore.BudgetReservationExpiryKey(budgetID)), mk(redisstore.BudgetSettledKey(budgetID))},
		"tenant": {mk(redisstore.TenantKey("ta14"))},
		"event":  {mk(redisstore.EventStreamKey(0))},
		"log":    {mk(redisstore.LogKey("log-a14"))},
	}
	for family, keys := range families {
		var slot int64 = -1
		for _, key := range keys {
			got, err := admin.ClusterKeySlot(ctx, key).Result()
			if err != nil {
				t.Fatalf("slot %s: %v", key, err)
			}
			if slot == -1 {
				slot = got
			} else if got != slot {
				t.Fatalf("%s family key %q slot %d, want %d", family, key, got, slot)
			}
		}
	}
	if err := admin.MGet(ctx, "{pool:one}", "{bud:one}").Err(); err == nil || !strings.Contains(strings.ToUpper(err.Error()), "CROSSSLOT") {
		t.Fatalf("explicit cross-slot error = %v, want CROSSSLOT", err)
	}
}

func TestA14ACLLeastPrivilegeMatrix(t *testing.T) {
	cluster := sharedA14Cluster.Start(t)
	ctx := t.Context()
	mk := keyMaker(t)
	admin := a14Client(t, cluster, cluster.AdminUser(), cluster.AdminPassword())
	const poolID = "acl-pool"
	const budgetID = "acl-budget"
	poolKey := mk(redisstore.PoolCtrKey(poolID))
	budgetKey := mk(redisstore.BudgetKey(budgetID))
	cfgKey := "{cfg}:probe"
	authKey := "{auth}:jwks:probe"
	eventKey := mk(redisstore.EventStreamKey(0))
	logKey := mk(redisstore.LogKey("acl-log"))
	dlqKey := "{dlq:0}"
	if err := admin.HSet(ctx, poolKey, "seq", 1).Err(); err != nil {
		t.Fatal(err)
	}
	if err := admin.HSet(ctx, budgetKey, "limit", 5).Err(); err != nil {
		t.Fatal(err)
	}
	if err := admin.HSet(ctx, cfgKey, "state", "seed").Err(); err != nil {
		t.Fatal(err)
	}
	if err := admin.HSet(ctx, authKey, "kid", "seed").Err(); err != nil {
		t.Fatal(err)
	}
	if err := admin.HSet(ctx, logKey, "message", "probe").Err(); err != nil {
		t.Fatal(err)
	}
	const telemetryGroup = "acl-telemetry"
	if err := admin.XGroupCreateMkStream(ctx, eventKey, telemetryGroup, "$").Err(); err != nil {
		t.Fatal(err)
	}
	if err := admin.XAdd(ctx, &redis.XAddArgs{Stream: eventKey, Values: map[string]any{"kind": "telemetry-probe"}}).Err(); err != nil {
		t.Fatal(err)
	}

	// The harness disables Valkey's unrestricted `default` user on every node, so
	// the matrix below can only pass through the named roles declared in
	// harness.CanonicalACLRoles. Without this probe a deployment that leaves `default`
	// open would silently bypass every least-privilege assertion. The rules are
	// the harness's declaration of the A1.4 contract (no production ACL config
	// exists yet, see harness.CanonicalACLRoles); the probes therefore prove the declared
	// rules are enforced, not that the service provisions them.
	anonymous := redis.NewClusterClient(&redis.ClusterOptions{Addrs: cluster.Addrs(), Dialer: cluster.Dial})
	t.Cleanup(func() { _ = anonymous.Close() })
	if err := anonymous.Ping(ctx).Err(); err == nil || !strings.Contains(strings.ToUpper(err.Error()), "NOAUTH") {
		t.Fatalf("unauthenticated ping error = %v, want NOAUTH", err)
	}
	requireProvisionedACLRoles(t, cluster)

	tests := []struct {
		name      string
		user      string
		positive  func(context.Context, *redis.ClusterClient) error
		negatives []func(context.Context, *redis.ClusterClient) error
	}{
		{
			name: "control",
			user: "acl_control",
			positive: func(ctx context.Context, c *redis.ClusterClient) error {
				return c.Set(ctx, "{cfg}:bootstrap:probe", "ok", 0).Err()
			},
			negatives: []func(context.Context, *redis.ClusterClient) error{
				func(ctx context.Context, c *redis.ClusterClient) error {
					return c.HSet(ctx, authKey, "kid", "forbidden").Err()
				},
				func(ctx context.Context, c *redis.ClusterClient) error {
					return c.XAdd(ctx, &redis.XAddArgs{Stream: eventKey, Values: map[string]any{"kind": "bad"}}).Err()
				},
			},
		},
		{
			name: "exec",
			user: "acl_exec",
			positive: func(ctx context.Context, c *redis.ClusterClient) error {
				return c.HGet(ctx, cfgKey, "state").Err()
			},
			negatives: []func(context.Context, *redis.ClusterClient) error{
				func(ctx context.Context, c *redis.ClusterClient) error {
					return c.HSet(ctx, cfgKey, "state", "write").Err()
				},
				func(ctx context.Context, c *redis.ClusterClient) error { return c.HGet(ctx, budgetKey, "limit").Err() },
			},
		},
		{
			name: "telemetry",
			user: "acl_telemetry",
			positive: func(ctx context.Context, c *redis.ClusterClient) error {
				for _, probe := range []struct {
					key   string
					field string
				}{
					{cfgKey, "state"},
					{poolKey, "seq"},
					{budgetKey, "limit"},
					{logKey, "message"},
				} {
					if err := c.HGet(ctx, probe.key, probe.field).Err(); err != nil {
						return err
					}
				}
				streams, err := c.XReadGroup(ctx, &redis.XReadGroupArgs{
					Group:    telemetryGroup,
					Consumer: "probe",
					Streams:  []string{eventKey, ">"},
					Count:    1,
					Block:    time.Second,
				}).Result()
				if err != nil {
					return err
				}
				if len(streams) != 1 || len(streams[0].Messages) != 1 {
					return fmt.Errorf("telemetry consumed %d streams", len(streams))
				}
				if err := c.XAck(ctx, eventKey, telemetryGroup, streams[0].Messages[0].ID).Err(); err != nil {
					return err
				}
				if err := c.XAdd(ctx, &redis.XAddArgs{Stream: dlqKey, Values: map[string]any{"kind": "dlq-probe"}}).Err(); err != nil {
					return err
				}
				subDLQKey := "{dlq:sub_acl_probe}"
				if err := c.HSet(ctx, subDLQKey, "evt_1", `{"id":"evt_1"}`).Err(); err != nil {
					return err
				}
				if _, err := c.HGet(ctx, subDLQKey, "evt_1").Result(); err != nil {
					return err
				}
				if err := c.HDel(ctx, subDLQKey, "evt_1").Err(); err != nil {
					return err
				}
				ticketKey := "{tenant:acl-probe}:ws-ticket:probe"
				if err := c.Set(ctx, ticketKey, "ticket", 0).Err(); err != nil {
					return err
				}
				ticket, err := c.GetDel(ctx, ticketKey).Result()
				if err != nil {
					return err
				}
				if ticket != "ticket" {
					return fmt.Errorf("ticket readback = %q", ticket)
				}
				return nil
			},
			negatives: []func(context.Context, *redis.ClusterClient) error{
				func(ctx context.Context, c *redis.ClusterClient) error { return c.HSet(ctx, poolKey, "seq", 3).Err() },
				func(ctx context.Context, c *redis.ClusterClient) error { return c.HGet(ctx, authKey, "kid").Err() },
				func(ctx context.Context, c *redis.ClusterClient) error {
					return c.Set(ctx, eventKey, "overwrite", 0).Err()
				},
				func(ctx context.Context, c *redis.ClusterClient) error {
					return c.Set(ctx, dlqKey, "overwrite", 0).Err()
				},
			},
		},
		{
			name: "relay",
			user: "acl_relay",
			positive: func(ctx context.Context, c *redis.ClusterClient) error {
				if err := c.XAdd(ctx, &redis.XAddArgs{Stream: eventKey, Values: map[string]any{"kind": "probe"}}).Err(); err != nil {
					return err
				}
				relayDLQ := "{dlq:sub_relay_probe}"
				if err := c.HSet(ctx, relayDLQ, "evt_1", `{"id":"evt_1"}`).Err(); err != nil {
					return err
				}
				return c.HDel(ctx, relayDLQ, "evt_1").Err()
			},
			negatives: []func(context.Context, *redis.ClusterClient) error{
				func(ctx context.Context, c *redis.ClusterClient) error { return c.HGet(ctx, cfgKey, "state").Err() },
				func(ctx context.Context, c *redis.ClusterClient) error {
					return c.HSet(ctx, cfgKey, "state", "write").Err()
				},
				func(ctx context.Context, c *redis.ClusterClient) error {
					return c.XPending(ctx, eventKey, telemetryGroup).Err()
				},
				func(ctx context.Context, c *redis.ClusterClient) error { return c.HSet(ctx, poolKey, "seq", 4).Err() },
				func(ctx context.Context, c *redis.ClusterClient) error { return c.HGet(ctx, authKey, "kid").Err() },
			},
		},
		{
			name: "auth sync",
			user: "acl_auth_sync",
			positive: func(ctx context.Context, c *redis.ClusterClient) error {
				return c.HSet(ctx, authKey, "kid", "test-key").Err()
			},
			negatives: []func(context.Context, *redis.ClusterClient) error{
				func(ctx context.Context, c *redis.ClusterClient) error { return c.HGet(ctx, cfgKey, "state").Err() },
				func(ctx context.Context, c *redis.ClusterClient) error { return c.HGet(ctx, poolKey, "seq").Err() },
			},
		},
	}
	covered := make(map[string]bool, len(tests))
	for _, tt := range tests {
		if covered[tt.user] {
			t.Fatalf("ACL matrix declares role %q twice", tt.user)
		}
		covered[tt.user] = true
	}
	for _, role := range harness.CanonicalACLRoles {
		if !covered[role] {
			t.Fatalf("ACL matrix has no case for canonical role %q", role)
		}
	}
	if len(covered) != len(harness.CanonicalACLRoles) {
		t.Fatalf("ACL matrix covers %d roles, want the %d A1.4 roles %v", len(covered), len(harness.CanonicalACLRoles), harness.CanonicalACLRoles)
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client := a14Client(t, cluster, tt.user, cluster.Password(t, tt.user))
			if err := tt.positive(ctx, client); err != nil {
				t.Fatalf("positive probe denied: %v", err)
			}
			for i, negative := range tt.negatives {
				err := negative(ctx, client)
				if err == nil || !strings.Contains(strings.ToUpper(err.Error()), "NOPERM") {
					t.Fatalf("negative probe %d error = %v, want NOPERM", i, err)
				}
			}
		})
	}
}

// fixtureBootstrapKey uses the production `{cfg}` bootstrap key builder.
func fixtureBootstrapKey(parts ...string) string {
	key, err := redisstore.BootstrapKey(parts...)
	if err != nil {
		panic(err)
	}
	return key
}

// TestA14BootstrapImportFixtureRoundTrip runs internal/bootstrap.Import on the
// canonical fixtures and asserts three things against a real cluster: the
// imported Pool/System/Rule entities and the four config artifacts survive a
// write/readback through the acl_control role byte-equal, and the imported
// System ID plus its PoolID drive a real lease claim and completion.
//
// This test intentionally bypasses the production first-boot writer: it uses
// the production `{cfg}` key builder directly to prove import correctness,
// canonical key layout, control-role write permission, byte-equal persistence
// and the runtime flow on imported IDs. The writer and its recovery semantics
// are proven separately in the control-plane bootstrap activation tests.
func TestA14BootstrapImportFixtureRoundTrip(t *testing.T) {
	cluster := sharedA14Cluster.Start(t)
	ctx := t.Context()
	mk := keyMaker(t)
	control := a14Client(t, cluster, "acl_control", cluster.Password(t, "acl_control"))
	execClient := a14Client(t, cluster, "acl_exec", cluster.Password(t, "acl_exec"))
	clock := &integrationClock{now: time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)}
	execStore := a14Store(t, execClient, clock)
	pin := a14Pin()

	read := func(name string) []byte {
		data, err := os.ReadFile("../../internal/bootstrap/testdata/" + name)
		if err != nil {
			t.Fatal(err)
		}
		return data
	}
	result, err := bootstrap.Import(
		read("workflow-routing.json"),
		read("dynamic-ci-capacity-policy.json"),
		read("bootstrap-mapping.json"),
		time.Date(2026, 1, 5, 0, 0, 0, 0, time.UTC),
	)
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Pools) == 0 || len(result.Systems) == 0 || len(result.Rules) == 0 {
		t.Fatalf("empty bootstrap result: %+v", result)
	}
	writeEntity := func(kind domain.EntityKind, id string, value any) {
		payload, err := json.Marshal(value)
		if err != nil {
			t.Fatal(err)
		}
		key := fixtureBootstrapKey(string(kind), id)
		if err := control.Set(ctx, key, payload, 0).Err(); err != nil {
			t.Fatalf("write %s: %v", key, err)
		}
		stored, err := control.Get(ctx, key).Bytes()
		if err != nil {
			t.Fatalf("readback %s: %v", key, err)
		}
		if string(stored) != string(payload) {
			t.Fatalf("readback %s differs", key)
		}
	}
	for _, pool := range result.Pools {
		writeEntity(domain.KindPool, pool.ID, pool)
	}
	for _, system := range result.Systems {
		writeEntity(domain.KindSystem, system.ID, system)
	}
	for _, rule := range result.Rules {
		writeEntity(domain.KindRule, rule.ID, rule)
	}

	writeConfig := func(name string) {
		raw, err := os.ReadFile("../../configs/bootstrap/" + name)
		if err != nil {
			t.Fatal(err)
		}
		var envelope struct {
			ID string `json:"id"`
		}
		if err := json.Unmarshal(raw, &envelope); err != nil {
			t.Fatal(err)
		}
		key := fixtureBootstrapKey("config", strings.TrimSuffix(name, ".json"), envelope.ID)
		if err := control.Set(ctx, key, raw, 0).Err(); err != nil {
			t.Fatalf("write bootstrap config %s: %v", name, err)
		}
		stored, err := control.Get(ctx, key).Bytes()
		if err != nil || string(stored) != string(raw) {
			t.Fatalf("bootstrap config %s readback = %v/different", name, err)
		}
	}
	for _, name := range []string{"platform-policy.json", "adapter-type.json", "pool.json", "system.json", "execution-profile.json", "rule.json"} {
		writeConfig(name)
	}
	system := result.Systems[0]
	poolID := system.PoolID
	sysKey := mk(redisstore.PoolSystemKey(poolID, system.ID))
	if err := control.HSet(ctx, sysKey, "status", string(domain.SystemOnline), "err_streak", 0).Err(); err != nil {
		t.Fatalf("activate imported system: %v", err)
	}
	if status, err := control.HGet(ctx, sysKey, "status").Result(); err != nil || status != "online" {
		t.Fatalf("system status = %q, %v", status, err)
	}
	const attemptID = "bootstrap-attempt"
	attKey := mk(redisstore.PoolAttemptKey(poolID, attemptID))
	if err := control.HSet(ctx, attKey, "state", "offered", "kind", "ci", "lease_exp", clock.now.Add(time.Minute).UnixMilli()).Err(); err != nil {
		t.Fatal(err)
	}
	bootstrapExp, err := execStore.LeaseExpiryMs(20 * time.Second)
	if err != nil {
		t.Fatal(err)
	}
	fence, expiry, err := execStore.ClaimAttemptWithRecoveryAt(ctx, poolID, system.ID, attemptID, bootstrapExp, "", pin)
	if err != nil {
		t.Fatalf("claim imported system attempt: %v", err)
	}
	if expiry != clock.now.Add(20*time.Second).UnixMilli() {
		t.Fatalf("ARGV-derived lease expiry = %d", expiry)
	}
	if err := execStore.CompleteAttemptWithLegacyBudgetEvidence(ctx, poolID, system.ID, attemptID, fence, redisstore.OutcomeSucceeded, domain.OutcomeClassPassed, "bootstrap proof", "", 1, nil, nil, "", pin); err != nil {
		t.Fatalf("complete imported system attempt: %v", err)
	}
}

func TestA14ControlMutationJournalRealCluster(t *testing.T) {
	cluster := sharedA14Cluster.Start(t)
	ctx := t.Context()
	client := a14Client(t, cluster, cluster.AdminUser(), cluster.AdminPassword())
	clock := &integrationClock{now: time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)}
	entities, err := redisstore.NewEntityStore(redisstore.NewClusterPin(client), clock, a14Pin())
	if err != nil {
		t.Fatal(err)
	}
	id := "polp_01ARZ3NDEKTSV4RRFFQ69G5FA1"
	payload := json.RawMessage(`{"id":"` + id + `","revision":1,"name":"a14-journal"}`)
	if err := entities.Create(ctx, domain.KindPool, payload); err != nil {
		t.Fatal(err)
	}
	journal := json.RawMessage(`{"mutation_id":"mut_a14_1","event":{"id":"evt_a14_1"}}`)
	updated := json.RawMessage(`{"id":"` + id + `","revision":2,"name":"a14-journal-updated"}`)
	_, _, lifecycle, err := entities.LoadWithLifecycle(ctx, domain.KindPool, id)
	if err != nil || lifecycle != "1" {
		t.Fatalf("initial lifecycle=%q err=%v", lifecycle, err)
	}
	if _, err := entities.SaveWithJournal(ctx, domain.KindPool, updated, 1, "mut_a14_wrong_life", journal, time.Minute, "999"); err == nil {
		t.Fatal("wrong-incarnation SaveWithJournal succeeded")
	}
	rev, err := entities.SaveWithJournal(ctx, domain.KindPool, updated, 1, "mut_a14_1", journal, time.Minute, lifecycle)
	requireNoCrossSlot(t, err)
	if err != nil || rev != 2 {
		t.Fatalf("SaveWithJournal rev=%d err=%v", rev, err)
	}
	pending, err := entities.PendingEntityJournals(ctx, domain.KindPool, 10)
	requireNoCrossSlot(t, err)
	if err != nil || len(pending) != 1 || string(pending[0].Payload) != string(journal) {
		t.Fatalf("pending=%d err=%v", len(pending), err)
	}
	if err := entities.CompleteEntityJournal(ctx, domain.KindPool, "mut_a14_1"); err != nil {
		t.Fatal(err)
	}
	removeJournal := json.RawMessage(`{"mutation_id":"mut_a14_2","event":{"id":"evt_a14_2"}}`)
	if err := entities.RemoveWithJournal(ctx, domain.KindPool, id, 2, "mut_a14_2", removeJournal, time.Minute, lifecycle); err != nil {
		t.Fatal(err)
	}
	clock.now = clock.now.Add(2 * time.Minute)
	reaped, err := entities.ReapEntityJournals(ctx, domain.KindPool, 10)
	requireNoCrossSlot(t, err)
	if err != nil || reaped != 1 {
		t.Fatalf("reaped=%d err=%v", reaped, err)
	}
	if _, err := entities.LoadEntityJournal(ctx, domain.KindPool, "mut_a14_1"); !errors.Is(err, redisstore.ErrNotFound) {
		t.Fatalf("completed journal after reap err=%v", err)
	}
	if _, err := entities.LoadEntityJournal(ctx, domain.KindPool, "mut_a14_2"); err != nil {
		t.Fatalf("pending journal must survive reap: %v", err)
	}
}

// TestA14ControlMutationJournalServiceRecovery drives the mutation-journal
// recovery path through control.Service on a real Valkey cluster, instead of the
// store primitives: a pool update commits entity + journal atomically, its event
// never reaches the outbox (the post-commit crash point), the TTL expires, the
// reaper removes the completed journal, and a delete retried past that window
// must answer the documented 404 once the exactly-once window has closed.
//
// It also covers the reap rule that matters for recovery: a journal that has not
// been acknowledged as published must survive the TTL, otherwise an outage longer
// than the TTL would destroy the only record of an owed event.
func TestA14ControlMutationJournalServiceRecovery(t *testing.T) {
	cluster := sharedA14Cluster.Start(t)
	ctx := t.Context()
	controlClient := a14Client(t, cluster, "acl_control", cluster.Password(t, "acl_control"))
	clock := &integrationClock{now: time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)}
	pin := a14Pin()
	writePin := a14Pin()
	entities, err := redisstore.NewEntityStore(redisstore.NewClusterPin(controlClient), clock, writePin)
	if err != nil {
		t.Fatal(err)
	}
	leases, err := redisstore.NewExclusiveLeaseStore(redisstore.NewClusterPin(controlClient), clock, writePin)
	if err != nil {
		t.Fatal(err)
	}
	outbox, err := redisstore.NewOutboxStore(redisstore.NewClusterPin(controlClient), clock, 16, writePin)
	if err != nil {
		t.Fatal(err)
	}
	idem, err := redisstore.NewIdempotencyStore(redisstore.NewClusterPin(controlClient), clock, writePin)
	if err != nil {
		t.Fatal(err)
	}
	attempts := a14Store(t, controlClient, clock)
	ids, err := domain.NewULIDGenerator(clock, rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	validator, err := bootstrap.CompileSchemas("../../schemas")
	if err != nil {
		t.Fatal(err)
	}
	const journalTTL = time.Minute
	svc, err := control.NewService(control.Config{
		Planes:                     []string{domain.Control},
		SchemaCount:                20,
		IdemInflightTTL:            30 * time.Second,
		IdemDoneTTL:                10 * time.Second,
		MutationJournalTTL:         journalTTL,
		DefaultPageLimit:           20,
		MaxPageLimit:               100,
		EventShardCount:            16,
		DefaultDispatchMode:        domain.DispatchLive,
		DefaultDedupePolicy:        domain.DedupeNone,
		JobCancellationMaxAttempts: 3,
		ApprovalPolicy:             control.ApprovalPolicy{ReviewerScopes: []string{"control:approve"}},
		ILBPolicy: ilb.PolicyConfig{
			EWMADecay: 0.85, PeakDecay: 0.95, UCB1Mu: 0.5, DiscountGamma: 0.95,
			Weights:        ilb.Weights{Fit: 1, Load: 1, Pressure: 1, Latency: 1, Health: 1, Cost: 1},
			MaxErrorStreak: 3, FitSaturation: 2, MinEstimatedUnits: 1,
		},
	}, control.Dependencies{
		Entities: entities, Aux: entities, Leases: leases, Outbox: outbox,
		Idempotency: idem, Validator: validator, Clock: clock, IDs: ids,
		Attempts: attempts, AttemptPin: writePin,
	})
	if err != nil {
		t.Fatal(err)
	}
	_ = pin

	pool, _, err := svc.CreatePool(ctx, control.MutateOptions{IdempotencyKey: "a14-journal-create"}, domain.Pool{
		Name: "a14-journal", Tiers: []domain.PoolTier{{Tier: 1, Placement: domain.PlacementSpread}},
	})
	if err != nil {
		t.Fatal(err)
	}
	// Inside the window: a retried delete is answered from the journal.
	del := control.MutateOptions{Precondition: control.Precondition{IfMatch: ptrString(`"rev-1"`)}}
	if err := svc.DeletePool(ctx, pool.ID, del); err != nil {
		t.Fatalf("delete: %v", err)
	}
	if err := svc.DeletePool(ctx, pool.ID, del); err != nil {
		t.Fatalf("replay inside the window: %v", err)
	}
	// Let the TTL elapse and run the server's own maintenance pass, which is what
	// the reaper is wired to. The completed journal is removed.
	clock.now = clock.now.Add(2 * journalTTL)
	if _, err := svc.ReapMutationJournals(ctx, 100); err != nil {
		t.Fatalf("reap: %v", err)
	}
	err = svc.DeletePool(ctx, pool.ID, del)
	ce, ok := control.AsControlError(err)
	if !ok || ce.StatusHint != 404 || ce.Code != control.ErrCodeNotFound {
		t.Fatalf("delete retried past the journal TTL = %v, want the documented 404 %s", err, control.ErrCodeNotFound)
	}
}

// TestA14ControlMutationJournalPendingSurvivesTTL proves on a real cluster that
// a pending (never acknowledged) journal is not reaped, so an outage longer than
// the TTL cannot destroy the only record of an owed event.
func TestA14ControlMutationJournalPendingSurvivesTTL(t *testing.T) {
	cluster := sharedA14Cluster.Start(t)
	ctx := t.Context()
	client := a14Client(t, cluster, cluster.AdminUser(), cluster.AdminPassword())
	clock := &integrationClock{now: time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)}
	entities, err := redisstore.NewEntityStore(redisstore.NewClusterPin(client), clock, a14Pin())
	if err != nil {
		t.Fatal(err)
	}
	id := "polp_01ARZ3NDEKTSV4RRFFQ69G5FA9"
	if err := entities.Create(ctx, domain.KindPool, json.RawMessage(`{"id":"`+id+`","revision":1,"name":"a14-pending"}`)); err != nil {
		t.Fatal(err)
	}
	journal := json.RawMessage(`{"version":1,"mutation_id":"mut_a14_pending","op":"put","kind":"pool","entity_id":"` + id + `","next_revision":2,"event":{"id":"evt_a14_pending"}}`)
	_, _, pendingLifecycle, err := entities.LoadWithLifecycle(ctx, domain.KindPool, id)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := entities.SaveWithJournal(ctx, domain.KindPool, json.RawMessage(`{"id":"`+id+`","revision":2,"name":"a14-pending-2"}`), 1, "mut_a14_pending", journal, time.Minute, pendingLifecycle); err != nil {
		t.Fatal(err)
	}
	clock.now = clock.now.Add(2 * time.Minute)
	reaped, err := entities.ReapEntityJournals(ctx, domain.KindPool, 10)
	requireNoCrossSlot(t, err)
	if err != nil {
		t.Fatal(err)
	}
	if reaped != 0 {
		t.Fatalf("reaped=%d, want 0: a pending journal must not be reaped", reaped)
	}
	if _, err := entities.LoadEntityJournal(ctx, domain.KindPool, "mut_a14_pending"); err != nil {
		t.Fatalf("pending journal must survive the TTL: %v", err)
	}
}

func TestA14SharedResetIsolationProbe(t *testing.T) {
	var before map[string][]string

	t.Run("write contamination", func(t *testing.T) {
		cluster := sharedA14Cluster.Start(t)
		ctx := t.Context()
		client := a14Client(t, cluster, cluster.AdminUser(), cluster.AdminPassword())
		tag := "{a14-reset-probe}"
		canary := tag + ":canary"
		stream := tag + ":stream"
		if err := client.Set(ctx, canary, "contamination", 0).Err(); err != nil {
			t.Fatal(err)
		}
		if err := client.XAdd(ctx, &redis.XAddArgs{Stream: stream, Values: map[string]string{"field": "value"}}).Err(); err != nil {
			t.Fatal(err)
		}
		if err := client.XGroupCreateMkStream(ctx, stream, "reset-probe-group", "0").Err(); err != nil {
			t.Fatal(err)
		}
		before = sharedACLState(t, cluster)
	})

	t.Run("acquisition resets contamination", func(t *testing.T) {
		cluster := sharedA14Cluster.Start(t)
		ctx := t.Context()
		client := a14Client(t, cluster, cluster.AdminUser(), cluster.AdminPassword())
		tag := "{a14-reset-probe}"
		canary := tag + ":canary"
		stream := tag + ":stream"
		keys, err := client.Exists(ctx, canary, stream).Result()
		if err != nil {
			t.Fatalf("read canary keys after reset: %v", err)
		}
		if keys != 0 {
			t.Fatalf("reset left %d canary keys", keys)
		}
		after := sharedACLState(t, cluster)
		for addr, beforeLines := range before {
			if !slices.Equal(after[addr], beforeLines) {
				t.Fatalf("ACL state on %s changed across reset", addr)
			}
		}
	})
}

func sharedACLState(t *testing.T, cluster *harness.ValkeyCluster) map[string][]string {
	t.Helper()
	published := cluster.PublishedAddrs()
	state := make(map[string][]string, len(published))
	for _, addr := range published {
		node := redis.NewClient(&redis.Options{
			Addr:     addr,
			Username: cluster.AdminUser(),
			Password: cluster.AdminPassword(),
		})
		lines, err := node.Do(t.Context(), "ACL", "LIST").StringSlice()
		if err != nil {
			_ = node.Close()
			t.Fatal(err)
		}
		if err := node.Close(); err != nil {
			t.Fatal(err)
		}
		sort.Strings(lines)
		state[addr] = lines
	}
	return state
}

func ptrString(s string) *string { return &s }
