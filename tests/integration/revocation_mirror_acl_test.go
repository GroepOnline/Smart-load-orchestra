//go:build integration

package integration

import (
	"context"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/authstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/tests/integration/harness"
)

func TestValkeyClusterRevocationMirrorAndACLs(t *testing.T) {
	cluster := harness.StartValkeyCluster(t)
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	controlClient := a14Client(t, cluster, "acl_control", cluster.Password(t, "acl_control"))
	execClient := a14Client(t, cluster, "acl_exec", cluster.Password(t, "acl_exec"))
	telemetryClient := a14Client(t, cluster, "acl_telemetry", cluster.Password(t, "acl_telemetry"))
	relayClient := a14Client(t, cluster, "acl_relay", cluster.Password(t, "acl_relay"))

	controlPin := redisstore.NewClusterPin(controlClient)
	execPin := redisstore.NewClusterPin(execClient)
	telemetryPin := redisstore.NewClusterPin(telemetryClient)
	relayPin := redisstore.NewClusterPin(relayClient)

	writePin := redisstore.Pin{Local: 1, Replicas: 0, Timeout: 2 * time.Second}
	controlStore, err := authstore.NewValkeyRevocationStore(authstore.ValkeyRevocationConfig{
		Slots:    controlPin,
		WritePin: writePin,
		Timeout:  2 * time.Second,
	})
	if err != nil {
		t.Fatalf("controlStore: %v", err)
	}
	execStore, err := authstore.NewValkeyRevocationStore(authstore.ValkeyRevocationConfig{
		Slots:    execPin,
		WritePin: writePin,
		Timeout:  2 * time.Second,
	})
	if err != nil {
		t.Fatalf("execStore: %v", err)
	}
	telemetryStore, err := authstore.NewValkeyRevocationStore(authstore.ValkeyRevocationConfig{
		Slots:    telemetryPin,
		WritePin: writePin,
		Timeout:  2 * time.Second,
	})
	if err != nil {
		t.Fatalf("telemetryStore: %v", err)
	}
	relayStore, err := authstore.NewValkeyRevocationStore(authstore.ValkeyRevocationConfig{
		Slots:    relayPin,
		WritePin: writePin,
		Timeout:  2 * time.Second,
	})
	if err != nil {
		t.Fatalf("relayStore: %v", err)
	}

	// Start read-only mirrors for node (acl_exec) and telemetry (acl_telemetry).
	nodeDenylist := auth.NewRevocationDenylist(auth.DefaultDenylistMaxEntries, nil)
	nodeSyncer, err := auth.NewRevocationSyncer(auth.RevocationSyncConfig{
		Store:          execStore,
		Denylist:       nodeDenylist,
		SyncInterval:   50 * time.Millisecond,
		StaleThreshold: 5 * time.Second,
	})
	if err != nil {
		t.Fatalf("nodeSyncer: %v", err)
	}
	if err := nodeSyncer.Hydrate(ctx); err != nil {
		t.Fatalf("node Hydrate: %v", err)
	}
	nodeSyncer.Start(ctx)
	t.Cleanup(func() { _ = nodeSyncer.Close() })

	telemetryDenylist := auth.NewRevocationDenylist(auth.DefaultDenylistMaxEntries, nil)
	telemetrySyncer, err := auth.NewRevocationSyncer(auth.RevocationSyncConfig{
		Store:          telemetryStore,
		Denylist:       telemetryDenylist,
		SyncInterval:   50 * time.Millisecond,
		StaleThreshold: 5 * time.Second,
	})
	if err != nil {
		t.Fatalf("telemetrySyncer: %v", err)
	}
	if err := telemetrySyncer.Hydrate(ctx); err != nil {
		t.Fatalf("telemetry Hydrate: %v", err)
	}
	telemetrySyncer.Start(ctx)
	t.Cleanup(func() { _ = telemetrySyncer.Close() })

	// 1. Control plane writes subject + jti revocations via real Lua scripts + WAITAOF.
	now := time.Now().UTC()
	revoked, ok, epoch1, err := controlStore.RevokeSubjectAt(ctx, "acct_cluster_1", 5*time.Minute, now)
	if err != nil || !ok || !revoked || epoch1 < 1 {
		t.Fatalf("RevokeSubjectAt = (%v, %v, %d, %v)", revoked, ok, epoch1, err)
	}
	ok, epoch2, err := controlStore.RevokeJTI(ctx, "sid_cluster_1", 5*time.Minute)
	if err != nil || !ok || epoch2 <= epoch1 {
		t.Fatalf("RevokeJTI = (%v, %d, %v); prev epoch=%d", ok, epoch2, err, epoch1)
	}

	// 2. Both read-only plane mirrors must observe the revocations within the sync window.
	deadline := harness.TestDeadline(3 * time.Second)
	for !nodeDenylist.IsRevoked("acct_cluster_1", "") ||
		!nodeDenylist.IsRevoked("", "sid_cluster_1") ||
		!telemetryDenylist.IsRevoked("acct_cluster_1", "") ||
		!telemetryDenylist.IsRevoked("", "sid_cluster_1") {
		if time.Now().After(deadline) {
			t.Fatalf("read-only mirrors did not converge: node=(%v,%v) telemetry=(%v,%v)",
				nodeDenylist.IsRevoked("acct_cluster_1", ""),
				nodeDenylist.IsRevoked("", "sid_cluster_1"),
				telemetryDenylist.IsRevoked("acct_cluster_1", ""),
				telemetryDenylist.IsRevoked("", "sid_cluster_1"),
			)
		}
		time.Sleep(25 * time.Millisecond)
	}

	// 3. Out-of-order resume/suspend timestamp ordering inside real Valkey Lua.
	older := now.Add(-10 * time.Second)
	newer := now.Add(10 * time.Second)
	cleared, ok, _, err := controlStore.UnrevokeSubjectAt(ctx, "acct_cluster_1", 5*time.Minute, older)
	if err != nil || !ok || cleared {
		t.Fatalf("older UnrevokeSubjectAt = (%v, %v, %v); want cleared=false", cleared, ok, err)
	}
	cleared, ok, _, err = controlStore.UnrevokeSubjectAt(ctx, "acct_cluster_1", 5*time.Minute, newer)
	if err != nil || !ok || !cleared {
		t.Fatalf("newer UnrevokeSubjectAt = (%v, %v, %v); want cleared=true", cleared, ok, err)
	}
	// Stale suspension older than newer resume must be ignored by watermark.
	revoked, ok, _, err = controlStore.RevokeSubjectAt(ctx, "acct_cluster_1", 5*time.Minute, now)
	if err != nil || !ok || revoked {
		t.Fatalf("stale RevokeSubjectAt after resume = (%v, %v, %v); want revoked=false", revoked, ok, err)
	}

	// 4. Shared webhook-id replay deduplication across control replicas.
	outcome, err := controlStore.CheckAndRecordWebhookID(ctx, "wh_cluster_1", 5*time.Minute)
	if err != nil || outcome != auth.WebhookReplayFresh {
		t.Fatalf("first CheckAndRecordWebhookID = (%v, %v); want fresh", outcome, err)
	}
	outcome, err = controlStore.CheckAndRecordWebhookID(ctx, "wh_cluster_1", 5*time.Minute)
	if err != nil || outcome != auth.WebhookReplayDuplicate {
		t.Fatalf("duplicate CheckAndRecordWebhookID = (%v, %v); want duplicate", outcome, err)
	}

	// 5. Least-privilege ACL enforcement: exec/telemetry cannot write; relay cannot read or write.
	if _, _, _, err := execStore.RevokeSubjectAt(ctx, "acct_denied", time.Minute, now); err == nil {
		t.Fatal("expected acl_exec write to {auth}:revocation:* to be denied by Valkey ACL")
	}
	if _, _, _, err := telemetryStore.RevokeSubjectAt(ctx, "acct_denied", time.Minute, now); err == nil {
		t.Fatal("expected acl_telemetry write to {auth}:revocation:* to be denied by Valkey ACL")
	}
	if _, err := relayStore.Epoch(ctx); err == nil {
		t.Fatal("expected acl_relay read of {auth}:revocation:epoch to be denied by Valkey ACL")
	}
}
