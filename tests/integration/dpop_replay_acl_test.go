//go:build integration

package integration

import (
	"context"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/authstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/tests/integration/harness"
)

func TestValkeyClusterDPoPReplayACLsAndCrossReplica(t *testing.T) {
	cluster := harness.StartValkeyCluster(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	controlClient := a14Client(t, cluster, "acl_control", cluster.Password(t, "acl_control"))
	execClient := a14Client(t, cluster, "acl_exec", cluster.Password(t, "acl_exec"))
	telemetryClient := a14Client(t, cluster, "acl_telemetry", cluster.Password(t, "acl_telemetry"))
	relayClient := a14Client(t, cluster, "acl_relay", cluster.Password(t, "acl_relay"))

	controlPin := redisstore.NewClusterPin(controlClient)
	execPin := redisstore.NewClusterPin(execClient)
	telemetryPin := redisstore.NewClusterPin(telemetryClient)
	relayPin := redisstore.NewClusterPin(relayClient)

	const (
		ttl     = 130 * time.Second
		timeout = 500 * time.Millisecond
		jti     = "jti-cluster-acl-01"
		jkt     = "jkt-cluster-acl-01"
	)

	// Each plane role can execute atomic SET NX PX on its own plane namespace,
	// sibling replicas detect replays immediately, and planes remain isolated.
	planeCases := []struct {
		name  string
		plane string
		pin   redisstore.SlotClientProvider
	}{
		{name: "control", plane: domain.Control, pin: controlPin},
		{name: "node", plane: domain.Node, pin: execPin},
		{name: "telemetry", plane: domain.Telemetry, pin: telemetryPin},
	}
	for _, tc := range planeCases {
		t.Run(tc.name, func(t *testing.T) {
			replicaA, err := authstore.NewRedisDPoPReplayStore(authstore.RedisDPoPReplayConfig{
				Slots:   tc.pin,
				Plane:   tc.plane,
				TTL:     ttl,
				Timeout: timeout,
			})
			if err != nil {
				t.Fatalf("replicaA store: %v", err)
			}
			replicaB, err := authstore.NewRedisDPoPReplayStore(authstore.RedisDPoPReplayConfig{
				Slots:   tc.pin,
				Plane:   tc.plane,
				TTL:     ttl,
				Timeout: timeout,
			})
			if err != nil {
				t.Fatalf("replicaB store: %v", err)
			}
			if outcome, err := replicaA.CheckAndRecord(ctx, jti, jkt); err != nil || outcome != auth.DPoPReplayFresh {
				t.Fatalf("replicaA fresh = (%v, %v); want (DPoPReplayFresh, nil)", outcome, err)
			}
			if outcome, err := replicaB.CheckAndRecord(ctx, jti, jkt); err != nil || outcome != auth.DPoPReplayDuplicate {
				t.Fatalf("replicaB replay = (%v, %v); want (DPoPReplayDuplicate, nil)", outcome, err)
			}
		})
	}

	// Cross-plane and unauthorized role writes must be denied by Valkey ACLs.
	deniedCases := []struct {
		name  string
		plane string
		pin   redisstore.SlotClientProvider
	}{
		{name: "acl_exec_cannot_write_control", plane: domain.Control, pin: execPin},
		{name: "acl_telemetry_cannot_write_node", plane: domain.Node, pin: telemetryPin},
		{name: "acl_control_cannot_write_telemetry", plane: domain.Telemetry, pin: controlPin},
		{name: "acl_relay_cannot_write_control", plane: domain.Control, pin: relayPin},
	}
	for _, tc := range deniedCases {
		t.Run(tc.name, func(t *testing.T) {
			store, err := authstore.NewRedisDPoPReplayStore(authstore.RedisDPoPReplayConfig{
				Slots:   tc.pin,
				Plane:   tc.plane,
				TTL:     ttl,
				Timeout: timeout,
			})
			if err != nil {
				t.Fatalf("store: %v", err)
			}
			outcome, err := store.CheckAndRecord(ctx, "jti-denied", "jkt-denied")
			if err == nil || outcome != auth.DPoPReplayUnavailable {
				t.Fatalf("%s = (%v, %v); want (DPoPReplayUnavailable, NOPERM error)", tc.name, outcome, err)
			}
		})
	}
}
