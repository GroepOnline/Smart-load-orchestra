//go:build integration

package integration

import (
	"context"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/redis/go-redis/v9"
	"github.com/testcontainers/testcontainers-go"
)

// TestM7ClusterScriptFlushAndZombieFence uses a dedicated disposable cluster,
// never the shared fixture or an address inherited from the environment.
func TestM7ClusterScriptFlushAndZombieFence(t *testing.T) {
	cluster := startValkeyCluster(t)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		if err := cluster.container.Terminate(ctx, testcontainers.StopTimeout(time.Second)); err != nil {
			t.Errorf("terminate disposable M7 cluster: %v", err)
		}
	})
	admin := a14Client(t, cluster, cluster.adminUser, cluster.adminPassword)
	exec := a14Client(t, cluster, "acl_exec", cluster.password(t, "acl_exec"))
	clock := &integrationClock{now: time.Now().UTC()}
	store := a14Store(t, exec, clock)
	runM7ScriptFlushAndZombieFence(t, admin, store, clock, func(ctx context.Context) error {
		return admin.ForEachMaster(ctx, func(ctx context.Context, node *redis.Client) error {
			return flushAndProveEmpty(ctx, node)
		})
	})
}
