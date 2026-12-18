//go:build integration

package integration

import (
	"context"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/tests/integration/harness"
)

// TestM7ClusterScriptFlushAndZombieFence uses a dedicated disposable cluster,
// never the shared fixture or an address inherited from the environment.
func TestM7ClusterScriptFlushAndZombieFence(t *testing.T) {
	cluster := harness.StartValkeyCluster(t)
	admin := a14Client(t, cluster, cluster.AdminUser(), cluster.AdminPassword())
	exec := a14Client(t, cluster, "acl_exec", cluster.Password(t, "acl_exec"))
	clock := &integrationClock{now: time.Now().UTC()}
	store := a14Store(t, exec, clock)
	runM7ScriptFlushAndZombieFence(t, admin, store, clock, func(ctx context.Context) error {
		return admin.ForEachMaster(ctx, func(ctx context.Context, node *redis.Client) error {
			return flushAndProveEmpty(ctx, node)
		})
	})
}
