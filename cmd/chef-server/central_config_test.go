package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
)

func TestLoadOfflineContractCentralConfigOverlayAndFailClosed(t *testing.T) {
	dir := filepath.Join("..", "..", "configs", "bootstrap")

	t.Run("partial bindings fail closed without leaking token", func(t *testing.T) {
		t.Setenv("CHEF_CENTRAL_CONFIG_URL", "https://status.chefgroep.online")
		t.Setenv("CHEF_CENTRAL_CONFIG_TOKEN", "chef-secret-do-not-leak")
		t.Setenv("CHEF_CENTRAL_CONFIG_APP", "")
		t.Setenv("CHEF_CENTRAL_CONFIG_ENVIRONMENT", "")

		_, err := loadOfflineContractWithContext(context.Background(), dir)
		if err == nil {
			t.Fatal("expected error for partial central-config bindings")
		}
		if strings.Contains(err.Error(), "chef-secret-do-not-leak") {
			t.Fatalf("error leaked token: %v", err)
		}
	})

	t.Run("applies resolved central-config policy values", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/v1/extensions/central-config/apps/smart-load-orchestra/resolved" {
				http.NotFound(w, r)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("ETag", `"smart-load-orchestra:production:3"`)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"app":         "smart-load-orchestra",
				"displayName": "Smart Load Orchestra",
				"environment": "production",
				"revision":    3,
				"updatedAt":   "2026-12-31T16:30:00Z",
				"values": map[string]any{
					"policy.heartbeat_interval_ms": 6000,
					"policy.accept_ttl_ms":         26000,
					"policy.running_lease_ttl_ms":  40000,
					"policy.failover_budget_ms":    20000,
					"policy.reaper_interval_ms":    6000,
					"policy.self_fence_margin_ms":  5000,
					"policy.node_jwt_max_ttl_sec":  900,
				},
			})
		}))
		defer srv.Close()

		t.Setenv("CHEF_CENTRAL_CONFIG_URL", srv.URL)
		t.Setenv("CHEF_CENTRAL_CONFIG_APP", "smart-load-orchestra")
		t.Setenv("CHEF_CENTRAL_CONFIG_ENVIRONMENT", "production")
		t.Setenv("CHEF_CENTRAL_CONFIG_TOKEN", "chef-test-token")

		policy, err := loadOfflineContractWithContext(context.Background(), dir)
		if err != nil {
			t.Fatalf("loadOfflineContractWithContext: %v", err)
		}
		if policy.HeartbeatIntervalMS != 6000 || policy.RunningLeaseTTLMS != 40000 {
			t.Fatalf("unexpected overlaid offline contract: %+v", policy)
		}
	})
}
