package serverapp

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/webhook"
)

func TestWireSnapshotPushSplitPlaneOwnershipAndFailClosed(t *testing.T) {
	var requests atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		w.WriteHeader(http.StatusAccepted)
	}))
	defer srv.Close()

	cfg := snapshotPushConfig{
		Enabled:               true,
		Endpoint:              srv.URL + "/v1/projects/prod/provider-snapshots",
		ScopeKey:              "orchestra-eu",
		Secrets:               []string{testSnapshotSigningSecret("missing-services-fail-closed-32b")},
		Interval:              10 * time.Millisecond,
		Timeout:               time.Second,
		AllowInsecureLoopback: true,
	}

	entityStore := &stubSnapshotEntityReader{}

	t.Run("non-owner node plane skips cleanly without error", func(t *testing.T) {
		h := planeHandlers{snapshotEntityStore: entityStore, controlMaxPageLimit: 100}
		if err := wireSnapshotPush(&h, []string{domain.Node}, cfg); err != nil {
			t.Fatalf("wireSnapshotPush(node) = %v; want nil", err)
		}
		if h.snapshotEmitter != nil || h.snapshotCollector != nil {
			t.Fatal("expected snapshotEmitter and snapshotCollector to remain nil on non-owner plane")
		}
	})

	t.Run("single-plane telemetry wires cleanly without controlService", func(t *testing.T) {
		h := planeHandlers{snapshotEntityStore: entityStore, controlMaxPageLimit: 100}
		if err := wireSnapshotPush(&h, []string{domain.Telemetry}, cfg); err != nil {
			t.Fatalf("wireSnapshotPush(telemetry) = %v; want nil", err)
		}
		if h.snapshotEmitter == nil || h.snapshotCollector == nil {
			t.Fatal("expected snapshotEmitter and snapshotCollector to be wired on telemetry plane")
		}
	})

	t.Run("single-plane control wires cleanly without telemetryService", func(t *testing.T) {
		h := planeHandlers{snapshotEntityStore: entityStore, controlMaxPageLimit: 100}
		if err := wireSnapshotPush(&h, []string{domain.Control}, cfg); err != nil {
			t.Fatalf("wireSnapshotPush(control) = %v; want nil", err)
		}
		if h.snapshotEmitter == nil || h.snapshotCollector == nil {
			t.Fatal("expected snapshotEmitter and snapshotCollector to be wired on control plane")
		}
	})

	t.Run("explicit owner plane skips non-matching control plane", func(t *testing.T) {
		ownerCfg := cfg
		ownerCfg.OwnerPlane = domain.Telemetry
		h := planeHandlers{snapshotEntityStore: entityStore, controlMaxPageLimit: 100}
		if err := wireSnapshotPush(&h, []string{domain.Control}, ownerCfg); err != nil {
			t.Fatalf("wireSnapshotPush(control, owner=telemetry) = %v; want nil", err)
		}
		if h.snapshotEmitter != nil {
			t.Fatal("expected control replica to skip snapshot wiring when owner is telemetry")
		}
	})

	failCases := []struct {
		name     string
		handlers planeHandlers
		wantErr  error
		wantSub  string
	}{
		{name: "missing entity store", handlers: planeHandlers{}, wantErr: errSnapshotCollectorUnavailable},
		{
			name:     "entity store without control max_page_limit",
			handlers: planeHandlers{snapshotEntityStore: entityStore},
			wantSub:  "max_page_limit",
		},
	}
	for _, tc := range failCases {
		t.Run(tc.name, func(t *testing.T) {
			h := tc.handlers
			err := wireSnapshotPush(&h, []string{domain.Telemetry}, cfg)
			if tc.wantErr != nil {
				if !errors.Is(err, tc.wantErr) {
					t.Fatalf("wireSnapshotPush() = %v; want %v", err, tc.wantErr)
				}
			} else if err == nil || !strings.Contains(err.Error(), tc.wantSub) {
				t.Fatalf("wireSnapshotPush() = %v; want substring %q", err, tc.wantSub)
			}
			if h.snapshotEmitter != nil || h.snapshotCollector != nil {
				t.Fatal("expected snapshotEmitter and snapshotCollector to remain nil on fail-closed error")
			}

			workers := newBackgroundWorkerGroup(context.Background())
			defer func() {
				if err := workers.Shutdown(context.Background()); err != nil {
					t.Fatalf("workers.Shutdown: %v", err)
				}
			}()
			startSnapshotPushMaintenance(workers, nil, h)
			workers.mu.Lock()
			activeCount := len(workers.active)
			workers.mu.Unlock()
			if activeCount != 0 {
				t.Fatalf("expected 0 active snapshot push workers, got %d", activeCount)
			}
		})
	}

	t.Run("injected collector succeeds without entity store", func(t *testing.T) {
		h := planeHandlers{
			snapshotCollector: func(context.Context) (any, error) { return map[string]any{"ok": true}, nil },
		}
		if err := wireSnapshotPush(&h, []string{domain.Control}, cfg); err != nil {
			t.Fatalf("wireSnapshotPush(injected collector) = %v; want nil", err)
		}
		if h.snapshotEmitter == nil {
			t.Fatal("expected snapshotEmitter to be wired when collector is injected")
		}
	})

	if got := requests.Load(); got != 0 {
		t.Fatalf("expected 0 HTTP requests when wiring fails closed, got %d", got)
	}
}

func TestResolveSnapshotPushEndpointProjectValidation(t *testing.T) {
	cases := []struct {
		name    string
		rawURL  string
		project string
		wantURL string
		wantErr string
	}{
		{
			name:    "base URL with simple project",
			rawURL:  "https://status.example.invalid",
			project: "prod-fleet",
			wantURL: "https://status.example.invalid/v1/projects/prod-fleet/provider-snapshots",
		},
		{
			name:    "base URL with space in project avoids double escaping",
			rawURL:  "https://status.example.invalid",
			project: "team a",
			wantURL: "https://status.example.invalid/v1/projects/team%20a/provider-snapshots",
		},
		{
			name:    "base URL with unicode and percent avoids double escaping",
			rawURL:  "https://status.example.invalid",
			project: "café 100%",
			wantURL: "https://status.example.invalid/v1/projects/caf%C3%A9%20100%25/provider-snapshots",
		},
		{
			name:    "qualified URL matching project",
			rawURL:  "https://status.example.invalid/v1/projects/prod-fleet/provider-snapshots",
			project: "prod-fleet",
			wantURL: "https://status.example.invalid/v1/projects/prod-fleet/provider-snapshots",
		},
		{
			name:    "qualified URL with prefix matching escaped project",
			rawURL:  "https://status.example.invalid/api/v1/projects/team%20a/provider-snapshots/",
			project: "team a",
			wantURL: "https://status.example.invalid/api/v1/projects/team%20a/provider-snapshots/",
		},
		{
			name:    "qualified URL without separate project passes unchanged",
			rawURL:  "https://status.example.invalid/v1/projects/direct/provider-snapshots",
			project: "",
			wantURL: "https://status.example.invalid/v1/projects/direct/provider-snapshots",
		},
		{
			name:    "qualified URL mismatched project fails",
			rawURL:  "https://status.example.invalid/v1/projects/b/provider-snapshots",
			project: "a",
			wantErr: "does not match CHEF_STATUS_PUSH_PROJECT",
		},
		{
			name:    "qualified URL missing projects prefix fails when project set",
			rawURL:  "https://status.example.invalid/custom/provider-snapshots",
			project: "a",
			wantErr: "does not match CHEF_STATUS_PUSH_PROJECT",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := resolveSnapshotPushEndpoint(tc.rawURL, tc.project)
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("resolveSnapshotPushEndpoint(%q, %q) err = %v; want substring %q", tc.rawURL, tc.project, err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("resolveSnapshotPushEndpoint(%q, %q) = %v; want nil", tc.rawURL, tc.project, err)
			}
			if got != tc.wantURL {
				t.Fatalf("resolveSnapshotPushEndpoint(%q, %q) = %q; want %q", tc.rawURL, tc.project, got, tc.wantURL)
			}
		})
	}
}

func TestSnapshotPushRetryPolicyHonours503RetryAfter(t *testing.T) {
	secret := testSnapshotSigningSecret("retry-policy-503-retry-after-32b")
	secretFile := writeTestSecretFile(t, "retry.key", secret+"\n")

	t.Run("max attempts > 1 without retry policy fails closed", func(t *testing.T) {
		setValidSnapshotPushEnv(t, secretFile)
		t.Setenv("CHEF_STATUS_PUSH_MAX_ATTEMPTS", "2")
		_, err := loadSnapshotPushConfigFromEnv()
		if err == nil || !strings.Contains(err.Error(), "CHEF_STATUS_PUSH_RETRY_") {
			t.Fatalf("loadSnapshotPushConfigFromEnv() err = %v; want retry policy error", err)
		}
	})

	t.Run("503 with Retry-After delays before retrying", func(t *testing.T) {
		var attempts atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			if attempts.Add(1) == 1 {
				w.Header().Set("Retry-After", "1")
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			w.WriteHeader(http.StatusAccepted)
		}))
		defer srv.Close()

		cfg := snapshotPushConfig{
			Enabled:     true,
			Endpoint:    srv.URL + "/v1/projects/prod/provider-snapshots",
			ScopeKey:    "orchestra-eu",
			Secrets:     []string{secret},
			Interval:    time.Second,
			Timeout:     time.Second,
			MaxAttempts: 2,
			RetryPolicy: webhook.RetryPolicy{
				InitialBackoff: 5 * time.Millisecond,
				MaxBackoff:     20 * time.Millisecond,
				MaxRetryAfter:  40 * time.Millisecond,
			},
			AllowInsecureLoopback: true,
		}
		emitter, err := newSnapshotEmitterFromConfig(cfg)
		if err != nil {
			t.Fatalf("newSnapshotEmitterFromConfig: %v", err)
		}

		start := time.Now()
		res, err := emitter.Push(context.Background(), map[string]any{"ok": true})
		elapsed := time.Since(start)
		if err != nil {
			t.Fatalf("Push() = %v; want nil after retry", err)
		}
		if res.Attempts != 2 || res.StatusCode != http.StatusAccepted {
			t.Fatalf("Push() result = %+v; want Attempts=2 StatusCode=202", res)
		}
		if elapsed < 35*time.Millisecond {
			t.Fatalf("expected retry delay clamped to ~40ms Retry-After, got %s", elapsed)
		}
	})
}
