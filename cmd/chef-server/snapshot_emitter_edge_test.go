package main

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	controlsvc "github.com/GroepOnline/Smart-load-orchestra/internal/control"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	telemetryhttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/telemetry"
	"github.com/GroepOnline/Smart-load-orchestra/internal/telemetryapi"
)

func TestCollectPagesRejectsCyclingEmptyCursorsAndExcessPages(t *testing.T) {
	t.Run("control cycling empty pages", func(t *testing.T) {
		var calls int
		_, _, _, err := collectControlPages(context.Background(), 10, 10, func(_ context.Context, cursor string, _ int) (controlsvc.ListPage[domain.System], error) {
			calls++
			switch cursor {
			case "":
				return controlsvc.ListPage[domain.System]{NextCursor: "a"}, nil
			case "a":
				return controlsvc.ListPage[domain.System]{NextCursor: "b"}, nil
			case "b":
				return controlsvc.ListPage[domain.System]{NextCursor: "a"}, nil
			default:
				return controlsvc.ListPage[domain.System]{}, fmt.Errorf("unexpected cursor %q", cursor)
			}
		})
		if err == nil || !strings.Contains(err.Error(), "pagination cursor did not advance") {
			t.Fatalf("collectControlPages() err = %v; want cursor cycle error", err)
		}
		if calls != 3 {
			t.Fatalf("collectControlPages() calls = %d; want 3", calls)
		}
	})

	t.Run("telemetry cycling empty pages", func(t *testing.T) {
		var calls int
		a, b := "a", "b"
		_, _, _, err := collectTelemetryPages(context.Background(), 10, func(_ context.Context, cursor *string) ([]telemetryhttp.DecisionTrace, *string, error) {
			calls++
			cur := ""
			if cursor != nil {
				cur = *cursor
			}
			switch cur {
			case "":
				return nil, &a, nil
			case "a":
				return nil, &b, nil
			case "b":
				return nil, &a, nil
			default:
				return nil, nil, fmt.Errorf("unexpected cursor %q", cur)
			}
		})
		if err == nil || !strings.Contains(err.Error(), "pagination cursor did not advance") {
			t.Fatalf("collectTelemetryPages() err = %v; want cursor cycle error", err)
		}
		if calls != 3 {
			t.Fatalf("collectTelemetryPages() calls = %d; want 3", calls)
		}
	})

	t.Run("control unbounded distinct empty pages", func(t *testing.T) {
		var calls int
		_, _, _, err := collectControlPages(context.Background(), 5, 5, func(_ context.Context, _ string, _ int) (controlsvc.ListPage[domain.System], error) {
			calls++
			return controlsvc.ListPage[domain.System]{NextCursor: fmt.Sprintf("c-%d", calls)}, nil
		})
		if err == nil || !strings.Contains(err.Error(), "pagination exceeded page limit") {
			t.Fatalf("collectControlPages() err = %v; want page limit error", err)
		}
		if calls != snapshotCollectorMaxPages {
			t.Fatalf("collectControlPages() calls = %d; want %d", calls, snapshotCollectorMaxPages)
		}
	})

	t.Run("telemetry unbounded distinct empty pages", func(t *testing.T) {
		var calls int
		_, _, _, err := collectTelemetryPages(context.Background(), 5, func(_ context.Context, _ *string) ([]telemetryhttp.ActiveAttempt, *string, error) {
			calls++
			next := fmt.Sprintf("t-%d", calls)
			return nil, &next, nil
		})
		if err == nil || !strings.Contains(err.Error(), "pagination exceeded page limit") {
			t.Fatalf("collectTelemetryPages() err = %v; want page limit error", err)
		}
		if calls != snapshotCollectorMaxPages {
			t.Fatalf("collectTelemetryPages() calls = %d; want %d", calls, snapshotCollectorMaxPages)
		}
	})
}

func TestWireSnapshotPushDisablesWorkerWhenServicesMissing(t *testing.T) {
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
		Secrets:               []string{testSnapshotSigningSecret("missing-services-disable-worker!")},
		Interval:              10 * time.Millisecond,
		Timeout:               time.Second,
		AllowInsecureLoopback: true,
	}

	cases := []struct {
		name     string
		handlers planeHandlers
	}{
		{name: "both services nil", handlers: planeHandlers{}},
		{name: "control nil telemetry set", handlers: planeHandlers{telemetryService: &telemetryapi.Service{}}},
		{name: "control set telemetry nil", handlers: planeHandlers{controlService: &controlsvc.Service{}}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := tc.handlers
			if err := wireSnapshotPush(&h, cfg); err != nil {
				t.Fatalf("wireSnapshotPush() = %v; want nil", err)
			}
			if h.snapshotCollector != nil {
				t.Fatal("expected snapshotCollector to remain nil when control or telemetry service is missing")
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

	if got := requests.Load(); got != 0 {
		t.Fatalf("expected 0 HTTP requests when worker is disabled, got %d", got)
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
