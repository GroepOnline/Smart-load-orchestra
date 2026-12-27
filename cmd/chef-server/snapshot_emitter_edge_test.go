package main

import (
	"context"
	"errors"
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
	"github.com/GroepOnline/Smart-load-orchestra/internal/webhook"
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
		if calls != 5 {
			t.Fatalf("collectControlPages() calls = %d; want 5", calls)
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
		if calls != 5 {
			t.Fatalf("collectTelemetryPages() calls = %d; want 5", calls)
		}
	})
}

func TestWireSnapshotPushFailsClosedWhenServicesMissing(t *testing.T) {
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

	cases := []struct {
		name     string
		handlers planeHandlers
		wantErr  error
		wantSub  string
	}{
		{name: "both services nil", handlers: planeHandlers{}, wantErr: errSnapshotCollectorUnavailable},
		{name: "control nil telemetry set", handlers: planeHandlers{telemetryService: &telemetryapi.Service{}}, wantErr: errSnapshotCollectorUnavailable},
		{name: "control set telemetry nil", handlers: planeHandlers{controlService: &controlsvc.Service{}}, wantErr: errSnapshotCollectorUnavailable},
		{
			name: "services set without control max_page_limit",
			handlers: planeHandlers{
				controlService:   &controlsvc.Service{},
				telemetryService: &telemetryapi.Service{},
			},
			wantSub: "max_page_limit",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := tc.handlers
			err := wireSnapshotPush(&h, cfg)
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

	t.Run("injected collector succeeds without control or telemetry services", func(t *testing.T) {
		h := planeHandlers{
			snapshotCollector: func(context.Context) (any, error) { return map[string]any{"ok": true}, nil },
		}
		if err := wireSnapshotPush(&h, cfg); err != nil {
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

type maxPageLimitControlReader struct {
	maxLimit int
	systems  []domain.System
	pools    []domain.Pool
	jobs     []domain.Job
	calls    int
}

func (r *maxPageLimitControlReader) checkLimit(limit int) error {
	r.calls++
	if limit < 1 || limit > r.maxLimit {
		return fmt.Errorf("limit must be between 1 and %d", r.maxLimit)
	}
	return nil
}

func (r *maxPageLimitControlReader) ListSystems(_ context.Context, cursor string, limit int) (controlsvc.ListPage[domain.System], error) {
	if err := r.checkLimit(limit); err != nil {
		return controlsvc.ListPage[domain.System]{}, err
	}
	return slicePage(r.systems, cursor, limit), nil
}

func (r *maxPageLimitControlReader) ListPools(_ context.Context, cursor string, limit int) (controlsvc.ListPage[domain.Pool], error) {
	if err := r.checkLimit(limit); err != nil {
		return controlsvc.ListPage[domain.Pool]{}, err
	}
	return slicePage(r.pools, cursor, limit), nil
}

func (r *maxPageLimitControlReader) ListJobs(_ context.Context, _ controlsvc.JobListFilter, cursor string, limit int) (controlsvc.ListPage[domain.Job], error) {
	if err := r.checkLimit(limit); err != nil {
		return controlsvc.ListPage[domain.Job]{}, err
	}
	return slicePage(r.jobs, cursor, limit), nil
}

func slicePage[T any](all []T, cursor string, limit int) controlsvc.ListPage[T] {
	start := 0
	if cursor != "" {
		_, _ = fmt.Sscanf(cursor, "idx:%d", &start)
	}
	if start >= len(all) {
		return controlsvc.ListPage[T]{}
	}
	end := min(start+limit, len(all))
	var next string
	if end < len(all) {
		next = fmt.Sprintf("idx:%d", end)
	}
	return controlsvc.ListPage[T]{Items: all[start:end], NextCursor: next}
}

func TestFleetSnapshotCollectorRespectsControlMaxPageLimit(t *testing.T) {
	ctrl := &maxPageLimitControlReader{
		maxLimit: 2,
		systems: []domain.System{
			{ID: "sys_01"}, {ID: "sys_02"}, {ID: "sys_03"},
			{ID: "sys_04"}, {ID: "sys_05"}, {ID: "sys_06"},
		},
		pools: []domain.Pool{{ID: "pool_01"}, {ID: "pool_02"}, {ID: "pool_03"}},
		jobs:  []domain.Job{{ID: "job_01"}},
	}
	tel := &stubFleetTelemetryReader{
		overview: telemetryhttp.Overview{SnapshotCursor: "1798362000000", Systems: 6},
	}

	collector := newFleetSnapshotCollector(ctrl, tel, nil, 5, 2)
	got, err := collector.Collect(context.Background())
	if err != nil {
		t.Fatalf("Collect() with max_page_limit=2 returned error: %v", err)
	}
	snap := got.(fleetSnapshot)
	if len(snap.Systems) != 5 || len(snap.Pools) != 3 || len(snap.Jobs) != 1 || !snap.Truncated {
		t.Fatalf("unexpected snapshot for max_page_limit=2: systems=%d pools=%d jobs=%d truncated=%v",
			len(snap.Systems), len(snap.Pools), len(snap.Jobs), snap.Truncated)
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
