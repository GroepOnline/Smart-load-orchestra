package serverapp

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lestrrat-go/jwx/v4/jwt"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func TestSplitPlaneILBAutoresearchExportsFromRemoteTelemetryAndStagesShadow(t *testing.T) {
	jwksSrv, priv := controlTestJWKS(t)
	t.Setenv("CHEF_BOOTSTRAP_OIDC_ISSUER", "https://auth.chefgroep.online")
	t.Setenv("CHEF_BOOTSTRAP_OIDC_JWKS_URL", jwksSrv.URL)
	t.Setenv("CHEF_AUTH_INTROSPECT_URL", "")
	t.Setenv("CHEF_AUTH_LIFECYCLE_WEBHOOK_SECRET", "")
	t.Setenv("CHEF_AUTH_LIFECYCLE_WEBHOOK_SECRETS_FILE", "")

	cfgPath := writeAutoresearchControlConfig(t, func(doc map[string]any) {
		ilbDoc := doc["ilb"].(map[string]any)
		ilbDoc["weights"] = map[string]any{
			"fit": 0.5, "load": 0.5, "pressure": 1.2, "latency": 0.5, "health": 0.5, "cost": 1.2,
		}
		doc["ilb_autoresearch"] = map[string]any{
			"enabled":                  true,
			"interval_ms":              60000,
			"replay_window_ms":         3600000,
			"max_replay_events":        500,
			"max_replay_bytes":         1048576,
			"max_iterations":           12,
			"time_budget_ms":           10000,
			"replay_weight":            0.5,
			"min_observations":         50,
			"min_observation_window_s": 120,
			"seed":                     42,
		}
	})
	schemaDir := filepath.Join("..", "..", "schemas")
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	// 1. Start Telemetry Plane in its own server backed by its own handler and Valkey pin.
	telemetryPin := newFullTestValkeyPin(t)
	telemetryHandlers, err := buildPlaneHandlersWithBootstrap(context.Background(), []string{domain.Telemetry}, cfgPath, schemaDir, telemetryPin, logger, controlPlaneBootstrapOptions{})
	if err != nil {
		t.Fatalf("build Telemetry Plane: %v", err)
	}
	t.Cleanup(telemetryHandlers.Close)

	// Seed anonymized replay bundle via an authenticated Telemetry HTTP server
	// wrapping the real Telemetry Plane auth + scope middleware, serving replay NDJSON.
	payload, count := sampleProductionAutoresearchReplayJSONL(t)
	var replayRequests int
	telemetrySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == replayBundlePath {
			replayRequests++
			// Verify real Telemetry Plane auth + read-scope check passes first.
			probe := httptest.NewRecorder()
			telemetryHandlers.telemetry.ServeHTTP(probe, r)
			if probe.Code != http.StatusOK {
				w.WriteHeader(probe.Code)
				_, _ = w.Write(probe.Body.Bytes())
				return
			}
			w.Header().Set("Content-Type", "application/x-ndjson")
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, payload)
			return
		}
		telemetryHandlers.telemetry.ServeHTTP(w, r)
	}))
	t.Cleanup(telemetrySrv.Close)

	// 2. Verify fail-closed startup when CHEF_TELEMETRY_PLANE_URL is set without credentials.
	t.Setenv("CHEF_TELEMETRY_PLANE_URL", telemetrySrv.URL)
	t.Setenv("CHEF_TELEMETRY_PLANE_TOKEN", "")
	t.Setenv("CHEF_TELEMETRY_PLANE_TOKEN_FILE", "")
	t.Setenv("CHEF_TELEMETRY_PLANE_TOKEN_URL", "")
	controlPin := newFullTestValkeyPin(t)
	if _, err := buildPlaneHandlersWithBootstrap(context.Background(), []string{domain.Control}, cfgPath, schemaDir, controlPin, logger, controlPlaneBootstrapOptions{
		write:    true,
		dir:      filepath.Join("..", "..", "configs", "bootstrap"),
		contract: validTestContract(),
	}); err == nil {
		t.Fatal("expected fail-closed error when CHEF_TELEMETRY_PLANE_URL is set without credentials")
	}

	// 3. Configure valid telemetry:read token and start Control Plane separately (handlers.telemetryService == nil).
	tok := signedControlJWT(t, priv, func(b *jwt.Builder) *jwt.Builder {
		now := time.Now().UTC()
		return b.Issuer("https://auth.chefgroep.online").
			Subject("svc:control-autoresearch").
			Audience([]string{"https://orchestra.chefgroep.online"}).
			IssuedAt(now).
			Expiration(now.Add(5*time.Minute)).
			Claim("scope", "control:read")
	})
	t.Setenv("CHEF_TELEMETRY_PLANE_TOKEN", tok)

	controlHandlers, err := buildPlaneHandlersWithBootstrap(context.Background(), []string{domain.Control}, cfgPath, schemaDir, controlPin, logger, controlPlaneBootstrapOptions{
		write:    true,
		dir:      filepath.Join("..", "..", "configs", "bootstrap"),
		contract: validTestContract(),
	})
	if err != nil {
		t.Fatalf("build split-plane Control Plane: %v", err)
	}
	t.Cleanup(controlHandlers.Close)
	if controlHandlers.telemetryService != nil {
		t.Fatal("expected handlers.telemetryService == nil in split-plane Control Plane")
	}

	before, _, err := controlHandlers.controlService.GetILBPolicyStatus(context.Background())
	if err != nil {
		t.Fatalf("GetILBPolicyStatus(before): %v", err)
	}

	// 4. Start scheduled autoresearch worker and verify it fetches NDJSON over HTTP and stages a shadow policy.
	workerCtx, cancelWorker := context.WithCancel(context.Background())
	workers := newBackgroundWorkerGroup(workerCtx)
	startILBAutoresearchWorker(workers, logger, controlHandlers)

	deadline := time.Now().Add(5 * time.Second)
	var staged bool
	for time.Now().Before(deadline) {
		st, _, stErr := controlHandlers.controlService.GetILBPolicyStatus(context.Background())
		if stErr == nil && st.HasShadow && st.AutoresearchStatus != nil && st.AutoresearchStatus.Outcome == "staged" {
			staged = true
			if st.ActiveDigest != before.ActiveDigest {
				t.Fatalf("active policy changed: got %q want %q", st.ActiveDigest, before.ActiveDigest)
			}
			if st.AutoresearchStatus.ExportedRecords != count || st.AutoresearchStatus.TriggerSource != "scheduled" {
				t.Fatalf("unexpected AutoresearchStatus: %+v", st.AutoresearchStatus)
			}
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	cancelWorker()
	if err := workers.Shutdown(context.Background()); err != nil {
		t.Fatalf("workers.Shutdown: %v", err)
	}
	if !staged {
		st, _, _ := controlHandlers.controlService.GetILBPolicyStatus(context.Background())
		t.Fatalf("split-plane scheduled pass did not stage shadow policy; replayRequests=%d status=%+v", replayRequests, st.AutoresearchStatus)
	}
	if replayRequests == 0 {
		t.Fatal("expected Control Plane to call remote GET /v1/telemetry/replay-bundle")
	}
}

func TestSplitPlaneRemoteTelemetryNon200RecordsFailureAndPreservesPolicies(t *testing.T) {
	jwksSrv, _ := controlTestJWKS(t)
	t.Setenv("CHEF_BOOTSTRAP_OIDC_ISSUER", "https://auth.chefgroep.online")
	t.Setenv("CHEF_BOOTSTRAP_OIDC_JWKS_URL", jwksSrv.URL)
	t.Setenv("CHEF_AUTH_INTROSPECT_URL", "")
	t.Setenv("CHEF_AUTH_LIFECYCLE_WEBHOOK_SECRET", "")
	t.Setenv("CHEF_AUTH_LIFECYCLE_WEBHOOK_SECRETS_FILE", "")

	failingTelemetry := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
		_, _ = io.WriteString(w, "upstream telemetry unavailable")
	}))
	t.Cleanup(failingTelemetry.Close)

	t.Setenv("CHEF_TELEMETRY_PLANE_URL", failingTelemetry.URL)
	t.Setenv("CHEF_TELEMETRY_PLANE_TOKEN", "static-test-token")

	cfgPath := writeAutoresearchControlConfig(t, func(doc map[string]any) {
		doc["ilb_autoresearch"] = map[string]any{"enabled": true, "interval_ms": 60000}
	})
	schemaDir := filepath.Join("..", "..", "schemas")
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	pin := newFullTestValkeyPin(t)
	handlers, err := buildPlaneHandlersWithBootstrap(context.Background(), []string{domain.Control}, cfgPath, schemaDir, pin, logger, controlPlaneBootstrapOptions{
		write:    true,
		dir:      filepath.Join("..", "..", "configs", "bootstrap"),
		contract: validTestContract(),
	})
	if err != nil {
		t.Fatalf("buildPlaneHandlersWithBootstrap: %v", err)
	}
	t.Cleanup(handlers.Close)

	before, _, err := handlers.controlService.GetILBPolicyStatus(context.Background())
	if err != nil {
		t.Fatalf("GetILBPolicyStatus(before): %v", err)
	}
	if _, err := handlers.controlService.RunILBAutoresearchPass(context.Background(), nil); err == nil {
		t.Fatal("expected error when remote telemetry returns HTTP 502")
	}
	after, _, err := handlers.controlService.GetILBPolicyStatus(context.Background())
	if err != nil {
		t.Fatalf("GetILBPolicyStatus(after): %v", err)
	}
	if after.ActiveDigest != before.ActiveDigest || after.HasShadow != before.HasShadow {
		t.Fatalf("policies changed on remote telemetry failure: before=%+v after=%+v", before, after)
	}
	if after.AutoresearchStatus == nil || after.AutoresearchStatus.Outcome != "failed" || !strings.Contains(after.AutoresearchStatus.Error, "HTTP 502") {
		t.Fatalf("expected structured HTTP 502 failure in AutoresearchStatus, got %+v", after.AutoresearchStatus)
	}
	// Verify JSON serialization never leaks raw tokens.
	raw, _ := json.Marshal(after)
	if strings.Contains(string(raw), "static-test-token") {
		t.Fatalf("AutoresearchStatus leaked bearer token: %s", string(raw))
	}
}
