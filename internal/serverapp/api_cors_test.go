package serverapp

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	apicors "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/cors"
)

func TestMountPlanesAPICORSControlAndTelemetryAllowedAndNodeNeverCORS(t *testing.T) {
	t.Setenv(apicors.EnvAllowedOrigins, "https://console.example.com, http://localhost:5173")
	corsCfg, err := apicors.ResolveConfigFromEnv(apicors.Config{}, apicors.EnvAllowedOrigins)
	if err != nil {
		t.Fatalf("ResolveConfigFromEnv: %v", err)
	}

	okHandler := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("DPoP-Nonce", "api-nonce-1")
		w.Header().Set("ETag", `"rev-42"`)
		w.Header().Set("Retry-After", "5")
		w.WriteHeader(http.StatusOK)
	})
	nodeHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		w.WriteHeader(http.StatusOK)
	})

	mux := http.NewServeMux()
	err = mountPlanes(mux, []string{"control", "telemetry", "node"}, planeHandlers{
		control:   okHandler,
		telemetry: okHandler,
		node:      nodeHandler,
		apiCORS:   corsCfg,
	})
	if err != nil {
		t.Fatalf("mountPlanes: %v", err)
	}

	for _, path := range []string{"/v1/control/jobs", "/v1/control/pools", "/v1/telemetry/events", "/v1/telemetry/logs"} {
		t.Run("allowed OPTIONS preflight "+path, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodOptions, path, nil)
			req.Header.Set("Origin", "https://console.example.com")
			req.Header.Set("Access-Control-Request-Method", "POST")
			req.Header.Set("Access-Control-Request-Headers", "Authorization, DPoP, Idempotency-Key")
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, req)

			if rec.Code != http.StatusNoContent {
				t.Fatalf("OPTIONS %s = %d, want 204", path, rec.Code)
			}
			if got := rec.Header().Get("Access-Control-Allow-Origin"); got != "https://console.example.com" {
				t.Fatalf("Access-Control-Allow-Origin = %q", got)
			}
			if got := rec.Header().Get("Access-Control-Allow-Methods"); got != apicors.AllowMethods {
				t.Fatalf("Access-Control-Allow-Methods = %q, want %q", got, apicors.AllowMethods)
			}
			if got := rec.Header().Get("Access-Control-Allow-Headers"); got != apicors.AllowHeaders {
				t.Fatalf("Access-Control-Allow-Headers = %q, want %q", got, apicors.AllowHeaders)
			}
			if got := rec.Header().Get("Access-Control-Allow-Credentials"); got != "" {
				t.Fatalf("Access-Control-Allow-Credentials = %q, want empty", got)
			}
		})

		t.Run("allowed GET response headers "+path, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, path, nil)
			req.Header.Set("Origin", "http://localhost:5173")
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, req)

			if rec.Code != http.StatusOK {
				t.Fatalf("GET %s = %d, want 200", path, rec.Code)
			}
			if got := rec.Header().Get("Access-Control-Allow-Origin"); got != "http://localhost:5173" {
				t.Fatalf("Access-Control-Allow-Origin = %q", got)
			}
			if got := rec.Header().Get("Access-Control-Expose-Headers"); got != apicors.ExposeHeaders {
				t.Fatalf("Access-Control-Expose-Headers = %q, want %q", got, apicors.ExposeHeaders)
			}
		})

		t.Run("unlisted origin OPTIONS fails closed with 403 cors_origin_forbidden "+path, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodOptions, path, nil)
			req.Header.Set("Origin", "https://evil.example.com")
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, req)

			if rec.Code != http.StatusForbidden {
				t.Fatalf("unlisted OPTIONS %s = %d, want 403", path, rec.Code)
			}
			if got := rec.Header().Get("Access-Control-Allow-Origin"); got != "" {
				t.Fatalf("unlisted Access-Control-Allow-Origin = %q, want empty", got)
			}
			var body map[string]any
			if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
				t.Fatalf("unmarshal problem body: %v", err)
			}
			if body["code"] != "cors_origin_forbidden" {
				t.Fatalf("problem code = %v, want cors_origin_forbidden", body["code"])
			}
		})
	}

	t.Run("node plane never emits CORS allow headers even when CHEF_API_CORS_ALLOWED_ORIGINS is set", func(t *testing.T) {
		for _, method := range []string{http.MethodOptions, http.MethodGet, http.MethodPost} {
			req := httptest.NewRequest(method, "/v1/node/sys-1/heartbeat", nil)
			req.Header.Set("Origin", "https://console.example.com")
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, req)

			for _, hdr := range []string{
				"Access-Control-Allow-Origin",
				"Access-Control-Allow-Methods",
				"Access-Control-Allow-Headers",
				"Access-Control-Expose-Headers",
			} {
				if got := rec.Header().Get(hdr); got != "" {
					t.Fatalf("node plane %s emitted forbidden CORS header %s=%q", method, hdr, got)
				}
			}
		}
	})
}

func TestMountPlanesAPICORSEmptyAllowlistFailsClosed(t *testing.T) {
	mux := http.NewServeMux()
	okHandler := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	if err := mountPlanes(mux, []string{"control", "telemetry"}, planeHandlers{
		control:   okHandler,
		telemetry: okHandler,
	}); err != nil {
		t.Fatalf("mountPlanes: %v", err)
	}

	for _, path := range []string{"/v1/control/jobs", "/v1/telemetry/events"} {
		req := httptest.NewRequest(http.MethodOptions, path, nil)
		req.Header.Set("Origin", "https://console.example.com")
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)

		if rec.Code != http.StatusForbidden {
			t.Fatalf("empty allowlist OPTIONS %s = %d, want 403", path, rec.Code)
		}
		if got := rec.Header().Get("Access-Control-Allow-Origin"); got != "" {
			t.Fatalf("Access-Control-Allow-Origin = %q, want empty", got)
		}
		var body map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
			t.Fatalf("unmarshal problem body: %v", err)
		}
		if body["code"] != "cors_origin_forbidden" {
			t.Fatalf("code = %v, want cors_origin_forbidden", body["code"])
		}
	}
}

func TestBuildPlaneHandlersRejectsWildcardAPICORS(t *testing.T) {
	t.Setenv(apicors.EnvAllowedOrigins, "*")
	cfgPath := filepath.Join("..", "..", "configs", "control-plane.json")
	_, err := buildPlaneHandlersWithBootstrap(context.Background(), []string{"control"}, cfgPath, "", nil, nil, controlPlaneBootstrapOptions{})
	if err == nil || !strings.Contains(err.Error(), apicors.EnvAllowedOrigins) {
		t.Fatalf("buildPlaneHandlersWithBootstrap error = %v, want %s validation error", err, apicors.EnvAllowedOrigins)
	}
}
