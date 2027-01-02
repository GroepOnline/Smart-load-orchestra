package observability

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
)

func newTestRootStatusHandler(t *testing.T, planes []string, checkErr error, ver string) http.Handler {
	t.Helper()
	health, err := NewHealth(planes, []Check{{
		Name: "valkey",
		Func: func(context.Context) error { return checkErr },
	}})
	if err != nil {
		t.Fatalf("NewHealth: %v", err)
	}
	return NewRootStatusHandler(RootStatusConfig{
		Health:  health,
		Planes:  planes,
		Version: ver,
	})
}

func TestRootStatusHTML(t *testing.T) {
	handler := newTestRootStatusHandler(t, []string{"control", "node", "telemetry"}, nil, "v1.2.3")
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.Header.Set("Accept", "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); ct != "text/html; charset=utf-8" {
		t.Errorf("Content-Type = %q, want text/html; charset=utf-8", ct)
	}
	if cc := rec.Header().Get("Cache-Control"); cc != "no-store" {
		t.Errorf("Cache-Control = %q, want no-store", cc)
	}
	if vary := rec.Header().Get("Vary"); vary != "Accept" {
		t.Errorf("Vary = %q, want Accept", vary)
	}
	if csp := rec.Header().Get("Content-Security-Policy"); !strings.Contains(csp, "script-src 'none'") {
		t.Errorf("Content-Security-Policy = %q, want script-src 'none'", csp)
	}
	body := rec.Body.String()
	for _, want := range []string{
		"ChefGroep Smart Load Orchestra",
		"Readiness: ok",
		"v1.2.3",
		"control",
		"node",
		"telemetry",
		"/healthz",
		"/readyz",
		"/.well-known/oauth-protected-resource",
		"/v1/control/*",
		"/v1/node/*",
		"/v1/telemetry/*",
		"/mcp",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("HTML body missing %q", want)
		}
	}
}

func TestRootStatusJSON(t *testing.T) {
	handler := newTestRootStatusHandler(t, []string{"control", "node", "telemetry"}, nil, "v1.2.3")
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.Header.Set("Accept", "application/json")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/json; charset=utf-8" {
		t.Errorf("Content-Type = %q, want application/json; charset=utf-8", ct)
	}
	if vary := rec.Header().Get("Vary"); vary != "Accept" {
		t.Errorf("Vary = %q, want Accept", vary)
	}
	var got RootStatusPayload
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatalf("unmarshal JSON: %v", err)
	}
	if got.Service != "ChefGroep Smart Load Orchestra" {
		t.Errorf("service = %q", got.Service)
	}
	if got.Status != "ok" {
		t.Errorf("status = %q, want ok", got.Status)
	}
	if got.Version != "v1.2.3" {
		t.Errorf("version = %q, want v1.2.3", got.Version)
	}
	wantPlanes := []string{"control", "node", "telemetry"}
	if !slices.Equal(got.Planes, wantPlanes) {
		t.Errorf("planes = %v, want %v", got.Planes, wantPlanes)
	}
	wantEndpoints := []string{
		"/healthz",
		"/readyz",
		"/.well-known/oauth-protected-resource",
		"/v1/control/*",
		"/v1/node/*",
		"/v1/telemetry/*",
		"/mcp",
	}
	if !slices.Equal(got.Endpoints, wantEndpoints) {
		t.Errorf("endpoints = %v, want %v", got.Endpoints, wantEndpoints)
	}
}

func TestRootStatusDegradedNoSecretLeak(t *testing.T) {
	secretErr := errors.New("dial tcp 10.0.0.5:6379: auth failed with super-secret-password")
	handler := newTestRootStatusHandler(t, []string{"control"}, secretErr, "")

	for _, accept := range []string{"text/html", "application/json"} {
		req := httptest.NewRequest(http.MethodGet, "/", nil)
		req.Header.Set("Accept", accept)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("accept=%q status=%d, want 200", accept, rec.Code)
		}
		body := rec.Body.String()
		if !strings.Contains(body, "degraded") {
			t.Errorf("accept=%q body missing degraded status: %s", accept, body)
		}
		if strings.Contains(body, "super-secret-password") || strings.Contains(body, "10.0.0.5") {
			t.Errorf("accept=%q leaked internal error details in response", accept)
		}
	}
}

func TestRootStatusContentNegotiation(t *testing.T) {
	cases := []struct {
		accept   string
		wantHTML bool
	}{
		{"", true},
		{"*/*", true},
		{"text/html", true},
		{"text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8", true},
		{"text/html;q=0.9, application/json;q=0.8", true},
		{"text/*;q=0.9, application/json;q=0.5", true},
		{"application/json", false},
		{"application/json, text/html;q=0.5", false},
		{"text/plain", false},
		{"text/html;q=0, */*;q=0.5", false},
		{"text/html;q=invalid, application/json", false},
		{"text/html;level=1;q=0.8, application/json;q=0.7", true},
	}
	for _, tc := range cases {
		if got := prefersHTML(tc.accept); got != tc.wantHTML {
			t.Errorf("prefersHTML(%q) = %v, want %v", tc.accept, got, tc.wantHTML)
		}
	}
}

func TestRootStatusMethodsAndPaths(t *testing.T) {
	handler := newTestRootStatusHandler(t, []string{"node"}, nil, "dev")
	mux := http.NewServeMux()
	mux.Handle("GET /{$}", handler)

	t.Run("HEAD returns 200 with empty body", func(t *testing.T) {
		for _, accept := range []string{"text/html", "application/json"} {
			req := httptest.NewRequest(http.MethodHead, "/", nil)
			req.Header.Set("Accept", accept)
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, req)
			if rec.Code != http.StatusOK {
				t.Fatalf("HEAD accept=%q status=%d, want 200", accept, rec.Code)
			}
			if rec.Body.Len() != 0 {
				t.Errorf("HEAD accept=%q returned non-empty body (%d bytes)", accept, rec.Body.Len())
			}
		}
	})

	t.Run("POST returns 405 Method Not Allowed", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "/", nil)
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		if rec.Code != http.StatusMethodNotAllowed {
			t.Errorf("POST / status=%d, want 405", rec.Code)
		}
	})

	t.Run("direct handler POST returns 405", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "/", nil)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusMethodNotAllowed {
			t.Errorf("direct POST / status=%d, want 405", rec.Code)
		}
		if allow := rec.Header().Get("Allow"); allow != "GET, HEAD" {
			t.Errorf("Allow = %q, want GET, HEAD", allow)
		}
	})

	t.Run("unknown paths return 404", func(t *testing.T) {
		for _, path := range []string{"/does-not-exist", "/nonexistent", "/v1/unknown"} {
			req := httptest.NewRequest(http.MethodGet, path, nil)
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, req)
			if rec.Code != http.StatusNotFound {
				t.Errorf("GET %s status=%d, want 404", path, rec.Code)
			}
			directRec := httptest.NewRecorder()
			handler.ServeHTTP(directRec, req)
			if directRec.Code != http.StatusNotFound {
				t.Errorf("direct GET %s status=%d, want 404", path, directRec.Code)
			}
		}
	})
}

func TestRootStatusDefaultsAndSplitPlane(t *testing.T) {
	health, err := NewHealth([]string{"node"}, nil)
	if err != nil {
		t.Fatalf("NewHealth: %v", err)
	}
	handler := NewRootStatusHandler(RootStatusConfig{Health: health})
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.Header.Set("Accept", "application/json")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	var got RootStatusPayload
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if !slices.Equal(got.Planes, []string{"node"}) {
		t.Errorf("planes = %v, want [node]", got.Planes)
	}
	if slices.Contains(got.Endpoints, "/mcp") || slices.Contains(got.Endpoints, "/v1/control/*") {
		t.Errorf("split-plane node-only endpoints should not include control/mcp: %v", got.Endpoints)
	}
	if !slices.Contains(got.Endpoints, "/v1/node/*") {
		t.Errorf("split-plane node-only endpoints missing /v1/node/*: %v", got.Endpoints)
	}

	nilHandler := NewRootStatusHandler(RootStatusConfig{Planes: []string{"custom"}})
	nilRec := httptest.NewRecorder()
	nilReq := httptest.NewRequest(http.MethodGet, "/", nil)
	nilReq.Header.Set("Accept", "application/json")
	nilHandler.ServeHTTP(nilRec, nilReq)
	var nilGot RootStatusPayload
	if err := json.Unmarshal(nilRec.Body.Bytes(), &nilGot); err != nil {
		t.Fatalf("unmarshal nil health: %v", err)
	}
	if nilGot.Status != "degraded" {
		t.Errorf("nil health status = %q, want degraded", nilGot.Status)
	}
}

func TestRootStatusMobileUIDiscovery(t *testing.T) {
	health, err := NewHealth([]string{"control"}, nil)
	if err != nil {
		t.Fatalf("NewHealth: %v", err)
	}

	t.Run("disabled omits /app in HTML and JSON", func(t *testing.T) {
		handler := NewRootStatusHandler(RootStatusConfig{
			Health:   health,
			Planes:   []string{"control"},
			Version:  "v1.2.3",
			MobileUI: false,
		})

		htmlReq := httptest.NewRequest(http.MethodGet, "/", nil)
		htmlReq.Header.Set("Accept", "text/html")
		htmlRec := httptest.NewRecorder()
		handler.ServeHTTP(htmlRec, htmlReq)
		if strings.Contains(htmlRec.Body.String(), `href="/app"`) {
			t.Errorf("HTML body unexpectedly advertised /app when MobileUI=false")
		}

		jsonReq := httptest.NewRequest(http.MethodGet, "/", nil)
		jsonReq.Header.Set("Accept", "application/json")
		jsonRec := httptest.NewRecorder()
		handler.ServeHTTP(jsonRec, jsonReq)
		var got RootStatusPayload
		if err := json.Unmarshal(jsonRec.Body.Bytes(), &got); err != nil {
			t.Fatalf("unmarshal JSON: %v", err)
		}
		if slices.Contains(got.Endpoints, "/app") {
			t.Errorf("JSON endpoints unexpectedly contained /app when MobileUI=false: %v", got.Endpoints)
		}
	})

	t.Run("enabled advertises clickable /app in HTML and JSON", func(t *testing.T) {
		handler := NewRootStatusHandler(RootStatusConfig{
			Health:   health,
			Planes:   []string{"control"},
			Version:  "v1.2.3",
			MobileUI: true,
		})

		htmlReq := httptest.NewRequest(http.MethodGet, "/", nil)
		htmlReq.Header.Set("Accept", "text/html")
		htmlRec := httptest.NewRecorder()
		handler.ServeHTTP(htmlRec, htmlReq)
		if !strings.Contains(htmlRec.Body.String(), `<a href="/app"><code>/app</code></a>`) {
			t.Errorf("HTML body missing clickable /app link when MobileUI=true")
		}

		jsonReq := httptest.NewRequest(http.MethodGet, "/", nil)
		jsonReq.Header.Set("Accept", "application/json")
		jsonRec := httptest.NewRecorder()
		handler.ServeHTTP(jsonRec, jsonReq)
		var got RootStatusPayload
		if err := json.Unmarshal(jsonRec.Body.Bytes(), &got); err != nil {
			t.Fatalf("unmarshal JSON: %v", err)
		}
		if !slices.Contains(got.Endpoints, "/app") {
			t.Errorf("JSON endpoints missing /app when MobileUI=true: %v", got.Endpoints)
		}
	})
}
