package observability

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/problem"
)

func newTestHealth(t *testing.T, checks ...Check) *Health {
	t.Helper()
	h, err := NewHealth([]string{"control", "node"}, checks)
	if err != nil {
		t.Fatal(err)
	}
	return h
}

func decode(t *testing.T, res *http.Response) map[string]any {
	t.Helper()
	defer func() { _ = res.Body.Close() }()
	var body map[string]any
	if err := json.NewDecoder(res.Body).Decode(&body); err != nil {
		t.Fatalf("body is not JSON: %v", err)
	}
	return body
}

func TestHealthz(t *testing.T) {
	h := newTestHealth(t)
	rec := httptest.NewRecorder()
	h.Live(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	res := rec.Result()
	if res.StatusCode != http.StatusOK {
		t.Fatalf("status = %d; want 200", res.StatusCode)
	}
	if ct := res.Header.Get("Content-Type"); ct != "application/json" {
		t.Errorf("Content-Type = %q; want application/json", ct)
	}
	body := decode(t, res)
	if body["status"] != "ok" {
		t.Errorf("status = %v; want ok", body["status"])
	}
	planes, ok := body["planes"].([]any)
	if !ok || len(planes) != 2 || planes[0] != "control" || planes[1] != "node" {
		t.Errorf("planes = %v", body["planes"])
	}
}

func TestReadyzAllHealthy(t *testing.T) {
	h := newTestHealth(t,
		Check{Name: "valkey", Func: func(context.Context) error { return nil }},
		Check{Name: "planes", Func: func(context.Context) error { return nil }},
	)
	rec := httptest.NewRecorder()
	h.Ready(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	res := rec.Result()
	if res.StatusCode != http.StatusOK {
		t.Fatalf("status = %d; want 200", res.StatusCode)
	}
	body := decode(t, res)
	if body["status"] != "ok" {
		t.Errorf("status = %v; want ok", body["status"])
	}
	checks := body["checks"].(map[string]any)
	if checks["valkey"] != "ok" || checks["planes"] != "ok" {
		t.Errorf("checks = %v", checks)
	}
}

func TestReadyzFailing(t *testing.T) {
	h := newTestHealth(t,
		Check{Name: "valkey", Func: func(context.Context) error {
			return errors.New("connection refused")
		}},
		Check{Name: "planes", Func: func(context.Context) error { return nil }},
	)
	rec := httptest.NewRecorder()
	h.Ready(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	res := rec.Result()
	if res.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("status = %d; want 503", res.StatusCode)
	}
	body := decode(t, res)
	if body["status"] != "unavailable" {
		t.Errorf("status = %v; want unavailable", body["status"])
	}
	checks := body["checks"].(map[string]any)
	if checks["valkey"] != "connection refused" || checks["planes"] != "ok" {
		t.Errorf("checks = %v", checks)
	}
}

func TestReadyzSanitizesDependencySecrets(t *testing.T) {
	h := newTestHealth(t,
		Check{Name: "valkey", Func: func(context.Context) error {
			return errors.New("dial redis://default:topsecret@valkey.internal:6379 failed: Bearer eyJsecret.tok")
		}},
	)
	rec := httptest.NewRecorder()
	h.Ready(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	res := rec.Result()
	if res.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("status = %d; want 503", res.StatusCode)
	}
	body := decode(t, res)
	msg, _ := body["checks"].(map[string]any)["valkey"].(string)
	if strings.Contains(msg, "topsecret") || strings.Contains(msg, "eyJsecret.tok") {
		t.Errorf("/readyz leaked dependency secret: %q", msg)
	}
	if !strings.Contains(msg, redactedValue) {
		t.Errorf("/readyz did not redact secret: %q", msg)
	}
}

func TestReadyzNoChecks(t *testing.T) {
	h := newTestHealth(t)
	rec := httptest.NewRecorder()
	h.Ready(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	res := rec.Result()
	if res.StatusCode != http.StatusOK {
		t.Fatalf("status = %d; want 200 with zero checks", res.StatusCode)
	}
	body := decode(t, res)
	if body["status"] != "ok" {
		t.Errorf("status = %v", body["status"])
	}
}

func TestReadyzIncludesDeploymentIdentityFromEnv(t *testing.T) {
	t.Setenv("ORCHESTRA_COLOR", "green")
	t.Setenv("ORCHESTRA_VERSION", "0.42.0")
	t.Setenv("ORCHESTRA_TARGET_SHA", "abcdef0123456789abcdef0123456789abcdef01")

	h := newTestHealth(t, Check{Name: "planes", Func: func(context.Context) error { return nil }})
	rec := httptest.NewRecorder()
	h.Ready(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	res := rec.Result()
	if res.StatusCode != http.StatusOK {
		t.Fatalf("status = %d; want 200", res.StatusCode)
	}
	body := decode(t, res)
	if body["color"] != "green" {
		t.Errorf("color = %v; want green", body["color"])
	}
	if body["version"] != "0.42.0" {
		t.Errorf("version = %v; want 0.42.0", body["version"])
	}
	if body["target_sha"] != "abcdef0123456789abcdef0123456789abcdef01" {
		t.Errorf("target_sha = %v; want target sha", body["target_sha"])
	}
}

func TestCheckAllContext(t *testing.T) {
	type ctxKey struct{}
	var seen any
	h := newTestHealth(t, Check{Name: "probe", Func: func(ctx context.Context) error {
		seen = ctx.Value(ctxKey{})
		return nil
	}})
	ctx := context.WithValue(context.Background(), ctxKey{}, "marker")
	if results := h.CheckAll(ctx); results["probe"] != nil {
		t.Fatalf("CheckAll = %v; want nil error", results)
	}
	if seen != "marker" {
		t.Errorf("check did not receive request context: %v", seen)
	}
}

func TestNewHealthValidation(t *testing.T) {
	ok := Check{Name: "x", Func: func(context.Context) error { return nil }}
	for _, tc := range []struct {
		name   string
		planes []string
		checks []Check
	}{
		{"no planes", nil, nil},
		{"empty name", []string{"control"}, []Check{{Name: "", Func: ok.Func}}},
		{"nil func", []string{"control"}, []Check{{Name: "x"}}},
		{"duplicate", []string{"control"}, []Check{ok, ok}},
	} {
		if _, err := NewHealth(tc.planes, tc.checks); err == nil {
			t.Errorf("NewHealth(%s) = nil error; want error", tc.name)
		}
	}
}

func TestWriteJSONMarshalFailure(t *testing.T) {
	rec := httptest.NewRecorder()
	problem.WriteJSONFallback(rec, http.StatusOK, make(chan int), http.StatusInternalServerError, healthMarshalFallback)
	res := rec.Result()
	defer func() { _ = res.Body.Close() }()
	if res.StatusCode != http.StatusInternalServerError {
		t.Errorf("status = %d; want 500", res.StatusCode)
	}
	if got := strings.TrimSpace(rec.Body.String()); got != `{"status":"error"}` {
		t.Errorf("body = %q; want %q", got, `{"status":"error"}`)
	}
}
