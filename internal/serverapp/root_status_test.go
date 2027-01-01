package serverapp

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"slices"
	"strings"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/observability"
)

func startRootStatusTestServer(t *testing.T, valkeyErr error) (string, func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	cfg := serverConfig{
		planes:   []string{"control", "node", "telemetry"},
		level:    slog.LevelError,
		contract: validTestContract(),
	}
	if valkeyErr != nil {
		cfg.valkeyCheck = observability.Check{
			Name: "valkey",
			Func: func(context.Context) error { return valkeyErr },
		}
	}
	done := make(chan error, 1)
	go func() { done <- serve(ctx, ln, cfg) }()

	base := "http://" + ln.Addr().String()
	res := waitForHTTP(t, base+"/healthz")
	_ = res.Body.Close()

	stop := func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("serve returned %v; want nil", err)
		}
	}
	return base, stop
}

func doRootRequest(t *testing.T, method, url, accept string) (*http.Response, string) {
	t.Helper()
	req, err := http.NewRequestWithContext(context.Background(), method, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	if accept != "" {
		req.Header.Set("Accept", accept)
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	body, err := io.ReadAll(res.Body)
	_ = res.Body.Close()
	if err != nil {
		t.Fatal(err)
	}
	return res, string(body)
}

func TestServeRootStatusHTMLAndJSON(t *testing.T) {
	base, stop := startRootStatusTestServer(t, nil)
	defer stop()

	res, htmlBody := doRootRequest(t, http.MethodGet, base+"/", "text/html,application/xhtml+xml,*/*;q=0.8")
	if res.StatusCode != http.StatusOK {
		t.Fatalf("GET / (HTML) status = %d, want 200", res.StatusCode)
	}
	if ct := res.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/html") {
		t.Errorf("Content-Type = %q, want text/html", ct)
	}
	for _, want := range []string{
		"ChefGroep Smart Load Orchestra",
		"Readiness: ok",
		"/healthz",
		"/readyz",
		"/.well-known/oauth-protected-resource",
		"/v1/control/*",
		"/v1/node/*",
		"/v1/telemetry/*",
		"/mcp",
	} {
		if !strings.Contains(htmlBody, want) {
			t.Errorf("HTML body missing %q", want)
		}
	}

	res, jsonBody := doRootRequest(t, http.MethodGet, base+"/", "application/json")
	if res.StatusCode != http.StatusOK {
		t.Fatalf("GET / (JSON) status = %d, want 200", res.StatusCode)
	}
	if ct := res.Header.Get("Content-Type"); !strings.HasPrefix(ct, "application/json") {
		t.Errorf("Content-Type = %q, want application/json", ct)
	}
	var payload observability.RootStatusPayload
	if err := json.Unmarshal([]byte(jsonBody), &payload); err != nil {
		t.Fatalf("decode JSON: %v", err)
	}
	if payload.Service != "ChefGroep Smart Load Orchestra" || payload.Status != "ok" || payload.Version != version {
		t.Errorf("unexpected payload: %+v", payload)
	}
	if !slices.Equal(payload.Planes, []string{"control", "node", "telemetry"}) {
		t.Errorf("planes = %v", payload.Planes)
	}
}

func TestServeRootStatusHeadMethodAndNotFound(t *testing.T) {
	base, stop := startRootStatusTestServer(t, nil)
	defer stop()

	res, body := doRootRequest(t, http.MethodHead, base+"/", "application/json")
	if res.StatusCode != http.StatusOK {
		t.Errorf("HEAD / status = %d, want 200", res.StatusCode)
	}
	if body != "" {
		t.Errorf("HEAD / returned body %q, want empty", body)
	}

	res, _ = doRootRequest(t, http.MethodPost, base+"/", "application/json")
	if res.StatusCode != http.StatusMethodNotAllowed {
		t.Errorf("POST / status = %d, want 405", res.StatusCode)
	}

	res, _ = doRootRequest(t, http.MethodGet, base+"/does-not-exist", "text/html")
	if res.StatusCode != http.StatusNotFound {
		t.Errorf("GET /does-not-exist status = %d, want 404", res.StatusCode)
	}
}

func TestServeRootStatusDegraded(t *testing.T) {
	base, stop := startRootStatusTestServer(t, errors.New("valkey connection refused"))
	defer stop()

	res, jsonBody := doRootRequest(t, http.MethodGet, base+"/", "application/json")
	if res.StatusCode != http.StatusOK {
		t.Fatalf("GET / degraded status = %d, want 200", res.StatusCode)
	}
	var payload observability.RootStatusPayload
	if err := json.Unmarshal([]byte(jsonBody), &payload); err != nil {
		t.Fatalf("decode JSON: %v", err)
	}
	if payload.Status != "degraded" {
		t.Errorf("payload.Status = %q, want degraded", payload.Status)
	}
}
