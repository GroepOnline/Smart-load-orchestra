package serverapp

import (
	"context"
	"encoding/json"
	"log/slog"
	"net"
	"net/http"
	"slices"
	"strings"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/observability"
)

func startMobileUITestServer(t *testing.T, mobileUI bool) (string, func()) {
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
		mobileUI: mobileUI,
	}
	done := make(chan error, 1)
	go func() { done <- serve(ctx, ln, cfg) }()

	base := "http://" + ln.Addr().String()
	res := waitForHTTP(t, base+"/healthz")
	_ = res.Body.Close()

	return base, func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("serve returned %v; want nil", err)
		}
	}
}

func TestServeMobileUIDisabledReturns404AndKeepsRootUnchanged(t *testing.T) {
	base, stop := startMobileUITestServer(t, false)
	defer stop()

	res, _ := doRootRequest(t, http.MethodGet, base+"/app", "text/html")
	if res.StatusCode != http.StatusNotFound {
		t.Fatalf("GET /app with mobileUI=false status = %d, want 404", res.StatusCode)
	}

	rootRes, rootHTML := doRootRequest(t, http.MethodGet, base+"/", "text/html")
	if rootRes.StatusCode != http.StatusOK {
		t.Fatalf("GET / status = %d, want 200", rootRes.StatusCode)
	}
	if csp := rootRes.Header.Get("Content-Security-Policy"); !strings.Contains(csp, "script-src 'none'") {
		t.Errorf("GET / CSP = %q, want script-src 'none'", csp)
	}
	if strings.Contains(rootHTML, `href="/app"`) {
		t.Errorf("GET / HTML unexpectedly advertised /app when mobileUI=false")
	}
	_, rootJSON := doRootRequest(t, http.MethodGet, base+"/", "application/json")
	var payload observability.RootStatusPayload
	if err := json.Unmarshal([]byte(rootJSON), &payload); err != nil {
		t.Fatalf("decode GET / JSON: %v", err)
	}
	if slices.Contains(payload.Endpoints, "/app") {
		t.Errorf("GET / JSON unexpectedly included /app when mobileUI=false: %v", payload.Endpoints)
	}
}

func TestServeMobileUIEnabledMountsAppManifestAndSW(t *testing.T) {
	base, stop := startMobileUITestServer(t, true)
	defer stop()

	res, body := doRootRequest(t, http.MethodGet, base+"/app", "text/html")
	if res.StatusCode != http.StatusOK {
		t.Fatalf("GET /app status = %d, want 200", res.StatusCode)
	}
	if csp := res.Header.Get("Content-Security-Policy"); !strings.Contains(csp, "script-src 'self'") {
		t.Errorf("GET /app CSP = %q, want script-src 'self'", csp)
	}
	if !strings.Contains(body, "viewport-fit=cover") || !strings.Contains(body, "/app/manifest.webmanifest") {
		t.Errorf("GET /app body missing PWA metadata")
	}

	manifestRes, manifestBody := doRootRequest(t, http.MethodGet, base+"/app/manifest.webmanifest", "application/json")
	if manifestRes.StatusCode != http.StatusOK {
		t.Fatalf("GET /app/manifest.webmanifest status = %d, want 200", manifestRes.StatusCode)
	}
	if !strings.Contains(manifestBody, `"start_url": "/app"`) {
		t.Errorf("manifest missing start_url /app")
	}

	swRes, _ := doRootRequest(t, http.MethodGet, base+"/app/sw.js", "*/*")
	if swRes.StatusCode != http.StatusOK {
		t.Fatalf("GET /app/sw.js status = %d, want 200", swRes.StatusCode)
	}
	if scope := swRes.Header.Get("Service-Worker-Allowed"); scope != "/app/" {
		t.Errorf("GET /app/sw.js Service-Worker-Allowed = %q, want /app/", scope)
	}

	rootRes, rootHTML := doRootRequest(t, http.MethodGet, base+"/", "text/html")
	if rootRes.StatusCode != http.StatusOK {
		t.Fatalf("GET / status = %d, want 200", rootRes.StatusCode)
	}
	if csp := rootRes.Header.Get("Content-Security-Policy"); !strings.Contains(csp, "script-src 'none'") {
		t.Errorf("GET / CSP = %q, want script-src 'none' unchanged", csp)
	}
	if !strings.Contains(rootHTML, `<a href="/app"><code>/app</code></a>`) {
		t.Errorf("GET / HTML missing clickable /app link when mobileUI=true")
	}
	_, rootJSON := doRootRequest(t, http.MethodGet, base+"/", "application/json")
	var payload observability.RootStatusPayload
	if err := json.Unmarshal([]byte(rootJSON), &payload); err != nil {
		t.Fatalf("decode GET / JSON: %v", err)
	}
	if !slices.Contains(payload.Endpoints, "/app") {
		t.Errorf("GET / JSON missing /app when mobileUI=true: %v", payload.Endpoints)
	}
}
