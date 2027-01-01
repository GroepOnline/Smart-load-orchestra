package main

import (
	"bytes"
	"image/png"
	"net/http"
	"strings"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/pwa"
)

func TestServePWARoutesAndSplitCSP(t *testing.T) {
	base, stop := startRootStatusTestServer(t, nil)
	defer stop()

	// Verify GET / remains zero-script and links to /app.
	rootRes, rootBody := doRootRequest(t, http.MethodGet, base+"/", "text/html")
	if rootRes.StatusCode != http.StatusOK {
		t.Fatalf("GET / status = %d, want 200", rootRes.StatusCode)
	}
	if csp := rootRes.Header.Get("Content-Security-Policy"); !strings.Contains(csp, "script-src 'none'") {
		t.Errorf("GET / CSP = %q, want script-src 'none'", csp)
	}
	if !strings.Contains(rootBody, `href="/app"`) {
		t.Errorf("GET / HTML missing link to /app")
	}

	// Verify GET /app serves the standalone iOS PWA shell with AppShellCSP.
	appRes, appBody := doRootRequest(t, http.MethodGet, base+"/app", "text/html")
	if appRes.StatusCode != http.StatusOK {
		t.Fatalf("GET /app status = %d, want 200", appRes.StatusCode)
	}
	if ct := appRes.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/html") {
		t.Errorf("GET /app Content-Type = %q, want text/html", ct)
	}
	if csp := appRes.Header.Get("Content-Security-Policy"); csp != pwa.AppShellCSP {
		t.Errorf("GET /app CSP = %q, want %q", csp, pwa.AppShellCSP)
	}
	for _, want := range []string{
		"viewport-fit=cover",
		"env(safe-area-inset-",
		"apple-mobile-web-app-capable",
		"apple-mobile-web-app-status-bar-style",
		"theme-color",
		"manifest.webmanifest",
		"apple-touch-icon",
		"min-height: 44px",
		"bottom-nav",
		"offline-banner",
	} {
		if !strings.Contains(appBody, want) {
			t.Errorf("GET /app body missing %q", want)
		}
	}

	// Verify /app/ trailing-slash route also serves HTTP 200.
	slashRes, _ := doRootRequest(t, http.MethodGet, base+"/app/", "text/html")
	if slashRes.StatusCode != http.StatusOK {
		t.Errorf("GET /app/ status = %d, want 200", slashRes.StatusCode)
	}

	// Verify manifest, service worker, and icons.
	manifestRes, manifestBody := doRootRequest(t, http.MethodGet, base+"/manifest.webmanifest", "*/*")
	if manifestRes.StatusCode != http.StatusOK {
		t.Fatalf("GET /manifest.webmanifest status = %d, want 200", manifestRes.StatusCode)
	}
	if ct := manifestRes.Header.Get("Content-Type"); !strings.HasPrefix(ct, "application/manifest+json") {
		t.Errorf("manifest Content-Type = %q", ct)
	}
	if !strings.Contains(manifestBody, `"display": "standalone"`) {
		t.Errorf("manifest missing standalone display")
	}

	swRes, _ := doRootRequest(t, http.MethodGet, base+"/app/sw.js", "*/*")
	if swRes.StatusCode != http.StatusOK {
		t.Fatalf("GET /app/sw.js status = %d, want 200", swRes.StatusCode)
	}
	if ct := swRes.Header.Get("Content-Type"); !strings.HasPrefix(ct, "application/javascript") {
		t.Errorf("sw.js Content-Type = %q", ct)
	}
	if cc := swRes.Header.Get("Cache-Control"); cc != "no-cache" {
		t.Errorf("sw.js Cache-Control = %q, want no-cache", cc)
	}
	if allowed := swRes.Header.Get("Service-Worker-Allowed"); allowed != "/app/" {
		t.Errorf("sw.js Service-Worker-Allowed = %q, want /app/", allowed)
	}

	iconRes, iconBody := doRootRequest(t, http.MethodGet, base+"/apple-touch-icon.png", "*/*")
	if iconRes.StatusCode != http.StatusOK {
		t.Fatalf("GET /apple-touch-icon.png status = %d, want 200", iconRes.StatusCode)
	}
	if ct := iconRes.Header.Get("Content-Type"); ct != "image/png" {
		t.Errorf("apple-touch-icon Content-Type = %q, want image/png", ct)
	}
	cfg, err := png.DecodeConfig(bytes.NewReader([]byte(iconBody)))
	if err != nil {
		t.Fatalf("decode apple-touch-icon.png: %v", err)
	}
	if cfg.Width != 180 || cfg.Height != 180 {
		t.Errorf("apple-touch-icon dimensions = %dx%d, want 180x180", cfg.Width, cfg.Height)
	}

	svgRes, _ := doRootRequest(t, http.MethodGet, base+"/icons/icon.svg", "*/*")
	if svgRes.StatusCode != http.StatusOK {
		t.Fatalf("GET /icons/icon.svg status = %d, want 200", svgRes.StatusCode)
	}
	if ct := svgRes.Header.Get("Content-Type"); !strings.HasPrefix(ct, "image/svg+xml") {
		t.Errorf("icon.svg Content-Type = %q, want image/svg+xml", ct)
	}

	// Verify unknown paths under /app/ and root still return 404.
	for _, unknown := range []string{"/does-not-exist", "/app/does-not-exist"} {
		res, _ := doRootRequest(t, http.MethodGet, base+unknown, "text/html")
		if res.StatusCode != http.StatusNotFound {
			t.Errorf("GET %s status = %d, want 404", unknown, res.StatusCode)
		}
	}
}
