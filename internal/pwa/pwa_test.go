package pwa

import (
	"bytes"
	"encoding/json"
	"image/png"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func newTestMux() *http.ServeMux {
	mux := http.NewServeMux()
	RegisterRoutes(mux)
	return mux
}

func TestAppHTMLIOSPWACriteria(t *testing.T) {
	mux := newTestMux()
	for _, path := range []string{"/app", "/app/"} {
		t.Run(path, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, path, nil)
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, req)

			if rec.Code != http.StatusOK {
				t.Fatalf("GET %s status = %d, want 200", path, rec.Code)
			}
			if ct := rec.Header().Get("Content-Type"); ct != "text/html; charset=utf-8" {
				t.Errorf("Content-Type = %q, want text/html; charset=utf-8", ct)
			}
			if cc := rec.Header().Get("Cache-Control"); cc != "no-cache" {
				t.Errorf("Cache-Control = %q, want no-cache", cc)
			}
			if nosniff := rec.Header().Get("X-Content-Type-Options"); nosniff != "nosniff" {
				t.Errorf("X-Content-Type-Options = %q, want nosniff", nosniff)
			}
			if ref := rec.Header().Get("Referrer-Policy"); ref != "no-referrer" {
				t.Errorf("Referrer-Policy = %q, want no-referrer", ref)
			}
			csp := rec.Header().Get("Content-Security-Policy")
			for _, directive := range []string{
				"default-src 'none'",
				"script-src 'self'",
				"style-src 'self' 'unsafe-inline'",
				"img-src 'self'",
				"manifest-src 'self'",
				"worker-src 'self'",
				"connect-src 'self'",
				"base-uri 'none'",
				"form-action 'none'",
				"frame-ancestors 'none'",
			} {
				if !strings.Contains(csp, directive) {
					t.Errorf("CSP %q missing directive %q", csp, directive)
				}
			}

			body := rec.Body.String()
			for _, want := range []string{
				"viewport-fit=cover",
				`name="apple-mobile-web-app-capable" content="yes"`,
				`name="apple-mobile-web-app-status-bar-style" content="black-translucent"`,
				`name="theme-color" media="(prefers-color-scheme: light)"`,
				`name="theme-color" media="(prefers-color-scheme: dark)"`,
				`rel="manifest" href="/manifest.webmanifest"`,
				`rel="apple-touch-icon" sizes="180x180" href="/apple-touch-icon.png"`,
				"env(safe-area-inset-top)",
				"env(safe-area-inset-right)",
				"env(safe-area-inset-bottom)",
				"env(safe-area-inset-left)",
				"min-width: 44px",
				"min-height: 44px",
				`class="bottom-nav"`,
				`id="offline-banner"`,
				`id="reconnect-btn"`,
				`src="/app/app.js"`,
			} {
				if !strings.Contains(body, want) {
					t.Errorf("GET %s HTML missing %q", path, want)
				}
			}
		})
	}
}

func TestManifestWebApp(t *testing.T) {
	mux := newTestMux()
	req := httptest.NewRequest(http.MethodGet, "/manifest.webmanifest", nil)
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "application/manifest+json") {
		t.Errorf("Content-Type = %q, want application/manifest+json", ct)
	}

	var manifest struct {
		Name      string `json:"name"`
		ShortName string `json:"short_name"`
		Display   string `json:"display"`
		StartURL  string `json:"start_url"`
		Scope     string `json:"scope"`
		Icons     []struct {
			Src   string `json:"src"`
			Sizes string `json:"sizes"`
			Type  string `json:"type"`
		} `json:"icons"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &manifest); err != nil {
		t.Fatalf("unmarshal manifest: %v", err)
	}
	if manifest.Display != "standalone" {
		t.Errorf("display = %q, want standalone", manifest.Display)
	}
	if manifest.StartURL != "/app" {
		t.Errorf("start_url = %q, want /app", manifest.StartURL)
	}
	if manifest.Scope != "/app/" {
		t.Errorf("scope = %q, want /app/", manifest.Scope)
	}
	if manifest.Name == "" || manifest.ShortName == "" {
		t.Errorf("manifest name/short_name must be non-empty: %+v", manifest)
	}
	wantIcons := map[string]string{
		"/icons/icon-192.png": "image/png",
		"/icons/icon-512.png": "image/png",
		"/icons/icon.svg":     "image/svg+xml",
	}
	for _, icon := range manifest.Icons {
		if wantType, ok := wantIcons[icon.Src]; ok && icon.Type == wantType {
			delete(wantIcons, icon.Src)
		}
	}
	if len(wantIcons) != 0 {
		t.Errorf("manifest missing expected icon entries: %v", wantIcons)
	}
}

func TestIconsPNGAndSVG(t *testing.T) {
	mux := newTestMux()
	pngCases := []struct {
		path string
		size int
	}{
		{"/apple-touch-icon.png", 180},
		{"/icons/icon-192.png", 192},
		{"/icons/icon-512.png", 512},
	}
	for _, tc := range pngCases {
		t.Run(tc.path, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, tc.path, nil)
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, req)

			if rec.Code != http.StatusOK {
				t.Fatalf("GET %s status = %d, want 200", tc.path, rec.Code)
			}
			if ct := rec.Header().Get("Content-Type"); ct != "image/png" {
				t.Errorf("Content-Type = %q, want image/png", ct)
			}
			cfg, err := png.DecodeConfig(bytes.NewReader(rec.Body.Bytes()))
			if err != nil {
				t.Fatalf("png.DecodeConfig(%s): %v", tc.path, err)
			}
			if cfg.Width != tc.size || cfg.Height != tc.size {
				t.Errorf("%s dimensions = %dx%d, want %dx%d", tc.path, cfg.Width, cfg.Height, tc.size, tc.size)
			}
		})
	}

	req := httptest.NewRequest(http.MethodGet, "/icons/icon.svg", nil)
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /icons/icon.svg status = %d, want 200", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "image/svg+xml") {
		t.Errorf("Content-Type = %q, want image/svg+xml", ct)
	}
	if !strings.Contains(rec.Body.String(), "<svg") {
		t.Errorf("SVG response missing <svg root element")
	}
}

func TestServiceWorkerAndAppScript(t *testing.T) {
	mux := newTestMux()

	swReq := httptest.NewRequest(http.MethodGet, "/app/sw.js", nil)
	swRec := httptest.NewRecorder()
	mux.ServeHTTP(swRec, swReq)

	if swRec.Code != http.StatusOK {
		t.Fatalf("GET /app/sw.js status = %d, want 200", swRec.Code)
	}
	if ct := swRec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "application/javascript") {
		t.Errorf("Content-Type = %q, want application/javascript", ct)
	}
	if cc := swRec.Header().Get("Cache-Control"); cc != "no-cache" {
		t.Errorf("Cache-Control = %q, want no-cache", cc)
	}
	if scope := swRec.Header().Get("Service-Worker-Allowed"); scope != "/app/" {
		t.Errorf("Service-Worker-Allowed = %q, want /app/", scope)
	}
	swBody := swRec.Body.String()
	for _, want := range []string{
		"/v1/",
		"/mcp",
		"Authorization",
		"Cookie",
		"SHELL_ASSET_SET",
	} {
		if !strings.Contains(swBody, want) {
			t.Errorf("sw.js missing %q", want)
		}
	}

	appReq := httptest.NewRequest(http.MethodGet, "/app/app.js", nil)
	appRec := httptest.NewRecorder()
	mux.ServeHTTP(appRec, appReq)
	if appRec.Code != http.StatusOK {
		t.Fatalf("GET /app/app.js status = %d, want 200", appRec.Code)
	}
	if ct := appRec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "application/javascript") {
		t.Errorf("Content-Type = %q, want application/javascript", ct)
	}
	if !strings.Contains(appRec.Body.String(), "register('/app/sw.js', { scope: '/app/' })") {
		t.Errorf("app.js missing scoped service worker registration")
	}
}

func TestMethodsAndUnknownPaths(t *testing.T) {
	mux := newTestMux()

	headReq := httptest.NewRequest(http.MethodHead, "/app", nil)
	headRec := httptest.NewRecorder()
	mux.ServeHTTP(headRec, headReq)
	if headRec.Code != http.StatusOK {
		t.Errorf("HEAD /app status = %d, want 200", headRec.Code)
	}
	if headRec.Body.Len() != 0 {
		t.Errorf("HEAD /app returned %d bytes, want 0", headRec.Body.Len())
	}

	postReq := httptest.NewRequest(http.MethodPost, "/app", nil)
	postRec := httptest.NewRecorder()
	mux.ServeHTTP(postRec, postReq)
	if postRec.Code != http.StatusMethodNotAllowed {
		t.Errorf("POST /app status = %d, want 405", postRec.Code)
	}

	directHandler := newAssetHandler(routes[0])
	directRec := httptest.NewRecorder()
	directHandler.ServeHTTP(directRec, httptest.NewRequest(http.MethodPost, "/app", nil))
	if directRec.Code != http.StatusMethodNotAllowed {
		t.Errorf("direct POST /app status = %d, want 405", directRec.Code)
	}
	if allow := directRec.Header().Get("Allow"); allow != "GET, HEAD" {
		t.Errorf("Allow = %q, want GET, HEAD", allow)
	}

	for _, unknown := range []string{"/app/unknown", "/icons/missing.png", "/does-not-exist"} {
		req := httptest.NewRequest(http.MethodGet, unknown, nil)
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		if rec.Code != http.StatusNotFound {
			t.Errorf("GET %s status = %d, want 404", unknown, rec.Code)
		}
	}
}
