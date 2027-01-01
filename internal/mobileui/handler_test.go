package mobileui

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestEnabled(t *testing.T) {
	t.Setenv(EnvEnabled, "")
	got, err := Enabled(false)
	if err != nil || got {
		t.Fatalf("Enabled(false) with empty env = (%v, %v), want (false, nil)", got, err)
	}

	got, err = Enabled(true)
	if err != nil || !got {
		t.Fatalf("Enabled(true) = (%v, %v), want (true, nil)", got, err)
	}

	t.Setenv(EnvEnabled, "true")
	got, err = Enabled(false)
	if err != nil || !got {
		t.Fatalf("Enabled(false) with env=true = (%v, %v), want (true, nil)", got, err)
	}

	t.Setenv(EnvEnabled, "not-a-bool")
	if _, err := Enabled(false); err == nil {
		t.Fatal("Enabled(false) with invalid env succeeded, want error")
	}
}

func TestMountDisabledReturns404(t *testing.T) {
	mux := http.NewServeMux()
	Mount(mux, false)

	for _, target := range []string{"/app", "/app/", "/app/manifest.webmanifest", "/app/sw.js"} {
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, target, nil))
		if rec.Code != http.StatusNotFound {
			t.Errorf("GET %s with disabled mobileui = %d, want 404", target, rec.Code)
		}
	}
}

func TestMountEnabledServesPWAAssetsAndStrictCSP(t *testing.T) {
	mux := http.NewServeMux()
	Mount(mux, true)

	t.Run("root index and SPA fallback", func(t *testing.T) {
		for _, target := range []string{"/app", "/app/", "/app/runners", "/app/approvals"} {
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, target, nil))
			if rec.Code != http.StatusOK {
				t.Fatalf("GET %s status = %d, want 200", target, rec.Code)
			}
			if ct := rec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "text/html") {
				t.Errorf("GET %s Content-Type = %q, want text/html", target, ct)
			}
			if csp := rec.Header().Get("Content-Security-Policy"); !strings.Contains(csp, "script-src 'self'") {
				t.Errorf("GET %s CSP = %q, want script-src 'self'", target, csp)
			}
			if cc := rec.Header().Get("Cache-Control"); cc != "no-store" {
				t.Errorf("GET %s Cache-Control = %q, want no-store", target, cc)
			}
			if !strings.Contains(rec.Body.String(), "viewport-fit=cover") {
				t.Errorf("GET %s HTML missing viewport-fit=cover", target)
			}
		}
	})

	t.Run("manifest and service worker headers", func(t *testing.T) {
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/app/manifest.webmanifest", nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("GET manifest status = %d, want 200", rec.Code)
		}
		if ct := rec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "application/manifest+json") {
			t.Errorf("manifest Content-Type = %q", ct)
		}
		if !strings.Contains(rec.Body.String(), `"start_url": "/app"`) {
			t.Errorf("manifest missing start_url /app")
		}

		swRec := httptest.NewRecorder()
		mux.ServeHTTP(swRec, httptest.NewRequest(http.MethodGet, "/app/sw.js", nil))
		if swRec.Code != http.StatusOK {
			t.Fatalf("GET sw.js status = %d, want 200", swRec.Code)
		}
		if ct := swRec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "application/javascript") {
			t.Errorf("sw.js Content-Type = %q", ct)
		}
		if scope := swRec.Header().Get("Service-Worker-Allowed"); scope != "/app/" {
			t.Errorf("sw.js Service-Worker-Allowed = %q, want /app/", scope)
		}
	})

	t.Run("icons, HEAD, 405, and missing asset 404", func(t *testing.T) {
		iconRec := httptest.NewRecorder()
		mux.ServeHTTP(iconRec, httptest.NewRequest(http.MethodGet, "/app/apple-touch-icon.png", nil))
		if iconRec.Code != http.StatusOK || iconRec.Header().Get("Content-Type") != "image/png" {
			t.Errorf("apple-touch-icon.png = %d / %q", iconRec.Code, iconRec.Header().Get("Content-Type"))
		}

		headRec := httptest.NewRecorder()
		mux.ServeHTTP(headRec, httptest.NewRequest(http.MethodHead, "/app", nil))
		if headRec.Code != http.StatusOK || headRec.Body.Len() != 0 {
			t.Errorf("HEAD /app = %d, body len %d", headRec.Code, headRec.Body.Len())
		}

		postRec := httptest.NewRecorder()
		mux.ServeHTTP(postRec, httptest.NewRequest(http.MethodPost, "/app", nil))
		if postRec.Code != http.StatusMethodNotAllowed {
			t.Errorf("POST /app = %d, want 405", postRec.Code)
		}

		missRec := httptest.NewRecorder()
		mux.ServeHTTP(missRec, httptest.NewRequest(http.MethodGet, "/app/assets/missing.js", nil))
		if missRec.Code != http.StatusNotFound {
			t.Errorf("GET missing asset = %d, want 404", missRec.Code)
		}
	})
}
