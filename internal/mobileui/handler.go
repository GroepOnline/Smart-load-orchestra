// Package mobileui serves the opt-in embedded Svelte 5 mobile operator PWA at /app.
package mobileui

import (
	"fmt"
	"io/fs"
	"mime"
	"net/http"
	"os"
	"path"
	"strconv"
	"strings"
)

const (
	// EnvEnabled is the environment variable that opts into serving the mobile PWA at /app.
	EnvEnabled = "CHEF_MOBILE_UI_ENABLED"

	prefix = "/app"
)

// Enabled reports whether the opt-in mobile PWA should be mounted on /app.
// A true CLI flag always enables it; otherwise CHEF_MOBILE_UI_ENABLED is parsed.
func Enabled(flagValue bool) (bool, error) {
	if flagValue {
		return true, nil
	}
	raw := strings.TrimSpace(os.Getenv(EnvEnabled))
	if raw == "" {
		return false, nil
	}
	value, err := strconv.ParseBool(raw)
	if err != nil {
		return false, fmt.Errorf("invalid %s %q: expected boolean", EnvEnabled, raw)
	}
	return value, nil
}

// Mount registers the embedded mobile PWA under /app and /app/ when enabled.
// When disabled, no routes are mounted so /app continues to return 404.
func Mount(mux *http.ServeMux, enabled bool, cfgs ...AuthConfig) {
	if !enabled || mux == nil {
		return
	}
	h := NewHandler(cfgs...)
	mux.Handle("/app", h)
	mux.Handle("/app/", h)
}

// NewHandler returns an http.Handler serving the embedded mobile PWA from /app.
func NewHandler(cfgs ...AuthConfig) http.Handler {
	var cfg AuthConfig
	if len(cfgs) > 0 {
		cfg = cfgs[0]
	}
	return newHandlerFromFS(distFS(), cfg)
}

func newHandlerFromFS(assets fs.FS, cfg AuthConfig) http.Handler {
	authPayload, csp := buildAuthConfigPayload(cfg)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			w.Header().Set("Allow", "GET, HEAD")
			http.Error(w, http.StatusText(http.StatusMethodNotAllowed), http.StatusMethodNotAllowed)
			return
		}
		rel, ok := normalizeAssetPath(r.URL.Path)
		if !ok {
			http.NotFound(w, r)
			return
		}
		if rel == authConfigFile {
			serveAuthConfig(w, r, authPayload, csp)
			return
		}
		if rel == "" {
			serveEmbeddedFile(w, r, assets, "index.html", csp)
			return
		}
		if _, err := fs.Stat(assets, rel); err == nil {
			serveEmbeddedFile(w, r, assets, rel, csp)
			return
		}
		if strings.Contains(path.Base(rel), ".") {
			http.NotFound(w, r)
			return
		}
		serveEmbeddedFile(w, r, assets, "index.html", csp)
	})
}

func serveAuthConfig(w http.ResponseWriter, r *http.Request, payload []byte, csp string) {
	setSecurityHeaders(w.Header(), authConfigFile, csp)
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Content-Length", strconv.Itoa(len(payload)))
	w.WriteHeader(http.StatusOK)
	if r.Method == http.MethodHead {
		return
	}
	_, _ = w.Write(payload)
}

func normalizeAssetPath(reqPath string) (string, bool) {
	if reqPath == prefix || reqPath == prefix+"/" {
		return "", true
	}
	if !strings.HasPrefix(reqPath, prefix+"/") {
		return "", false
	}
	trimmed := strings.TrimPrefix(reqPath, prefix+"/")
	cleaned := path.Clean("/" + trimmed)
	cleaned = strings.TrimPrefix(cleaned, "/")
	if cleaned == "" || cleaned == "." {
		return "", true
	}
	return cleaned, true
}

func serveEmbeddedFile(w http.ResponseWriter, r *http.Request, assets fs.FS, name string, csp string) {
	data, err := fs.ReadFile(assets, name)
	if err != nil {
		http.NotFound(w, r)
		return
	}
	setSecurityHeaders(w.Header(), name, csp)
	w.Header().Set("Content-Type", contentTypeFor(name))
	w.Header().Set("Content-Length", strconv.Itoa(len(data)))
	w.WriteHeader(http.StatusOK)
	if r.Method == http.MethodHead {
		return
	}
	_, _ = w.Write(data) //nolint:gosec // G705: serves static bytes from compiled embed.FS with explicit Content-Type and CSP
}

func setSecurityHeaders(h http.Header, name string, csp string) {
	h.Set("Content-Security-Policy", csp)
	h.Set("X-Content-Type-Options", "nosniff")
	h.Set("Referrer-Policy", "no-referrer")
	switch {
	case name == "sw.js":
		h.Set("Service-Worker-Allowed", "/app/")
		h.Set("Cache-Control", "no-cache")
	case name == "manifest.webmanifest":
		h.Set("Cache-Control", "no-cache")
	case strings.HasPrefix(name, "assets/"):
		h.Set("Cache-Control", "public, max-age=31536000, immutable")
	default:
		h.Set("Cache-Control", "no-store")
	}
}

func contentTypeFor(name string) string {
	switch path.Ext(name) {
	case ".html":
		return "text/html; charset=utf-8"
	case ".js", ".mjs":
		return "application/javascript; charset=utf-8"
	case ".css":
		return "text/css; charset=utf-8"
	case ".webmanifest":
		return "application/manifest+json; charset=utf-8"
	case ".png":
		return "image/png"
	case ".svg":
		return "image/svg+xml"
	default:
		if detected := mime.TypeByExtension(path.Ext(name)); detected != "" {
			return detected
		}
		return "application/octet-stream"
	}
}
