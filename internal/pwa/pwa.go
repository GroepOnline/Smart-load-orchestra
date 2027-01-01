// Package pwa serves the embedded standalone iOS Safari PWA foundation under /app.
package pwa

import (
	"embed"
	"net/http"
)

// AppShellCSP is the strict Content-Security-Policy applied to /app HTML documents.
// It keeps scripts, styles, images, manifest, worker, and connect requests
// restricted to same-origin while leaving / zero-script via rootStatusCSP.
const AppShellCSP = "default-src 'none'; script-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self'; manifest-src 'self'; worker-src 'self'; connect-src 'self'; base-uri 'none'; form-action 'none'; frame-ancestors 'none'"

//go:embed assets/*
var assetsFS embed.FS

type staticRoute struct {
	pattern      string
	assetPath    string
	contentType  string
	cacheControl string
	extraHeaders map[string]string
}

var routes = []staticRoute{
	{
		pattern:      "GET /app",
		assetPath:    "assets/index.html",
		contentType:  "text/html; charset=utf-8",
		cacheControl: "no-cache",
		extraHeaders: map[string]string{
			"Content-Security-Policy": AppShellCSP,
		},
	},
	{
		pattern:      "GET /app/{$}",
		assetPath:    "assets/index.html",
		contentType:  "text/html; charset=utf-8",
		cacheControl: "no-cache",
		extraHeaders: map[string]string{
			"Content-Security-Policy": AppShellCSP,
		},
	},
	{
		pattern:      "GET /app/app.js",
		assetPath:    "assets/app.js",
		contentType:  "application/javascript; charset=utf-8",
		cacheControl: "no-cache",
	},
	{
		pattern:      "GET /app/sw.js",
		assetPath:    "assets/sw.js",
		contentType:  "application/javascript; charset=utf-8",
		cacheControl: "no-cache",
		extraHeaders: map[string]string{
			"Service-Worker-Allowed": "/app/",
		},
	},
	{
		pattern:      "GET /manifest.webmanifest",
		assetPath:    "assets/manifest.webmanifest",
		contentType:  "application/manifest+json; charset=utf-8",
		cacheControl: "public, max-age=3600",
	},
	{
		pattern:      "GET /apple-touch-icon.png",
		assetPath:    "assets/apple-touch-icon.png",
		contentType:  "image/png",
		cacheControl: "public, max-age=86400",
	},
	{
		pattern:      "GET /icons/icon-192.png",
		assetPath:    "assets/icon-192.png",
		contentType:  "image/png",
		cacheControl: "public, max-age=86400",
	},
	{
		pattern:      "GET /icons/icon-512.png",
		assetPath:    "assets/icon-512.png",
		contentType:  "image/png",
		cacheControl: "public, max-age=86400",
	},
	{
		pattern:      "GET /icons/icon.svg",
		assetPath:    "assets/icon.svg",
		contentType:  "image/svg+xml; charset=utf-8",
		cacheControl: "public, max-age=86400",
	},
}

// RegisterRoutes mounts the standalone iOS Safari PWA routes on mux.
func RegisterRoutes(mux *http.ServeMux) {
	for _, route := range routes {
		mux.Handle(route.pattern, newAssetHandler(route))
	}
}

func newAssetHandler(route staticRoute) http.Handler {
	data, err := assetsFS.ReadFile(route.assetPath)
	if err != nil {
		panic("pwa: missing embedded asset " + route.assetPath + ": " + err.Error())
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			w.Header().Set("Allow", "GET, HEAD")
			http.Error(w, http.StatusText(http.StatusMethodNotAllowed), http.StatusMethodNotAllowed)
			return
		}
		h := w.Header()
		h.Set("Content-Type", route.contentType)
		h.Set("Cache-Control", route.cacheControl)
		h.Set("X-Content-Type-Options", "nosniff")
		h.Set("Referrer-Policy", "no-referrer")
		for k, v := range route.extraHeaders {
			h.Set(k, v)
		}
		w.WriteHeader(http.StatusOK)
		if r.Method == http.MethodHead {
			return
		}
		_, _ = w.Write(data)
	})
}
