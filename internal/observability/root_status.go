package observability

import (
	"bytes"
	"context"
	"encoding/json"
	"html/template"
	"net/http"
	"slices"
	"strconv"
	"strings"
)

const (
	rootStatusServiceName = "ChefGroep Smart Load Orchestra"
	rootStatusCSP         = "default-src 'none'; style-src 'unsafe-inline'; img-src 'none'; script-src 'none'; base-uri 'none'; form-action 'none'; frame-ancestors 'none'"
)

// RootStatusConfig configures the public GET / status and overview handler.
type RootStatusConfig struct {
	Health   *Health
	Planes   []string
	Version  string
	MobileUI bool
}

// RootStatusPayload is the structured JSON representation returned by GET /
// when the caller requests application/json or does not accept text/html.
type RootStatusPayload struct {
	Service   string   `json:"service"`
	Status    string   `json:"status"`
	Version   string   `json:"version,omitempty"`
	Planes    []string `json:"planes"`
	Endpoints []string `json:"endpoints"`
}

type rootStatusEndpointView struct {
	Path      string
	Label     string
	Clickable bool
}

type rootStatusPlaneView struct {
	Name        string
	Description string
}

type rootStatusHTMLView struct {
	Service   string
	Status    string
	IsOK      bool
	Version   string
	Planes    []rootStatusPlaneView
	Endpoints []rootStatusEndpointView
}

var rootStatusTemplate = template.Must(template.New("root-status").Parse(`<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>{{.Service}} — Status</title>
<style>
:root{color-scheme:light dark;--bg:#f8fafc;--card:#ffffff;--fg:#0f172a;--muted:#475569;--border:#e2e8f0;--ok-bg:#dcfce7;--ok-fg:#166534;--deg-bg:#fef3c7;--deg-fg:#92400e;--code:#f1f5f9;--link:#0369a1}
@media (prefers-color-scheme:dark){:root{--bg:#0b1120;--card:#111827;--fg:#f1f5f9;--muted:#94a3b8;--border:#1e293b;--ok-bg:#052e16;--ok-fg:#86efac;--deg-bg:#451a03;--deg-fg:#fcd34d;--code:#1e293b;--link:#38bdf8}}
*{box-sizing:border-box}
body{margin:0;font-family:system-ui,-apple-system,Segoe UI,Roboto,sans-serif;background:var(--bg);color:var(--fg);line-height:1.5}
main{max-width:760px;margin:0 auto;padding:2.5rem 1.25rem}
header{display:flex;flex-wrap:wrap;align-items:center;justify-content:space-between;gap:1rem;margin-bottom:1.75rem}
h1{font-size:1.5rem;margin:0;letter-spacing:-0.01em}
.subtitle{margin:.25rem 0 0;color:var(--muted);font-size:.95rem}
.badges{display:flex;flex-wrap:wrap;align-items:center;gap:.5rem}
.badge{display:inline-flex;align-items:center;gap:.4rem;padding:.3rem .7rem;border-radius:999px;font-size:.82rem;font-weight:600;border:1px solid var(--border)}
.badge-ok{background:var(--ok-bg);color:var(--ok-fg);border-color:transparent}
.badge-degraded{background:var(--deg-bg);color:var(--deg-fg);border-color:transparent}
.badge-version{background:var(--card);color:var(--muted);font-family:ui-monospace,SFMono-Regular,Menlo,monospace}
.dot{width:.5rem;height:.5rem;border-radius:50%;background:currentColor;display:inline-block}
section{background:var(--card);border:1px solid var(--border);border-radius:.75rem;padding:1.25rem 1.5rem;margin-bottom:1.25rem}
h2{font-size:.95rem;text-transform:uppercase;letter-spacing:.04em;color:var(--muted);margin:0 0 1rem}
.planes{display:grid;grid-template-columns:repeat(auto-fit,minmax(190px,1fr));gap:.75rem}
.plane{border:1px solid var(--border);border-radius:.5rem;padding:.75rem .9rem}
.plane-name{font-weight:600;font-family:ui-monospace,SFMono-Regular,Menlo,monospace;font-size:.9rem}
.plane-desc{font-size:.85rem;color:var(--muted);margin-top:.2rem}
ul.endpoints{list-style:none;margin:0;padding:0;display:grid;gap:.5rem}
ul.endpoints li{display:flex;flex-wrap:wrap;align-items:center;justify-content:space-between;gap:.5rem;padding:.55rem .75rem;border-radius:.5rem;background:var(--code);font-size:.9rem}
code{font-family:ui-monospace,SFMono-Regular,Menlo,monospace;font-size:.88rem}
a{color:var(--link);text-decoration:none}
a:hover,a:focus-visible{text-decoration:underline}
.ep-label{color:var(--muted);font-size:.82rem}
footer{margin-top:1.5rem;color:var(--muted);font-size:.82rem;display:flex;flex-wrap:wrap;justify-content:space-between;gap:.5rem}
</style>
</head>
<body>
<main>
<header>
<div>
<h1>{{.Service}}</h1>
<p class="subtitle">Multi-plane ephemeral workload orchestrator</p>
</div>
<div class="badges">
<span class="badge {{if .IsOK}}badge-ok{{else}}badge-degraded{{end}}" role="status"><span class="dot" aria-hidden="true"></span>Readiness: {{.Status}}</span>
{{if .Version}}<span class="badge badge-version">{{.Version}}</span>{{end}}
</div>
</header>
<section aria-labelledby="planes-heading">
<h2 id="planes-heading">Active Planes</h2>
<div class="planes">
{{range .Planes}}<div class="plane"><div class="plane-name">{{.Name}}</div><div class="plane-desc">{{.Description}}</div></div>{{end}}
</div>
</section>
<section aria-labelledby="endpoints-heading">
<h2 id="endpoints-heading">Public Endpoints</h2>
<ul class="endpoints">
{{range .Endpoints}}<li>{{if .Clickable}}<a href="{{.Path}}"><code>{{.Path}}</code></a>{{else}}<code>{{.Path}}</code>{{end}}<span class="ep-label">{{.Label}}</span></li>{{end}}
</ul>
</section>
<footer>
<span>Public status overview — no credentials or tenant data exposed.</span>
<span>JSON: <code>Accept: application/json</code></span>
</footer>
</main>
</body>
</html>
`))

// NewRootStatusHandler returns an http.Handler for exact GET/HEAD / that serves
// a public status overview in HTML or JSON based on the request Accept header.
func NewRootStatusHandler(cfg RootStatusConfig) http.Handler {
	planes := normalizeRootPlanes(cfg)
	version := strings.TrimSpace(cfg.Version)
	endpoints := buildRootEndpoints(planes, cfg.MobileUI)
	endpointPaths := make([]string, len(endpoints))
	for i, ep := range endpoints {
		endpointPaths[i] = ep.Path
	}
	planeViews := buildRootPlaneViews(planes)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" {
			http.NotFound(w, r)
			return
		}
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			w.Header().Set("Allow", "GET, HEAD")
			http.Error(w, http.StatusText(http.StatusMethodNotAllowed), http.StatusMethodNotAllowed)
			return
		}
		status := evaluateRootReadiness(r.Context(), cfg.Health)
		if prefersHTML(r.Header.Get("Accept")) {
			writeRootStatusHTML(w, r, rootStatusHTMLView{
				Service:   rootStatusServiceName,
				Status:    status,
				IsOK:      status == "ok",
				Version:   version,
				Planes:    planeViews,
				Endpoints: endpoints,
			})
			return
		}
		writeRootStatusJSON(w, r, RootStatusPayload{
			Service:   rootStatusServiceName,
			Status:    status,
			Version:   version,
			Planes:    slices.Clone(planes),
			Endpoints: slices.Clone(endpointPaths),
		})
	})
}

func normalizeRootPlanes(cfg RootStatusConfig) []string {
	if len(cfg.Planes) > 0 {
		return slices.Clone(cfg.Planes)
	}
	if cfg.Health != nil && len(cfg.Health.planes) > 0 {
		return slices.Clone(cfg.Health.planes)
	}
	return []string{}
}

func evaluateRootReadiness(ctx context.Context, health *Health) string {
	if health == nil {
		return "degraded"
	}
	for _, err := range health.CheckAll(ctx) {
		if err != nil {
			return "degraded"
		}
	}
	return "ok"
}

func buildRootPlaneViews(planes []string) []rootStatusPlaneView {
	views := make([]rootStatusPlaneView, 0, len(planes))
	for _, p := range planes {
		views = append(views, rootStatusPlaneView{
			Name:        p,
			Description: rootPlaneDescription(p),
		})
	}
	return views
}

func rootPlaneDescription(plane string) string {
	switch plane {
	case "control":
		return "Placement, scheduling & job orchestration"
	case "node":
		return "Runner enrollment, leases & execution handoff"
	case "telemetry":
		return "Logs, events & operational metrics ingestion"
	default:
		return "Configured service plane"
	}
}

func buildRootEndpoints(planes []string, mobileUI bool) []rootStatusEndpointView {
	endpoints := []rootStatusEndpointView{
		{Path: "/healthz", Label: "Liveness probe", Clickable: true},
		{Path: "/readyz", Label: "Readiness probe", Clickable: true},
		{Path: "/.well-known/oauth-protected-resource", Label: "OAuth 2.0 Protected Resource Metadata", Clickable: true},
	}
	if mobileUI {
		endpoints = append(endpoints, rootStatusEndpointView{Path: "/app", Label: "Mobile operator PWA", Clickable: true})
	}
	hasControl := false
	for _, plane := range planes {
		switch plane {
		case "control":
			hasControl = true
			endpoints = append(endpoints, rootStatusEndpointView{Path: "/v1/control/*", Label: "Control plane API (authenticated)"})
		case "node":
			endpoints = append(endpoints, rootStatusEndpointView{Path: "/v1/node/*", Label: "Node plane API (JWKS authenticated)"})
		case "telemetry":
			endpoints = append(endpoints, rootStatusEndpointView{Path: "/v1/telemetry/*", Label: "Telemetry plane API (authenticated)"})
		}
	}
	if hasControl {
		endpoints = append(endpoints, rootStatusEndpointView{Path: "/mcp", Label: "Model Context Protocol endpoint (authenticated)"})
	}
	return endpoints
}

func writeRootStatusHTML(w http.ResponseWriter, r *http.Request, view rootStatusHTMLView) {
	var buf bytes.Buffer
	if err := rootStatusTemplate.Execute(&buf, view); err != nil {
		http.Error(w, http.StatusText(http.StatusInternalServerError), http.StatusInternalServerError)
		return
	}
	h := w.Header()
	h.Set("Content-Type", "text/html; charset=utf-8")
	h.Set("Cache-Control", "no-store")
	h.Set("Vary", "Accept")
	h.Set("X-Content-Type-Options", "nosniff")
	h.Set("Referrer-Policy", "no-referrer")
	h.Set("Content-Security-Policy", rootStatusCSP)
	w.WriteHeader(http.StatusOK)
	if r.Method == http.MethodHead {
		return
	}
	_, _ = w.Write(buf.Bytes())
}

func writeRootStatusJSON(w http.ResponseWriter, r *http.Request, payload RootStatusPayload) {
	raw, err := json.Marshal(payload)
	if err != nil {
		http.Error(w, http.StatusText(http.StatusInternalServerError), http.StatusInternalServerError)
		return
	}
	raw = append(raw, '\n')
	h := w.Header()
	h.Set("Content-Type", "application/json; charset=utf-8")
	h.Set("Cache-Control", "no-store")
	h.Set("Vary", "Accept")
	h.Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(http.StatusOK)
	if r.Method == http.MethodHead {
		return
	}
	_, _ = w.Write(raw)
}

// prefersHTML evaluates an HTTP Accept header per RFC 9110 §12.5.1 and returns
// true when text/html is accepted with a quality at least as high as
// application/json. An empty Accept header defaults to HTML for browsers.
func prefersHTML(accept string) bool {
	if strings.TrimSpace(accept) == "" {
		return true
	}
	htmlQ := acceptQuality(accept, "text", "html")
	if htmlQ <= 0 {
		return false
	}
	jsonQ := acceptQuality(accept, "application", "json")
	return htmlQ >= jsonQ
}

func acceptQuality(accept, wantType, wantSub string) float64 {
	bestSpec := 0
	bestQ := 0.0
	for part := range strings.SplitSeq(accept, ",") {
		mediaType, q, ok := parseAcceptRange(part)
		if !ok {
			continue
		}
		spec := matchMediaSpecificity(mediaType, wantType, wantSub)
		if spec == 0 {
			continue
		}
		if spec > bestSpec || (spec == bestSpec && q > bestQ) {
			bestSpec = spec
			bestQ = q
		}
	}
	return bestQ
}

func parseAcceptRange(raw string) (string, float64, bool) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return "", 0, false
	}
	media, params, hasParams := strings.Cut(raw, ";")
	media = strings.ToLower(strings.TrimSpace(media))
	if media == "" {
		return "", 0, false
	}
	q := 1.0
	if !hasParams {
		return media, q, true
	}
	for param := range strings.SplitSeq(params, ";") {
		k, v, ok := strings.Cut(strings.TrimSpace(param), "=")
		if !ok || !strings.EqualFold(strings.TrimSpace(k), "q") {
			continue
		}
		parsed, err := strconv.ParseFloat(strings.TrimSpace(v), 64)
		if err != nil || parsed < 0 || parsed > 1 {
			return "", 0, false
		}
		q = parsed
	}
	return media, q, true
}

func matchMediaSpecificity(mediaType, wantType, wantSub string) int {
	t, sub, ok := strings.Cut(mediaType, "/")
	if !ok {
		return 0
	}
	if t == wantType && sub == wantSub {
		return 3
	}
	if t == wantType && sub == "*" {
		return 2
	}
	if t == "*" && sub == "*" {
		return 1
	}
	return 0
}
