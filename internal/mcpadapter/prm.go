package mcpadapter

import (
	"encoding/json"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	controlhttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/control"
)

const (
	// ProtectedResourceMetadataPath is the root RFC 9728 well-known path.
	ProtectedResourceMetadataPath = "/.well-known/oauth-protected-resource"
	// ProtectedResourceMetadataMCPPath is the MCP-scoped RFC 9728 well-known path.
	ProtectedResourceMetadataMCPPath = "/.well-known/oauth-protected-resource/mcp"
)

// ProtectedResourceMetadataDocument is the JSON payload served at RFC 9728
// protected resource metadata endpoints.
type ProtectedResourceMetadataDocument struct {
	Resource                      string   `json:"resource"`
	AuthorizationServers          []string `json:"authorization_servers"`
	BearerMethodsSupported        []string `json:"bearer_methods_supported"`
	DPoPSigningAlgValuesSupported []string `json:"dpop_signing_alg_values_supported"`
	ScopesSupported               []string `json:"scopes_supported"`
}

// ProtectedResourceMetadataHandler serves immutable RFC 9728 protected resource
// metadata for both the base control resource and the /mcp endpoint.
type ProtectedResourceMetadataHandler struct {
	payload    []byte
	mcpPayload []byte
	paths      []string
}

// MCPResourceURL returns the canonical /mcp resource URL for a base resource.
func MCPResourceURL(baseResource string) string {
	trimmed := strings.TrimRight(strings.TrimSpace(baseResource), "/")
	if trimmed == "" {
		return ""
	}
	if strings.HasSuffix(trimmed, "/mcp") {
		return trimmed
	}
	return trimmed + "/mcp"
}

// MCPResourceMetadataURL returns the RFC 9728 metadata URL for the /mcp endpoint.
func MCPResourceMetadataURL(baseResource string) string {
	parsed, err := url.Parse(strings.TrimSpace(baseResource))
	if err != nil || parsed.Scheme == "" || parsed.Host == "" {
		return ""
	}
	return parsed.Scheme + "://" + parsed.Host + ProtectedResourceMetadataMCPPath
}

// NewProtectedResourceMetadata constructs an immutable RFC 9728 protected
// resource metadata handler from the configured resource audience, OIDC issuer,
// and Control Plane scope policy. Returns nil if any required input is absent.
func NewProtectedResourceMetadata(resource string, issuer string, scopes controlhttp.ScopePolicy) *ProtectedResourceMetadataHandler {
	normalizedResource := normalizeMetadataURL(resource)
	normalizedIssuer := normalizeMetadataURL(issuer)
	supportedScopes := collectSupportedScopes(scopes)
	if normalizedResource == "" || normalizedIssuer == "" || len(supportedScopes) == 0 {
		return nil
	}
	doc := ProtectedResourceMetadataDocument{
		Resource:                      normalizedResource,
		AuthorizationServers:          []string{normalizedIssuer},
		BearerMethodsSupported:        []string{"header"},
		DPoPSigningAlgValuesSupported: []string{"ES256", "EdDSA"},
		ScopesSupported:               supportedScopes,
	}
	payload, err := json.Marshal(doc)
	if err != nil {
		return nil
	}
	mcpDoc := doc
	mcpDoc.Resource = MCPResourceURL(normalizedResource)
	mcpPayload, err := json.Marshal(mcpDoc)
	if err != nil {
		return nil
	}
	return &ProtectedResourceMetadataHandler{
		payload:    payload,
		mcpPayload: mcpPayload,
		paths:      protectedResourceMetadataPaths(normalizedResource),
	}
}

// Mount registers all protected resource metadata routes on mux.
func (h *ProtectedResourceMetadataHandler) Mount(mux *http.ServeMux) {
	if h == nil || mux == nil {
		return
	}
	mounted := make(map[string]struct{}, len(h.paths)+1)
	for _, pattern := range h.paths {
		if _, ok := mounted[pattern]; ok {
			continue
		}
		mounted[pattern] = struct{}{}
		mux.Handle("GET "+pattern, h)
		mux.Handle("OPTIONS "+pattern, h)
	}
	if len(h.mcpPayload) > 0 {
		if _, ok := mounted[ProtectedResourceMetadataMCPPath]; !ok {
			mux.Handle("GET "+ProtectedResourceMetadataMCPPath, h)
			mux.Handle("OPTIONS "+ProtectedResourceMetadataMCPPath, h)
		}
	}
}

// ServeHTTP serves the RFC 9728 metadata document with CORS and security headers.
func (h *ProtectedResourceMetadataHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	headers := w.Header()
	headers.Set("Cache-Control", "no-store")
	headers.Set("X-Content-Type-Options", "nosniff")
	headers.Set("Referrer-Policy", "no-referrer")
	headers.Set("Access-Control-Allow-Origin", "*")
	headers.Set("Access-Control-Allow-Methods", "GET, HEAD, OPTIONS")
	headers.Set("Access-Control-Allow-Headers", "Accept, Authorization, DPoP")

	if r.Method == http.MethodOptions {
		headers.Set("Allow", "GET, HEAD, OPTIONS")
		w.WriteHeader(http.StatusNoContent)
		return
	}
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		headers.Set("Allow", "GET, HEAD, OPTIONS")
		writeMetadataJSONError(w, http.StatusMethodNotAllowed, "method_not_allowed")
		return
	}
	if r.URL.RawQuery != "" {
		writeMetadataJSONError(w, http.StatusBadRequest, "invalid_query")
		return
	}

	payload := h.payload
	if strings.TrimRight(r.URL.Path, "/") == ProtectedResourceMetadataMCPPath && len(h.mcpPayload) > 0 {
		payload = h.mcpPayload
	}
	headers.Set("Content-Type", "application/json; charset=utf-8")
	headers.Set("Content-Length", strconv.Itoa(len(payload)))
	w.WriteHeader(http.StatusOK)
	if r.Method == http.MethodHead {
		return
	}
	_, _ = w.Write(payload)
}

func writeMetadataJSONError(w http.ResponseWriter, status int, code string) {
	body := []byte(`{"code":"` + code + `"}`)
	headers := w.Header()
	headers.Set("Content-Type", "application/json; charset=utf-8")
	headers.Set("Content-Length", strconv.Itoa(len(body)))
	w.WriteHeader(status)
	_, _ = w.Write(body)
}

func normalizeMetadataURL(raw string) string {
	return strings.TrimSpace(raw)
}

func protectedResourceMetadataPaths(resource string) []string {
	paths := []string{ProtectedResourceMetadataPath}
	parsed, err := url.Parse(resource)
	if err != nil || parsed.Scheme == "" || parsed.Host == "" {
		return paths
	}
	escapedPath := parsed.EscapedPath()
	if escapedPath == "" || escapedPath == "/" || strings.ContainsAny(escapedPath, "{}") {
		return paths
	}
	if !strings.HasPrefix(escapedPath, "/") {
		escapedPath = "/" + escapedPath
	}
	trimmed := strings.TrimRight(escapedPath, "/")
	if trimmed == "" {
		return paths
	}
	paths = append(paths, ProtectedResourceMetadataPath+trimmed)
	if strings.HasSuffix(escapedPath, "/") {
		paths = append(paths, ProtectedResourceMetadataPath+trimmed+"/{$}")
	}
	return paths
}

func collectSupportedScopes(policy controlhttp.ScopePolicy) []string {
	groups := [][]string{
		policy.Read,
		policy.Write,
		policy.Approve,
		policy.LeaseWrite,
		policy.WorkerLease,
	}
	seen := make(map[string]struct{}, 8)
	out := make([]string, 0, 8)
	for _, group := range groups {
		for _, raw := range group {
			scope := strings.TrimSpace(raw)
			if scope == "" {
				continue
			}
			if _, exists := seen[scope]; exists {
				continue
			}
			seen[scope] = struct{}{}
			out = append(out, scope)
		}
	}
	return out
}
