package main

import (
	"encoding/json"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	controlhttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/control"
)

const (
	protectedResourceMetadataPath    = "/.well-known/oauth-protected-resource"
	protectedResourceMetadataMCPPath = "/.well-known/oauth-protected-resource/mcp"
)

type protectedResourceMetadataDocument struct {
	Resource                      string   `json:"resource"`
	AuthorizationServers          []string `json:"authorization_servers"`
	BearerMethodsSupported        []string `json:"bearer_methods_supported"`
	DPoPSigningAlgValuesSupported []string `json:"dpop_signing_alg_values_supported"`
	ScopesSupported               []string `json:"scopes_supported"`
}

type protectedResourceMetadataHandler struct {
	payload    []byte
	mcpPayload []byte
	paths      []string
}

func mcpResourceURL(baseResource string) string {
	trimmed := strings.TrimRight(strings.TrimSpace(baseResource), "/")
	if trimmed == "" {
		return ""
	}
	if strings.HasSuffix(trimmed, "/mcp") {
		return trimmed
	}
	return trimmed + "/mcp"
}

func mcpResourceMetadataURL(baseResource string) string {
	parsed, err := url.Parse(strings.TrimSpace(baseResource))
	if err != nil || parsed.Scheme == "" || parsed.Host == "" {
		return ""
	}
	return parsed.Scheme + "://" + parsed.Host + protectedResourceMetadataMCPPath
}

// newProtectedResourceMetadata constructs an immutable RFC 9728 protected
// resource metadata handler from the configured resource audience, OIDC issuer,
// and Control Plane scope policy. Returns nil if any required input is absent.
func newProtectedResourceMetadata(resource string, issuer string, scopes controlhttp.ScopePolicy) *protectedResourceMetadataHandler {
	normalizedResource := normalizeMetadataURL(resource)
	normalizedIssuer := normalizeMetadataURL(issuer)
	supportedScopes := collectSupportedScopes(scopes)
	if normalizedResource == "" || normalizedIssuer == "" || len(supportedScopes) == 0 {
		return nil
	}
	doc := protectedResourceMetadataDocument{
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
	mcpDoc.Resource = mcpResourceURL(normalizedResource)
	mcpPayload, err := json.Marshal(mcpDoc)
	if err != nil {
		return nil
	}
	return &protectedResourceMetadataHandler{
		payload:    payload,
		mcpPayload: mcpPayload,
		paths:      protectedResourceMetadataPaths(normalizedResource),
	}
}

func (h *protectedResourceMetadataHandler) mount(mux *http.ServeMux) {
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
		if _, ok := mounted[protectedResourceMetadataMCPPath]; !ok {
			mux.Handle("GET "+protectedResourceMetadataMCPPath, h)
			mux.Handle("OPTIONS "+protectedResourceMetadataMCPPath, h)
		}
	}
}

func (h *protectedResourceMetadataHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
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
	if strings.TrimRight(r.URL.Path, "/") == protectedResourceMetadataMCPPath && len(h.mcpPayload) > 0 {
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
	paths := []string{protectedResourceMetadataPath}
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
	paths = append(paths, protectedResourceMetadataPath+trimmed)
	if strings.HasSuffix(escapedPath, "/") {
		paths = append(paths, protectedResourceMetadataPath+trimmed+"/{$}")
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
