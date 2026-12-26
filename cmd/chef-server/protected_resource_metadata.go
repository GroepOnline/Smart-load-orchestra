package main

import (
	"encoding/json"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"

	controlhttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/control"
)

const (
	protectedResourceMetadataPath = "/.well-known/oauth-protected-resource"
	protectedResourceDisplayName  = "ChefGroep Orchestra"
	protectedResourceAllowedHTTP  = "GET, HEAD, OPTIONS"
)

// protectedResourceMetadata is the RFC 9728 OAuth Protected Resource Metadata
// document advertised at /.well-known/oauth-protected-resource.
type protectedResourceMetadata struct {
	Resource               string   `json:"resource"`
	ResourceName           string   `json:"resource_name"`
	AuthorizationServers   []string `json:"authorization_servers"`
	BearerMethodsSupported []string `json:"bearer_methods_supported"`
	ScopesSupported        []string `json:"scopes_supported"`
}

func newProtectedResourceMetadata(cfg controlPlaneFile) *protectedResourceMetadata {
	issuer := normalizeHTTPSOrigin(os.Getenv("CHEF_BOOTSTRAP_OIDC_ISSUER"))
	if issuer == "" {
		return nil
	}
	rawResource := envOr(strings.TrimSpace(os.Getenv("CHEF_AUTH_RESOURCE")), "")
	if rawResource == "" {
		rawResource = cfg.Auth.Audience
	}
	resource := normalizeHTTPSOrigin(rawResource)
	if resource == "" {
		return nil
	}
	scopes := collectSupportedScopes(cfg.Scopes)
	if len(scopes) == 0 {
		return nil
	}
	return &protectedResourceMetadata{
		Resource:               resource,
		ResourceName:           protectedResourceDisplayName,
		AuthorizationServers:   []string{issuer},
		BearerMethodsSupported: []string{"header"},
		ScopesSupported:        scopes,
	}
}

func normalizeHTTPSOrigin(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || len(trimmed) > 2048 {
		return ""
	}
	parsed, err := url.Parse(trimmed)
	if err != nil || parsed.Scheme != "https" || parsed.Host == "" || parsed.User != nil || parsed.RawQuery != "" || parsed.Fragment != "" {
		return ""
	}
	pathname := strings.TrimRight(parsed.Path, "/")
	return parsed.Scheme + "://" + parsed.Host + pathname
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
		for _, scope := range group {
			trimmed := strings.TrimSpace(scope)
			if trimmed == "" {
				continue
			}
			if _, ok := seen[trimmed]; ok {
				continue
			}
			seen[trimmed] = struct{}{}
			out = append(out, trimmed)
		}
	}
	return out
}

func mountProtectedResourceMetadata(mux *http.ServeMux, meta *protectedResourceMetadata) {
	if meta == nil {
		return
	}
	body, err := json.Marshal(meta)
	if err != nil {
		return
	}
	mux.HandleFunc("GET "+protectedResourceMetadataPath, func(w http.ResponseWriter, r *http.Request) {
		serveProtectedResourceMetadata(w, r, body, false)
	})
	mux.HandleFunc("HEAD "+protectedResourceMetadataPath, func(w http.ResponseWriter, r *http.Request) {
		serveProtectedResourceMetadata(w, r, body, true)
	})
	mux.HandleFunc("OPTIONS "+protectedResourceMetadataPath, func(w http.ResponseWriter, _ *http.Request) {
		setProtectedResourceHeaders(w.Header())
		w.Header().Set("Allow", protectedResourceAllowedHTTP)
		w.WriteHeader(http.StatusNoContent)
	})
}

func serveProtectedResourceMetadata(w http.ResponseWriter, r *http.Request, body []byte, headOnly bool) {
	if r.URL.RawQuery != "" {
		errBody := []byte(`{"code":"invalid_query"}`)
		h := w.Header()
		h.Set("Content-Type", "application/json; charset=utf-8")
		h.Set("Content-Length", strconv.Itoa(len(errBody)))
		h.Set("Cache-Control", "no-store")
		h.Set("X-Content-Type-Options", "nosniff")
		h.Set("Referrer-Policy", "no-referrer")
		w.WriteHeader(http.StatusBadRequest)
		if !headOnly {
			_, _ = w.Write(errBody)
		}
		return
	}
	h := w.Header()
	setProtectedResourceHeaders(h)
	h.Set("Content-Type", "application/json; charset=utf-8")
	h.Set("Content-Length", strconv.Itoa(len(body)))
	w.WriteHeader(http.StatusOK)
	if !headOnly {
		_, _ = w.Write(body)
	}
}

func setProtectedResourceHeaders(h http.Header) {
	h.Set("Cache-Control", "no-store")
	h.Set("X-Content-Type-Options", "nosniff")
	h.Set("Referrer-Policy", "no-referrer")
	h.Set("Access-Control-Allow-Origin", "*")
	h.Set("Access-Control-Allow-Methods", protectedResourceAllowedHTTP)
	h.Set("Access-Control-Allow-Headers", "Accept, Authorization")
}

func envOr(value, env string) string {
	if value != "" {
		return value
	}
	return os.Getenv(env)
}
