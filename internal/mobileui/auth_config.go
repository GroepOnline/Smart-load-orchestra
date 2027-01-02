package mobileui

import (
	"encoding/json"
	"net/netip"
	"net/url"
	"os"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/authz"
)

const (
	// EnvClientID is the environment variable configuring the public OAuth 2.1 client_id for the mobile PWA.
	EnvClientID = "CHEF_MOBILE_UI_CLIENT_ID"

	// CallbackPath is the OAuth 2.1 redirect callback path served by the mobile PWA.
	CallbackPath = "/app/auth/callback"

	authConfigFile = "auth-config.json"
)

// AuthConfig configures runtime OAuth 2.1 PKCE + DPoP discovery and dynamic CSP for the mobile PWA.
type AuthConfig struct {
	Issuer   string
	ClientID string
	Resource string
	Scopes   []string
}

type authConfigDocument struct {
	OAuthEnabled bool     `json:"oauth_enabled"`
	Issuer       string   `json:"issuer,omitempty"`
	ClientID     string   `json:"client_id,omitempty"`
	Resource     string   `json:"resource,omitempty"`
	Scopes       []string `json:"scopes"`
	RedirectPath string   `json:"redirect_path"`
}

// ResolveClientID returns the mobile PWA OAuth client_id from the CLI flag or CHEF_MOBILE_UI_CLIENT_ID.
func ResolveClientID(flagValue string) string {
	if trimmed := strings.TrimSpace(flagValue); trimmed != "" {
		return trimmed
	}
	return strings.TrimSpace(os.Getenv(EnvClientID))
}

// ScopesFromPolicy extracts a deduplicated ordered list of supported scopes from the Control Plane policy.
func ScopesFromPolicy(policy authz.ScopePolicy) []string {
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

// BuildContentSecurityPolicy returns the strict Content-Security-Policy header for /app/* responses.
// When issuer is a valid HTTPS (or loopback HTTP) origin, only that origin is appended to
// connect-src and form-action. Invalid or non-HTTPS remote issuers are ignored.
func BuildContentSecurityPolicy(issuer string) string {
	connectSrc := "'self' ws: wss:"
	formAction := "'self'"
	if origin, ok := validateIssuerOrigin(issuer); ok {
		connectSrc += " " + origin
		formAction += " " + origin
	}
	return "default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; " +
		"connect-src " + connectSrc + "; manifest-src 'self'; worker-src 'self'; base-uri 'self'; " +
		"form-action " + formAction + "; frame-ancestors 'none'"
}

func validateIssuerOrigin(raw string) (string, bool) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || strings.ContainsAny(trimmed, " \t\r\n;,*") {
		return "", false
	}
	parsed, err := url.Parse(trimmed)
	if err != nil || parsed.User != nil || parsed.Host == "" {
		return "", false
	}
	host := parsed.Hostname()
	if host == "" {
		return "", false
	}
	scheme := strings.ToLower(parsed.Scheme)
	switch scheme {
	case "https":
		return scheme + "://" + parsed.Host, true
	case "http":
		if !isLoopbackHost(host) {
			return "", false
		}
		return scheme + "://" + parsed.Host, true
	default:
		return "", false
	}
}

func isLoopbackHost(host string) bool {
	if strings.EqualFold(host, "localhost") {
		return true
	}
	addr, err := netip.ParseAddr(host)
	return err == nil && addr.IsLoopback()
}

func buildAuthConfigPayload(cfg AuthConfig) ([]byte, string) {
	csp := BuildContentSecurityPolicy(cfg.Issuer)
	normalizedIssuer := ""
	if _, ok := validateIssuerOrigin(cfg.Issuer); ok {
		normalizedIssuer = strings.TrimRight(strings.TrimSpace(cfg.Issuer), "/")
	}
	clientID := strings.TrimSpace(cfg.ClientID)
	resource := strings.TrimSpace(cfg.Resource)
	scopes := make([]string, 0, len(cfg.Scopes))
	for _, s := range cfg.Scopes {
		if trimmed := strings.TrimSpace(s); trimmed != "" {
			scopes = append(scopes, trimmed)
		}
	}
	doc := authConfigDocument{
		OAuthEnabled: normalizedIssuer != "" && clientID != "",
		Issuer:       normalizedIssuer,
		ClientID:     clientID,
		Resource:     resource,
		Scopes:       scopes,
		RedirectPath: CallbackPath,
	}
	payload, err := json.Marshal(doc)
	if err != nil {
		payload = []byte(`{"oauth_enabled":false,"scopes":[],"redirect_path":"/app/auth/callback"}`)
	}
	return payload, csp
}
