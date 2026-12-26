package auth

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/netip"
	"net/url"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/httpclient"
)

const (
	// EnvAuthIssuer configures the OAuth authorization server issuer URL.
	EnvAuthIssuer = "CHEF_AUTH_ISSUER"
	// DefaultAuthIssuer is the default ChefGroep OAuth issuer.
	DefaultAuthIssuer = "https://auth.chefgroep.online"
	// DefaultAuthResource is the default Orchestra control-plane RFC 8707 resource.
	DefaultAuthResource = "https://orchestra.chefgroep.online"
	// DefaultAuthClientID is the default public native client ID for chef-cli.
	DefaultAuthClientID = "chef-cli"
	// DeviceGrantType is the RFC 8628 device code grant type URI.
	DeviceGrantType = "urn:ietf:params:oauth:grant-type:device_code"

	oauthDiscoveryWellKnownPath = "/.well-known/oauth-authorization-server"
	defaultOAuthMaxBodyBytes    = 1 << 20
	defaultOAuthHTTPTimeout     = 15 * time.Second
)

var oauthRequestTimeout = defaultOAuthHTTPTimeout

// DiscoveryConfig configures an RFC 8414 authorization server metadata request.
type DiscoveryConfig struct {
	Issuer    string
	Component string
	Version   string
	Client    Doer
}

// RevokeConfig configures an RFC 7009 public-client token revocation request.
type RevokeConfig struct {
	Endpoint      string
	ClientID      string
	Token         string
	TokenTypeHint string
	Component     string
	Version       string
	Client        Doer
}

// AuthorizationServerMetadata holds the RFC 8414 discovery metadata needed for
// interactive OAuth 2.1 PKCE, RFC 8628 device flow, and RFC 7009 revocation.
type AuthorizationServerMetadata struct {
	Issuer                        string   `json:"issuer"`
	AuthorizationEndpoint         string   `json:"authorization_endpoint"`
	TokenEndpoint                 string   `json:"token_endpoint"`
	RevocationEndpoint            string   `json:"revocation_endpoint,omitempty"`
	DeviceAuthorizationEndpoint   string   `json:"device_authorization_endpoint,omitempty"`
	CodeChallengeMethodsSupported []string `json:"code_challenge_methods_supported,omitempty"`
}

// DiscoverAuthorizationServer fetches RFC 8414 metadata using §3.1 well-known
// path insertion without following redirects.
func DiscoverAuthorizationServer(ctx context.Context, cfg DiscoveryConfig) (AuthorizationServerMetadata, error) {
	issuerURL, normalizedIssuer, err := parseOAuthURL(cfg.Issuer, "issuer")
	if err != nil {
		return AuthorizationServerMetadata{}, err
	}
	doer, err := resolveNoRedirectClient(cfg.Client, cfg.Component, cfg.Version)
	if err != nil {
		return AuthorizationServerMetadata{}, err
	}
	reqCtx, cancel := context.WithTimeout(ctx, oauthHTTPTimeout())
	defer cancel()

	discoveryURL := buildDiscoveryURL(issuerURL)
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, discoveryURL, nil)
	if err != nil {
		return AuthorizationServerMetadata{}, fmt.Errorf("auth: build discovery request: %w", err)
	}
	req.Header.Set("Accept", "application/json")

	res, err := doer.Do(req)
	if err != nil {
		return AuthorizationServerMetadata{}, fmt.Errorf("auth: discovery request failed: %w", err)
	}
	defer func() { _ = res.Body.Close() }()

	if res.StatusCode >= 300 && res.StatusCode < 400 {
		return AuthorizationServerMetadata{}, fmt.Errorf("auth: discovery endpoint attempted redirect (HTTP %d)", res.StatusCode)
	}
	raw, err := readBoundedBody(res.Body, defaultOAuthMaxBodyBytes)
	if err != nil {
		return AuthorizationServerMetadata{}, fmt.Errorf("auth: read discovery response: %w", err)
	}
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		return AuthorizationServerMetadata{}, fmt.Errorf("auth: discovery endpoint returned HTTP %d", res.StatusCode)
	}
	return parseDiscoveryMetadata(issuerURL, normalizedIssuer, raw)
}

func buildDiscoveryURL(issuerURL *url.URL) string {
	u := *issuerURL
	issuerPath := strings.TrimRight(u.Path, "/")
	if issuerPath == "" {
		u.Path = oauthDiscoveryWellKnownPath
		u.RawPath = ""
	} else {
		if !strings.HasPrefix(issuerPath, "/") {
			issuerPath = "/" + issuerPath
		}
		u.Path = oauthDiscoveryWellKnownPath + issuerPath
		if rawPath := strings.TrimRight(u.RawPath, "/"); rawPath != "" {
			if !strings.HasPrefix(rawPath, "/") {
				rawPath = "/" + rawPath
			}
			u.RawPath = oauthDiscoveryWellKnownPath + rawPath
		} else {
			u.RawPath = ""
		}
	}
	u.RawQuery = ""
	u.Fragment = ""
	return u.String()
}

func parseDiscoveryMetadata(expectedIssuerURL *url.URL, expectedIssuer string, raw []byte) (AuthorizationServerMetadata, error) {
	var meta AuthorizationServerMetadata
	if err := json.Unmarshal(raw, &meta); err != nil {
		return AuthorizationServerMetadata{}, errors.New("auth: malformed oauth discovery metadata")
	}
	if strings.TrimSpace(meta.Issuer) == "" {
		return AuthorizationServerMetadata{}, errors.New("auth: oauth discovery metadata missing required issuer")
	}
	gotIssuer, err := normalizeOAuthURL(meta.Issuer, "discovered issuer")
	if err != nil {
		return AuthorizationServerMetadata{}, err
	}
	if gotIssuer != expectedIssuer {
		return AuthorizationServerMetadata{}, fmt.Errorf("auth: discovered issuer %q does not match %q", gotIssuer, expectedIssuer)
	}
	meta.Issuer = gotIssuer
	if err := validateDiscoveredEndpointURL(meta.TokenEndpoint, "token_endpoint", true, expectedIssuerURL); err != nil {
		return AuthorizationServerMetadata{}, err
	}
	if err := validateDiscoveredEndpointURL(meta.AuthorizationEndpoint, "authorization_endpoint", false, expectedIssuerURL); err != nil {
		return AuthorizationServerMetadata{}, err
	}
	if err := validateDiscoveredEndpointURL(meta.DeviceAuthorizationEndpoint, "device_authorization_endpoint", false, expectedIssuerURL); err != nil {
		return AuthorizationServerMetadata{}, err
	}
	if err := validateDiscoveredEndpointURL(meta.RevocationEndpoint, "revocation_endpoint", false, expectedIssuerURL); err != nil {
		return AuthorizationServerMetadata{}, err
	}
	return meta, nil
}

// RevokeToken sends a best-effort RFC 7009 token revocation request for a
// public native client without following redirects or leaking the token.
func RevokeToken(ctx context.Context, cfg RevokeConfig) error {
	if strings.TrimSpace(cfg.Token) == "" {
		return nil
	}
	if err := validateOptionalOAuthURL(cfg.Endpoint, "revocation_endpoint", true); err != nil {
		return err
	}
	doer, err := resolveNoRedirectClient(cfg.Client, cfg.Component, cfg.Version)
	if err != nil {
		return err
	}
	form := url.Values{"token": {cfg.Token}}
	if cid := strings.TrimSpace(cfg.ClientID); cid != "" {
		form.Set("client_id", cid)
	}
	if hint := strings.TrimSpace(cfg.TokenTypeHint); hint != "" {
		form.Set("token_type_hint", hint)
	}
	statusCode, _, err := postOAuthForm(ctx, doer, cfg.Endpoint, form, defaultOAuthMaxBodyBytes, cfg.Token)
	if err != nil {
		return err
	}
	if statusCode < 200 || statusCode >= 300 {
		return fmt.Errorf("auth: revocation endpoint returned HTTP %d", statusCode)
	}
	return nil
}

func oauthHTTPTimeout() time.Duration {
	if oauthRequestTimeout > 0 {
		return oauthRequestTimeout
	}
	return defaultOAuthHTTPTimeout
}

func resolveNoRedirectClient(client Doer, component, version string) (Doer, error) {
	if client != nil {
		return client, nil
	}
	comp := strings.TrimSpace(component)
	if comp == "" {
		comp = "auth"
	}
	ver := strings.TrimSpace(version)
	if ver == "" {
		ver = "dev"
	}
	hc, err := httpclient.New(comp, ver)
	if err != nil {
		return nil, err
	}
	hc.Timeout = oauthHTTPTimeout()
	hc.CheckRedirect = func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}
	return hc, nil
}

func parseOAuthURL(raw, field string) (*url.URL, string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil, "", fmt.Errorf("auth: %s is required", field)
	}
	parsed, err := url.Parse(trimmed)
	if err != nil || parsed.Host == "" || parsed.User != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") {
		return nil, "", fmt.Errorf("auth: %s must be a valid http(s) URL without userinfo", field)
	}
	if parsed.RawQuery != "" || parsed.ForceQuery || parsed.Fragment != "" || strings.ContainsAny(trimmed, "?#") {
		return nil, "", fmt.Errorf("auth: %s must not contain query or fragment", field)
	}
	host := strings.ToLower(parsed.Hostname())
	if host == "" {
		return nil, "", fmt.Errorf("auth: %s must include a valid host", field)
	}
	loopback, err := validateOAuthHost(host, field)
	if err != nil {
		return nil, "", err
	}
	if parsed.Scheme == "http" && !loopback {
		return nil, "", fmt.Errorf("auth: %s must use https for non-loopback hosts", field)
	}
	return parsed, strings.TrimRight(trimmed, "/"), nil
}

func validateOAuthHost(host, field string) (bool, error) {
	if host == "localhost" || strings.HasSuffix(host, ".localhost") {
		return true, nil
	}
	addr, err := netip.ParseAddr(host)
	if err != nil {
		return false, nil
	}
	addr = addr.Unmap()
	if addr.IsLoopback() {
		return true, nil
	}
	if addr.IsPrivate() || addr.IsLinkLocalUnicast() || addr.IsLinkLocalMulticast() || addr.IsUnspecified() || addr.IsMulticast() {
		return false, fmt.Errorf("auth: %s must not target private or link-local IP addresses", field)
	}
	return false, nil
}

func normalizeOAuthURL(raw, field string) (string, error) {
	_, normalized, err := parseOAuthURL(raw, field)
	return normalized, err
}

func oauthOrigin(u *url.URL) string {
	scheme := strings.ToLower(u.Scheme)
	host := strings.ToLower(u.Hostname())
	port := u.Port()
	if port == "" {
		if scheme == "https" {
			port = "443"
		} else {
			port = "80"
		}
	}
	return scheme + "://" + host + ":" + port
}

func validateDiscoveredEndpointURL(raw, field string, required bool, issuerURL *url.URL) error {
	if strings.TrimSpace(raw) == "" {
		if required {
			return fmt.Errorf("auth: %s is required", field)
		}
		return nil
	}
	u, _, err := parseOAuthURL(raw, field)
	if err != nil {
		return err
	}
	if oauthOrigin(u) != oauthOrigin(issuerURL) {
		return fmt.Errorf("auth: %s origin %q does not match issuer origin %q", field, oauthOrigin(u), oauthOrigin(issuerURL))
	}
	return nil
}

func validateOptionalOAuthURL(raw, field string, required bool) error {
	if strings.TrimSpace(raw) == "" {
		if required {
			return fmt.Errorf("auth: %s is required", field)
		}
		return nil
	}
	_, err := normalizeOAuthURL(raw, field)
	return err
}

func readBoundedBody(r io.Reader, maxBytes int64) ([]byte, error) {
	if maxBytes <= 0 {
		maxBytes = defaultOAuthMaxBodyBytes
	}
	raw, err := io.ReadAll(io.LimitReader(r, maxBytes+1))
	if err != nil {
		return nil, err
	}
	if int64(len(raw)) > maxBytes {
		return nil, errors.New("response exceeds configured byte limit")
	}
	return raw, nil
}

var errOAuthTransport = errors.New("auth: oauth request failed")

func postOAuthForm(ctx context.Context, doer Doer, endpoint string, form url.Values, maxBody int64, secrets ...string) (int, []byte, error) {
	reqCtx, cancel := context.WithTimeout(ctx, oauthHTTPTimeout())
	defer cancel()

	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, endpoint, strings.NewReader(form.Encode()))
	if err != nil {
		return 0, nil, fmt.Errorf("auth: build oauth request: %s", redactValues(err.Error(), secrets...))
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Accept", "application/json")

	res, err := doer.Do(req)
	if err != nil {
		return 0, nil, fmt.Errorf("%w: %s", errOAuthTransport, redactValues(err.Error(), secrets...))
	}
	defer func() { _ = res.Body.Close() }()

	if res.StatusCode >= 300 && res.StatusCode < 400 {
		return res.StatusCode, nil, fmt.Errorf("auth: oauth endpoint attempted redirect (HTTP %d)", res.StatusCode)
	}
	raw, err := readBoundedBody(res.Body, maxBody)
	if err != nil {
		return res.StatusCode, nil, fmt.Errorf("auth: read oauth response: %s", redactValues(err.Error(), secrets...))
	}
	return res.StatusCode, raw, nil
}

type interactiveTokenResponse struct {
	AccessToken      string `json:"access_token"`
	RefreshToken     string `json:"refresh_token"`
	TokenType        string `json:"token_type"`
	ExpiresIn        int64  `json:"expires_in"`
	Scope            string `json:"scope"`
	Error            string `json:"error"`
	ErrorDescription string `json:"error_description"`
	Interval         int64  `json:"interval"`
}

func parseInteractiveTokenResponse(statusCode int, raw []byte, secrets ...string) (interactiveTokenResponse, time.Duration, error) {
	var parsed interactiveTokenResponse
	decodeErr := json.Unmarshal(raw, &parsed)
	allSecrets := append([]string(nil), secrets...)
	allSecrets = append(allSecrets, parsed.AccessToken, parsed.RefreshToken)
	if statusCode < 200 || statusCode >= 300 {
		if decodeErr == nil && parsed.Error != "" {
			return parsed, 0, fmt.Errorf("auth: oauth token endpoint returned HTTP %d (%s)", statusCode, redactValues(parsed.Error, allSecrets...))
		}
		return parsed, 0, fmt.Errorf("auth: oauth token endpoint returned HTTP %d", statusCode)
	}
	if decodeErr != nil {
		return parsed, 0, errors.New("auth: malformed oauth token response")
	}
	parsed.AccessToken = strings.TrimSpace(parsed.AccessToken)
	parsed.RefreshToken = strings.TrimSpace(parsed.RefreshToken)
	if parsed.AccessToken == "" {
		return parsed, 0, errors.New("auth: oauth token response missing access_token")
	}
	if strings.ContainsAny(parsed.AccessToken, "\r\n\x00") || strings.ContainsAny(parsed.RefreshToken, "\r\n\x00") {
		return parsed, 0, errors.New("auth: oauth token response contains control character")
	}
	if parsed.ExpiresIn <= 0 {
		return parsed, 0, errors.New("auth: oauth token response missing positive expires_in")
	}
	const maxExpiresInSeconds = math.MaxInt64 / int64(time.Second)
	if parsed.ExpiresIn > maxExpiresInSeconds {
		return parsed, time.Duration(maxExpiresInSeconds) * time.Second, nil
	}
	return parsed, time.Duration(parsed.ExpiresIn) * time.Second, nil
}
