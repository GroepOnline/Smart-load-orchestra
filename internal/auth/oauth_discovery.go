package auth

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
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

// DiscoverAuthorizationServer fetches RFC 8414 metadata from
// <issuer>/.well-known/oauth-authorization-server without following redirects.
func DiscoverAuthorizationServer(ctx context.Context, issuer string, client Doer) (AuthorizationServerMetadata, error) {
	normalizedIssuer, err := normalizeOAuthURL(issuer, "issuer")
	if err != nil {
		return AuthorizationServerMetadata{}, err
	}
	doer, err := resolveNoRedirectClient(client, "cli", "dev")
	if err != nil {
		return AuthorizationServerMetadata{}, err
	}
	discoveryURL, err := buildOAuthDiscoveryURL(normalizedIssuer)
	if err != nil {
		return AuthorizationServerMetadata{}, err
	}
	reqCtx, cancel := context.WithTimeout(ctx, defaultOAuthHTTPTimeout)
	defer cancel()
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
	return parseDiscoveryMetadata(normalizedIssuer, raw)
}

func parseDiscoveryMetadata(expectedIssuer string, raw []byte) (AuthorizationServerMetadata, error) {
	var meta AuthorizationServerMetadata
	if err := json.Unmarshal(raw, &meta); err != nil {
		return AuthorizationServerMetadata{}, errors.New("auth: malformed oauth discovery metadata")
	}
	if strings.TrimSpace(meta.Issuer) == "" {
		return AuthorizationServerMetadata{}, errors.New("auth: oauth discovery metadata missing required issuer claim")
	}
	gotIssuer, err := normalizeOAuthURL(meta.Issuer, "discovered issuer")
	if err != nil {
		return AuthorizationServerMetadata{}, err
	}
	if gotIssuer != expectedIssuer {
		return AuthorizationServerMetadata{}, fmt.Errorf("auth: discovered issuer %q does not match %q", gotIssuer, expectedIssuer)
	}
	meta.Issuer = gotIssuer
	if err := validateOptionalOAuthURL(meta.TokenEndpoint, "token_endpoint", true); err != nil {
		return AuthorizationServerMetadata{}, err
	}
	if err := validateOptionalOAuthURL(meta.AuthorizationEndpoint, "authorization_endpoint", false); err != nil {
		return AuthorizationServerMetadata{}, err
	}
	if err := validateOptionalOAuthURL(meta.DeviceAuthorizationEndpoint, "device_authorization_endpoint", false); err != nil {
		return AuthorizationServerMetadata{}, err
	}
	if err := validateOptionalOAuthURL(meta.RevocationEndpoint, "revocation_endpoint", false); err != nil {
		return AuthorizationServerMetadata{}, err
	}
	return meta, nil
}

// RevokeToken sends a best-effort RFC 7009 token revocation request for a
// public native client without following redirects or leaking the token.
func RevokeToken(ctx context.Context, revocationEndpoint, clientID, token, tokenTypeHint string, client Doer) error {
	if strings.TrimSpace(token) == "" {
		return nil
	}
	if err := validateOptionalOAuthURL(revocationEndpoint, "revocation_endpoint", true); err != nil {
		return err
	}
	doer, err := resolveNoRedirectClient(client, "cli", "dev")
	if err != nil {
		return err
	}
	form := url.Values{"token": {token}}
	if cid := strings.TrimSpace(clientID); cid != "" {
		form.Set("client_id", cid)
	}
	if hint := strings.TrimSpace(tokenTypeHint); hint != "" {
		form.Set("token_type_hint", hint)
	}
	statusCode, _, err := postOAuthForm(ctx, doer, revocationEndpoint, form, defaultOAuthMaxBodyBytes, token)
	if err != nil {
		return err
	}
	if statusCode < 200 || statusCode >= 300 {
		return fmt.Errorf("auth: revocation endpoint returned HTTP %d", statusCode)
	}
	return nil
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
	hc.CheckRedirect = func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}
	return hc, nil
}

func normalizeOAuthURL(raw, field string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", fmt.Errorf("auth: %s is required", field)
	}
	parsed, err := url.Parse(trimmed)
	if err != nil || parsed.Host == "" || parsed.User != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") {
		return "", fmt.Errorf("auth: %s must be a valid http(s) URL without userinfo", field)
	}
	return strings.TrimRight(trimmed, "/"), nil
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

func postOAuthForm(ctx context.Context, doer Doer, endpoint string, form url.Values, maxBody int64, secrets ...string) (int, []byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, strings.NewReader(form.Encode()))
	if err != nil {
		return 0, nil, fmt.Errorf("auth: build oauth request: %s", redactValues(err.Error(), secrets...))
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Accept", "application/json")

	res, err := doer.Do(req)
	if err != nil {
		return 0, nil, fmt.Errorf("auth: oauth request failed: %s", redactValues(err.Error(), secrets...))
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

func buildOAuthDiscoveryURL(normalizedIssuer string) (string, error) {
	u, err := url.Parse(normalizedIssuer)
	if err != nil {
		return "", fmt.Errorf("auth: parse issuer URL: %w", err)
	}
	issuerPath := strings.TrimRight(u.Path, "/")
	if issuerPath == "" {
		u.Path = oauthDiscoveryWellKnownPath
	} else {
		u.Path = oauthDiscoveryWellKnownPath + issuerPath
	}
	return u.String(), nil
}
