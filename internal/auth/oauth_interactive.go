package auth

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
)

const (
	// EnvAuthIssuer overrides the OAuth 2.1 authorization server origin.
	EnvAuthIssuer = "CHEF_AUTH_ISSUER"

	// DefaultAuthIssuer is the default chefgroep-auth OAuth 2.1 issuer.
	DefaultAuthIssuer = "https://auth.chefgroep.online"
	// DefaultAuthResource is the default Orchestra resource audience.
	DefaultAuthResource = "https://orchestra.chefgroep.online"
	// DefaultAuthClientID is the default public interactive OAuth client ID.
	DefaultAuthClientID = "chef-cli"

	deviceGrantType           = "urn:ietf:params:oauth:grant-type:device_code"
	defaultDevicePollInterval = 5 * time.Second
	defaultCallbackPath       = "/callback"
)

// DevicePrompt contains the user-facing verification details returned by
// POST /oauth/device_authorization (RFC 8628).
type DevicePrompt struct {
	UserCode                string
	VerificationURI         string
	VerificationURIComplete string
	ExpiresIn               time.Duration
}

// InteractiveOAuthConfig configures LoginPKCE, LoginDevice, and RevokeSession.
type InteractiveOAuthConfig struct {
	Issuer         string
	ClientID       string
	Resource       string
	Scope          string
	Component      string
	Version        string
	Timeout        time.Duration
	Client         Doer
	Clock          func() time.Time
	Rand           io.Reader
	Sleep          func(ctx context.Context, d time.Duration) error
	OnAuthURL      func(authURL string) error
	OnDevicePrompt func(prompt DevicePrompt) error
}

func (c InteractiveOAuthConfig) normalized() (InteractiveOAuthConfig, error) {
	out := c
	out.Issuer = strings.TrimRight(strings.TrimSpace(out.Issuer), "/")
	if out.Issuer == "" {
		out.Issuer = DefaultAuthIssuer
	}
	if err := validateTokenEndpointURL(out.Issuer); err != nil {
		return InteractiveOAuthConfig{}, fmt.Errorf("auth: invalid issuer URL: %w", err)
	}
	out.ClientID = strings.TrimSpace(out.ClientID)
	if out.ClientID == "" {
		out.ClientID = DefaultAuthClientID
	}
	out.Resource = strings.TrimSpace(out.Resource)
	out.Scope = strings.TrimSpace(out.Scope)
	if out.Timeout <= 0 {
		out.Timeout = defaultTokenRequestTimeout
	}
	if out.Clock == nil {
		out.Clock = time.Now
	}
	if out.Rand == nil {
		out.Rand = rand.Reader
	}
	if out.Sleep == nil {
		out.Sleep = sleepWithContext
	}
	if out.Client == nil {
		client, err := resolveTokenHTTPClient(OAuthTokenSourceConfig{
			Component: out.Component,
			Version:   out.Version,
		})
		if err != nil {
			return InteractiveOAuthConfig{}, err
		}
		out.Client = client
	}
	return out, nil
}

// LoginPKCE executes an OAuth 2.1 Authorization Code + S256 PKCE login using a
// loopback callback listener on 127.0.0.1.
func LoginPKCE(ctx context.Context, rawCfg InteractiveOAuthConfig) (*SessionCredentials, error) {
	cfg, err := rawCfg.normalized()
	if err != nil {
		return nil, err
	}
	verifier, challenge, err := generatePKCEPair(cfg.Rand)
	if err != nil {
		return nil, err
	}
	state, err := randomBase64URL(cfg.Rand, 16)
	if err != nil {
		return nil, err
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, fmt.Errorf("auth: start loopback callback listener: %w", err)
	}
	defer func() { _ = ln.Close() }()

	redirectURI := fmt.Sprintf("http://%s%s", ln.Addr().String(), defaultCallbackPath)
	authURL := buildAuthorizeURL(cfg, redirectURI, challenge, state)

	codeCh := make(chan callbackResult, 1)
	srv := &http.Server{
		Handler:           newCallbackHandler(state, codeCh),
		ReadHeaderTimeout: 5 * time.Second,
	}
	go func() { _ = srv.Serve(ln) }()
	defer func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdownCtx)
	}()

	if cfg.OnAuthURL != nil {
		if err := cfg.OnAuthURL(authURL); err != nil {
			return nil, err
		}
	}

	var result callbackResult
	select {
	case result = <-codeCh:
	case <-ctx.Done():
		return nil, fmt.Errorf("auth: login cancelled while waiting for browser callback: %w", ctx.Err())
	}
	if result.err != nil {
		return nil, result.err
	}

	form := url.Values{
		"grant_type":    {"authorization_code"},
		"code":          {result.code},
		"redirect_uri":  {redirectURI},
		"client_id":     {cfg.ClientID},
		"code_verifier": {verifier},
	}
	if cfg.Resource != "" {
		form.Set("resource", cfg.Resource)
	}
	return exchangeInteractiveForm(ctx, cfg, form, verifier, result.code)
}

type callbackResult struct {
	code string
	err  error
}

func newCallbackHandler(expectedState string, out chan<- callbackResult) http.Handler {
	var once sync.Once
	send := func(res callbackResult) {
		once.Do(func() { out <- res })
	}
	mux := http.NewServeMux()
	mux.HandleFunc(defaultCallbackPath, func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		if errCode := strings.TrimSpace(q.Get("error")); errCode != "" {
			desc := strings.TrimSpace(q.Get("error_description"))
			w.Header().Set("Content-Type", "text/plain; charset=utf-8")
			w.WriteHeader(http.StatusBadRequest)
			_, _ = fmt.Fprintln(w, "Authentication failed. You may close this window.")
			if desc != "" {
				send(callbackResult{err: fmt.Errorf("auth: authorization server returned %s: %s", errCode, desc)})
			} else {
				send(callbackResult{err: fmt.Errorf("auth: authorization server returned %s", errCode)})
			}
			return
		}
		if q.Get("state") != expectedState {
			w.Header().Set("Content-Type", "text/plain; charset=utf-8")
			w.WriteHeader(http.StatusBadRequest)
			_, _ = fmt.Fprintln(w, "Invalid OAuth state parameter. You may close this window.")
			send(callbackResult{err: errors.New("auth: OAuth callback state mismatch")})
			return
		}
		code := strings.TrimSpace(q.Get("code"))
		if code == "" {
			w.Header().Set("Content-Type", "text/plain; charset=utf-8")
			w.WriteHeader(http.StatusBadRequest)
			_, _ = fmt.Fprintln(w, "Missing authorization code. You may close this window.")
			send(callbackResult{err: errors.New("auth: OAuth callback missing code")})
			return
		}
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		_, _ = fmt.Fprintln(w, "Authentication complete. You may close this window and return to chef-cli.")
		send(callbackResult{code: code})
	})
	return mux
}

func buildAuthorizeURL(cfg InteractiveOAuthConfig, redirectURI, challenge, state string) string {
	q := url.Values{
		"response_type":         {"code"},
		"client_id":             {cfg.ClientID},
		"redirect_uri":          {redirectURI},
		"code_challenge":        {challenge},
		"code_challenge_method": {"S256"},
		"state":                 {state},
	}
	if cfg.Resource != "" {
		q.Set("resource", cfg.Resource)
	}
	if cfg.Scope != "" {
		q.Set("scope", cfg.Scope)
	}
	return cfg.Issuer + "/authorize?" + q.Encode()
}

type deviceAuthorizationResponse struct {
	DeviceCode              string `json:"device_code"`
	UserCode                string `json:"user_code"`
	VerificationURI         string `json:"verification_uri"`
	VerificationURIComplete string `json:"verification_uri_complete"`
	ExpiresIn               int64  `json:"expires_in"`
	Interval                int64  `json:"interval"`
	Error                   string `json:"error"`
}

// LoginDevice executes an RFC 8628 Device Authorization Grant against the
// authorization server.
func LoginDevice(ctx context.Context, rawCfg InteractiveOAuthConfig) (*SessionCredentials, error) {
	cfg, err := rawCfg.normalized()
	if err != nil {
		return nil, err
	}
	deviceResp, err := requestDeviceAuthorization(ctx, cfg)
	if err != nil {
		return nil, err
	}
	if cfg.OnDevicePrompt != nil {
		prompt := DevicePrompt{
			UserCode:                deviceResp.UserCode,
			VerificationURI:         deviceResp.VerificationURI,
			VerificationURIComplete: deviceResp.VerificationURIComplete,
			ExpiresIn:               clampExpiresIn(deviceResp.ExpiresIn),
		}
		if err := cfg.OnDevicePrompt(prompt); err != nil {
			return nil, err
		}
	}
	interval := defaultDevicePollInterval
	if deviceResp.Interval > 0 {
		interval = time.Duration(deviceResp.Interval) * time.Second
	}
	deadline := cfg.Clock().Add(clampExpiresIn(deviceResp.ExpiresIn))
	return pollDeviceToken(ctx, cfg, deviceResp.DeviceCode, interval, deadline)
}

func requestDeviceAuthorization(ctx context.Context, cfg InteractiveOAuthConfig) (*deviceAuthorizationResponse, error) {
	form := url.Values{"client_id": {cfg.ClientID}}
	if cfg.Resource != "" {
		form.Set("resource", cfg.Resource)
	}
	if cfg.Scope != "" {
		form.Set("scope", cfg.Scope)
	}
	reqCtx, cancel := context.WithTimeout(ctx, cfg.Timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, cfg.Issuer+"/oauth/device_authorization", strings.NewReader(form.Encode()))
	if err != nil {
		return nil, fmt.Errorf("auth: build device authorization request: %w", err)
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Accept", "application/json")
	res, err := cfg.Client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("auth: device authorization request failed: %w", err)
	}
	defer func() { _ = res.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(res.Body, defaultTokenMaxBodyBytes+1))
	if err != nil {
		return nil, fmt.Errorf("auth: read device authorization response: %w", err)
	}
	if int64(len(raw)) > defaultTokenMaxBodyBytes {
		return nil, errors.New("auth: device authorization response exceeds byte limit")
	}
	return parseDeviceAuthorizationResponse(res.StatusCode, raw)
}

func parseDeviceAuthorizationResponse(statusCode int, raw []byte) (*deviceAuthorizationResponse, error) {
	var parsed deviceAuthorizationResponse
	decodeErr := json.Unmarshal(raw, &parsed)
	if statusCode < 200 || statusCode >= 300 {
		if decodeErr == nil && parsed.Error != "" {
			return nil, fmt.Errorf("auth: device authorization failed with HTTP %d (%s)", statusCode, parsed.Error)
		}
		return nil, fmt.Errorf("auth: device authorization failed with HTTP %d", statusCode)
	}
	if decodeErr != nil || strings.TrimSpace(parsed.DeviceCode) == "" || strings.TrimSpace(parsed.UserCode) == "" || strings.TrimSpace(parsed.VerificationURI) == "" {
		return nil, errors.New("auth: malformed device authorization response")
	}
	if parsed.ExpiresIn <= 0 {
		return nil, errors.New("auth: device authorization response missing positive expires_in")
	}
	return &parsed, nil
}

func pollDeviceToken(ctx context.Context, cfg InteractiveOAuthConfig, deviceCode string, interval time.Duration, deadline time.Time) (*SessionCredentials, error) {
	for {
		if !cfg.Clock().Before(deadline) {
			return nil, errors.New("auth: device authorization code expired")
		}
		if err := cfg.Sleep(ctx, interval); err != nil {
			return nil, err
		}
		form := url.Values{
			"grant_type":  {deviceGrantType},
			"device_code": {deviceCode},
			"client_id":   {cfg.ClientID},
		}
		creds, retryErr, nextInterval, err := tryDeviceTokenExchange(ctx, cfg, form, deviceCode)
		if err != nil {
			return nil, err
		}
		if creds != nil {
			return creds, nil
		}
		switch retryErr {
		case "authorization_pending":
		case "slow_down":
			if nextInterval > 0 {
				interval = nextInterval
			} else {
				interval += 5 * time.Second
			}
		default:
			return nil, fmt.Errorf("auth: device authorization failed (%s)", retryErr)
		}
	}
}

func tryDeviceTokenExchange(ctx context.Context, cfg InteractiveOAuthConfig, form url.Values, deviceCode string) (*SessionCredentials, string, time.Duration, error) {
	reqCtx, cancel := context.WithTimeout(ctx, cfg.Timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, cfg.Issuer+"/oauth/token", strings.NewReader(form.Encode()))
	if err != nil {
		return nil, "", 0, fmt.Errorf("auth: build device token request: %s", redactValues(err.Error(), deviceCode))
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Accept", "application/json")
	res, err := cfg.Client.Do(req)
	if err != nil {
		return nil, "", 0, fmt.Errorf("auth: device token request failed: %s", redactValues(err.Error(), deviceCode))
	}
	defer func() { _ = res.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(res.Body, defaultTokenMaxBodyBytes+1))
	if err != nil {
		return nil, "", 0, fmt.Errorf("auth: read device token response: %s", redactValues(err.Error(), deviceCode))
	}
	if int64(len(raw)) > defaultTokenMaxBodyBytes {
		return nil, "", 0, errors.New("auth: device token response exceeds byte limit")
	}
	if res.StatusCode == http.StatusBadRequest {
		var errBody struct {
			Error    string `json:"error"`
			Interval int64  `json:"interval"`
		}
		if json.Unmarshal(raw, &errBody) == nil && errBody.Error != "" {
			switch errBody.Error {
			case "authorization_pending", "slow_down":
				return nil, errBody.Error, time.Duration(errBody.Interval) * time.Second, nil
			default:
				return nil, "", 0, fmt.Errorf("auth: device token exchange failed (%s)", errBody.Error)
			}
		}
	}
	parsed, err := parseInteractiveTokenResponse(res.StatusCode, raw, func(text string, extra ...string) string {
		all := append([]string{deviceCode}, extra...)
		return redactValues(text, all...)
	})
	if err != nil {
		return nil, "", 0, err
	}
	return buildSessionCredentials(cfg, parsed), "", 0, nil
}

func exchangeInteractiveForm(ctx context.Context, cfg InteractiveOAuthConfig, form url.Values, secrets ...string) (*SessionCredentials, error) {
	reqCtx, cancel := context.WithTimeout(ctx, cfg.Timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, cfg.Issuer+"/oauth/token", strings.NewReader(form.Encode()))
	if err != nil {
		return nil, fmt.Errorf("auth: build oauth token request: %s", redactValues(err.Error(), secrets...))
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Accept", "application/json")
	res, err := cfg.Client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("auth: oauth token request failed: %s", redactValues(err.Error(), secrets...))
	}
	defer func() { _ = res.Body.Close() }()
	if res.StatusCode >= 300 && res.StatusCode < 400 {
		return nil, fmt.Errorf("auth: oauth token endpoint attempted redirect (HTTP %d)", res.StatusCode)
	}
	raw, err := io.ReadAll(io.LimitReader(res.Body, defaultTokenMaxBodyBytes+1))
	if err != nil {
		return nil, fmt.Errorf("auth: read oauth token response: %s", redactValues(err.Error(), secrets...))
	}
	if int64(len(raw)) > defaultTokenMaxBodyBytes {
		return nil, errors.New("auth: oauth token response exceeds byte limit")
	}
	parsed, err := parseInteractiveTokenResponse(res.StatusCode, raw, func(text string, extra ...string) string {
		all := append(append([]string(nil), secrets...), extra...)
		return redactValues(text, all...)
	})
	if err != nil {
		return nil, err
	}
	return buildSessionCredentials(cfg, parsed), nil
}

func buildSessionCredentials(cfg InteractiveOAuthConfig, parsed *interactiveTokenResponse) *SessionCredentials {
	tokenType := strings.TrimSpace(parsed.TokenType)
	if tokenType == "" {
		tokenType = "Bearer"
	}
	scope := strings.TrimSpace(parsed.Scope)
	if scope == "" {
		scope = cfg.Scope
	}
	return &SessionCredentials{
		Issuer:       cfg.Issuer,
		ClientID:     cfg.ClientID,
		AccessToken:  strings.TrimSpace(parsed.AccessToken),
		RefreshToken: strings.TrimSpace(parsed.RefreshToken),
		TokenType:    tokenType,
		ExpiresAt:    cfg.Clock().UTC().Add(clampExpiresIn(parsed.ExpiresIn)),
		Scope:        scope,
		Resource:     cfg.Resource,
	}
}

// RevokeSession revokes the stored refresh and access tokens at POST /oauth/revoke.
func RevokeSession(ctx context.Context, rawCfg InteractiveOAuthConfig, creds *SessionCredentials) error {
	if creds == nil {
		return nil
	}
	if rawCfg.Issuer == "" {
		rawCfg.Issuer = creds.Issuer
	}
	if rawCfg.ClientID == "" {
		rawCfg.ClientID = creds.ClientID
	}
	cfg, err := rawCfg.normalized()
	if err != nil {
		return err
	}
	var errs []error
	if strings.TrimSpace(creds.RefreshToken) != "" {
		if err := revokeSingleToken(ctx, cfg, creds.RefreshToken, "refresh_token"); err != nil {
			errs = append(errs, err)
		}
	}
	if strings.TrimSpace(creds.AccessToken) != "" {
		if err := revokeSingleToken(ctx, cfg, creds.AccessToken, "access_token"); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func revokeSingleToken(ctx context.Context, cfg InteractiveOAuthConfig, token, hint string) error {
	form := url.Values{
		"token":           {token},
		"token_type_hint": {hint},
		"client_id":       {cfg.ClientID},
	}
	reqCtx, cancel := context.WithTimeout(ctx, cfg.Timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, cfg.Issuer+"/oauth/revoke", strings.NewReader(form.Encode()))
	if err != nil {
		return fmt.Errorf("auth: build revoke request: %s", redactValues(err.Error(), token))
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	res, err := cfg.Client.Do(req)
	if err != nil {
		return fmt.Errorf("auth: revoke %s failed: %s", hint, redactValues(err.Error(), token))
	}
	defer func() { _ = res.Body.Close() }()
	_, _ = io.Copy(io.Discard, io.LimitReader(res.Body, 4096))
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		return fmt.Errorf("auth: revoke %s returned HTTP %d", hint, res.StatusCode)
	}
	return nil
}

func generatePKCEPair(rng io.Reader) (verifier, challenge string, err error) {
	verifier, err = randomBase64URL(rng, 32)
	if err != nil {
		return "", "", err
	}
	sum := sha256.Sum256([]byte(verifier))
	challenge = base64.RawURLEncoding.EncodeToString(sum[:])
	return verifier, challenge, nil
}

func randomBase64URL(rng io.Reader, n int) (string, error) {
	buf := make([]byte, n)
	if _, err := io.ReadFull(rng, buf); err != nil {
		return "", fmt.Errorf("auth: read random bytes: %w", err)
	}
	return base64.RawURLEncoding.EncodeToString(buf), nil
}

func sleepWithContext(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
