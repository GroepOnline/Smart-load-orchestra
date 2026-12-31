package auth

import (
	"context"
	"crypto"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/clock"
	"github.com/GroepOnline/Smart-load-orchestra/internal/tokenlifecycle"
	pkgauth "github.com/GroepOnline/Smart-load-orchestra/pkg/auth"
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

	defaultCallbackPath = "/callback"
)

// InteractiveOAuthConfig configures LoginPKCE, LoginDevice, and RevokeSession.
type InteractiveOAuthConfig struct {
	Issuer         string
	ClientID       string
	Resource       string
	Scope          string
	Component      string
	Version        string
	Timeout        time.Duration
	Client         pkgauth.Doer
	Clock          func() time.Time
	Rand           io.Reader
	Sleep          func(ctx context.Context, d time.Duration) error
	OnAuthURL      func(authURL string) error
	OnDevicePrompt func(prompt DevicePrompt) error
	DPoPSigner     crypto.Signer
	DPoPKeySource  string
}

func (c InteractiveOAuthConfig) normalized() (InteractiveOAuthConfig, error) {
	out := c
	out.Issuer = strings.TrimRight(strings.TrimSpace(out.Issuer), "/")
	if out.Issuer == "" {
		out.Issuer = DefaultAuthIssuer
	}
	if err := tokenlifecycle.ValidateEndpointURL(out.Issuer); err != nil {
		return InteractiveOAuthConfig{}, fmt.Errorf("auth: invalid issuer URL: %w", err)
	}
	out.ClientID = strings.TrimSpace(out.ClientID)
	if out.ClientID == "" {
		out.ClientID = DefaultAuthClientID
	}
	out.Resource = strings.TrimSpace(out.Resource)
	if out.Resource == "" {
		out.Resource = DefaultAuthResource
	}
	out.Scope = strings.TrimSpace(out.Scope)
	if out.Timeout <= 0 {
		out.Timeout = defaultTokenRequestTimeout
	}
	if out.Clock == nil {
		out.Clock = clock.Now
	}
	if out.Rand == nil {
		out.Rand = rand.Reader
	}
	if out.Sleep == nil {
		out.Sleep = sleepWithContext
	}
	out.DPoPKeySource = strings.TrimSpace(out.DPoPKeySource)
	if out.DPoPSigner != nil {
		if _, err := pkgauth.JWKThumbprint(out.DPoPSigner.Public()); err != nil {
			return InteractiveOAuthConfig{}, err
		}
		if out.DPoPKeySource == "" {
			out.DPoPKeySource = DPoPKeySourceSession
		}
	}
	if out.Client == nil {
		client, err := resolveTokenHTTPClient(pkgauth.OAuthTokenSourceConfig{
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

	var lc net.ListenConfig
	ln, err := lc.Listen(ctx, "tcp", "127.0.0.1:0")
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
	if cfg.DPoPSigner != nil {
		if jkt, err := pkgauth.JWKThumbprint(cfg.DPoPSigner.Public()); err == nil && jkt != "" {
			q.Set("dpop_jkt", jkt)
		}
	}
	return cfg.Issuer + "/authorize?" + q.Encode()
}

func exchangeInteractiveForm(ctx context.Context, cfg InteractiveOAuthConfig, form url.Values, secrets ...string) (*SessionCredentials, error) {
	reqCtx, cancel := context.WithTimeout(ctx, cfg.Timeout)
	defer cancel()
	redact := func(text string, extra ...string) string {
		all := append(append([]string(nil), secrets...), extra...)
		return tokenlifecycle.RedactValues(text, all...)
	}
	statusCode, raw, _, err := postOAuthTokenWithDPoP(reqCtx, dpopTokenPostConfig{
		client:   cfg.Client,
		tokenURL: cfg.Issuer + "/oauth/token",
		form:     form,
		signer:   cfg.DPoPSigner,
		now:      cfg.Clock,
		rng:      cfg.Rand,
		opPrefix: "oauth token",
		redact:   redact,
	})
	if err != nil {
		return nil, err
	}
	parsed, err := parseInteractiveTokenResponse(statusCode, raw, redact)
	if err != nil {
		return nil, err
	}
	return buildSessionCredentials(cfg, parsed)
}

func buildSessionCredentials(cfg InteractiveOAuthConfig, parsed *interactiveTokenResponse) (*SessionCredentials, error) {
	tokenType := strings.TrimSpace(parsed.TokenType)
	if tokenType == "" {
		tokenType = "Bearer"
	} else if strings.EqualFold(tokenType, "DPoP") {
		tokenType = "DPoP"
	}
	scope := strings.TrimSpace(parsed.Scope)
	if scope == "" {
		scope = cfg.Scope
	}
	creds := &SessionCredentials{
		Issuer:       cfg.Issuer,
		ClientID:     cfg.ClientID,
		AccessToken:  strings.TrimSpace(parsed.AccessToken),
		RefreshToken: strings.TrimSpace(parsed.RefreshToken),
		TokenType:    tokenType,
		ExpiresAt:    cfg.Clock().UTC().Add(tokenlifecycle.ClampExpiresIn(parsed.ExpiresIn)),
		Scope:        scope,
		Resource:     cfg.Resource,
	}
	if cfg.DPoPSigner != nil && strings.EqualFold(tokenType, "DPoP") {
		jkt, err := pkgauth.JWKThumbprint(cfg.DPoPSigner.Public())
		if err != nil {
			return nil, err
		}
		keySource := cfg.DPoPKeySource
		if keySource == "" {
			keySource = DPoPKeySourceSession
		}
		creds.DPoPThumbprint = jkt
		creds.DPoPKeySource = keySource
		if keySource == DPoPKeySourceSession {
			encodedKey, err := EncodeDPoPPrivateKey(cfg.DPoPSigner)
			if err != nil {
				return nil, err
			}
			creds.DPoPPrivateKey = encodedKey
		}
	}
	return creds, nil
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
		return fmt.Errorf("auth: build revoke request: %s", tokenlifecycle.RedactValues(err.Error(), token))
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	res, err := cfg.Client.Do(req)
	if err != nil {
		return fmt.Errorf("auth: revoke %s failed: %s", hint, tokenlifecycle.RedactValues(err.Error(), token))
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
