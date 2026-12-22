package auth

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"
)

const (
	pkceMethodS256          = "S256"
	pkceCallbackPath        = "/callback"
	pkceCallbackReadTimeout = 10 * time.Second
	pkceShutdownTimeout     = 2 * time.Second
)

// PKCEChallenge holds an RFC 7636 S256 verifier/challenge pair.
type PKCEChallenge struct {
	Verifier  string
	Challenge string
	Method    string
}

// GeneratePKCE creates a 256-bit random code_verifier and its S256
// code_challenge using rng (defaults to crypto/rand.Reader).
func GeneratePKCE(rng io.Reader) (PKCEChallenge, error) {
	verifier, err := randomBase64URL(rng, 32)
	if err != nil {
		return PKCEChallenge{}, fmt.Errorf("auth: generate PKCE verifier: %w", err)
	}
	sum := sha256.Sum256([]byte(verifier))
	return PKCEChallenge{
		Verifier:  verifier,
		Challenge: base64.RawURLEncoding.EncodeToString(sum[:]),
		Method:    pkceMethodS256,
	}, nil
}

// PKCELoginConfig configures an interactive OAuth 2.1 Authorization Code + S256
// PKCE login over an ephemeral RFC 8252 loopback callback listener.
type PKCELoginConfig struct {
	Metadata       AuthorizationServerMetadata
	ClientID       string
	Resource       string
	Scope          string
	Component      string
	Version        string
	Client         Doer
	Clock          func() time.Time
	Rand           io.Reader
	OnAuthorizeURL func(authorizeURL string) error
}

type pkceCallbackResult struct {
	code string
	err  error
}

// LoginPKCE executes the OAuth 2.1 Authorization Code + S256 PKCE flow with an
// ephemeral 127.0.0.1 loopback listener and returns the issued SessionRecord.
func LoginPKCE(ctx context.Context, cfg PKCELoginConfig) (SessionRecord, error) {
	if err := validatePKCEConfig(cfg); err != nil {
		return SessionRecord{}, err
	}
	doer, err := resolveNoRedirectClient(cfg.Client, cfg.Component, cfg.Version)
	if err != nil {
		return SessionRecord{}, err
	}
	pkce, err := GeneratePKCE(cfg.Rand)
	if err != nil {
		return SessionRecord{}, err
	}
	state, err := randomBase64URL(cfg.Rand, 32)
	if err != nil {
		return SessionRecord{}, fmt.Errorf("auth: generate oauth state: %w", err)
	}

	listener, redirectURI, err := listenLoopbackCallback()
	if err != nil {
		return SessionRecord{}, err
	}
	resultCh := make(chan pkceCallbackResult, 1)
	srv := newPKCECallbackServer(state, cfg.Metadata.Issuer, resultCh)
	serveErrCh := make(chan error, 1)
	go func() {
		if serveErr := srv.Serve(listener); serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
			serveErrCh <- serveErr
		}
		close(serveErrCh)
	}()
	defer shutdownCallbackServer(srv)

	authURL, err := buildPKCEAuthorizeURL(cfg, redirectURI, pkce, state)
	if err != nil {
		return SessionRecord{}, err
	}
	if cfg.OnAuthorizeURL != nil {
		if err := cfg.OnAuthorizeURL(authURL); err != nil {
			return SessionRecord{}, err
		}
	}

	code, err := waitForPKCECallback(ctx, resultCh, serveErrCh)
	if err != nil {
		return SessionRecord{}, err
	}
	return exchangePKCECode(ctx, doer, cfg, redirectURI, code, pkce.Verifier)
}

func validatePKCEConfig(cfg PKCELoginConfig) error {
	if strings.TrimSpace(cfg.ClientID) == "" {
		return errors.New("auth: PKCE login requires client_id")
	}
	if err := validateOptionalOAuthURL(cfg.Metadata.AuthorizationEndpoint, "authorization_endpoint", true); err != nil {
		return err
	}
	if err := validateOptionalOAuthURL(cfg.Metadata.TokenEndpoint, "token_endpoint", true); err != nil {
		return err
	}
	if len(cfg.Metadata.CodeChallengeMethodsSupported) > 0 && !slices.Contains(cfg.Metadata.CodeChallengeMethodsSupported, pkceMethodS256) {
		return errors.New("auth: authorization server does not advertise S256 PKCE support")
	}
	return nil
}

func listenLoopbackCallback() (net.Listener, string, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, "", fmt.Errorf("auth: listen loopback callback: %w", err)
	}
	addr, ok := ln.Addr().(*net.TCPAddr)
	if !ok {
		_ = ln.Close()
		return nil, "", errors.New("auth: unexpected loopback listener address type")
	}
	return ln, fmt.Sprintf("http://127.0.0.1:%d%s", addr.Port, pkceCallbackPath), nil
}

func newPKCECallbackServer(expectedState, expectedIssuer string, resultCh chan<- pkceCallbackResult) *http.Server {
	var once sync.Once
	deliver := func(res pkceCallbackResult) {
		once.Do(func() {
			resultCh <- res
		})
	}
	mux := http.NewServeMux()
	mux.HandleFunc(pkceCallbackPath, func(w http.ResponseWriter, r *http.Request) {
		handlePKCECallback(w, r, expectedState, expectedIssuer, deliver)
	})
	return &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: pkceCallbackReadTimeout,
	}
}

func handlePKCECallback(
	w http.ResponseWriter,
	r *http.Request,
	expectedState, expectedIssuer string,
	deliver func(pkceCallbackResult),
) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	q := r.URL.Query()
	if oauthErr := strings.TrimSpace(q.Get("error")); oauthErr != "" {
		http.Error(w, "Authentication failed. You may close this window.", http.StatusBadRequest)
		deliver(pkceCallbackResult{err: fmt.Errorf("auth: authorization server returned error %q", oauthErr)})
		return
	}
	gotState := q.Get("state")
	if gotState == "" || subtle.ConstantTimeCompare([]byte(gotState), []byte(expectedState)) != 1 {
		http.Error(w, "Invalid state parameter.", http.StatusBadRequest)
		deliver(pkceCallbackResult{err: errors.New("auth: oauth callback state mismatch")})
		return
	}
	if iss := strings.TrimSpace(q.Get("iss")); iss != "" && expectedIssuer != "" {
		if strings.TrimRight(iss, "/") != strings.TrimRight(expectedIssuer, "/") {
			http.Error(w, "Invalid issuer parameter.", http.StatusBadRequest)
			deliver(pkceCallbackResult{err: errors.New("auth: oauth callback issuer mismatch")})
			return
		}
	}
	code := strings.TrimSpace(q.Get("code"))
	if code == "" {
		http.Error(w, "Missing authorization code.", http.StatusBadRequest)
		deliver(pkceCallbackResult{err: errors.New("auth: oauth callback missing authorization code")})
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusOK)
	_, _ = io.WriteString(w, "<!doctype html><html><body><h1>Authentication complete</h1><p>You may close this window and return to chef-cli.</p></body></html>")
	deliver(pkceCallbackResult{code: code})
}

func shutdownCallbackServer(srv *http.Server) {
	shutdownCtx, cancel := context.WithTimeout(context.Background(), pkceShutdownTimeout)
	defer cancel()
	_ = srv.Shutdown(shutdownCtx)
}

func waitForPKCECallback(ctx context.Context, resultCh <-chan pkceCallbackResult, serveErrCh <-chan error) (string, error) {
	select {
	case res := <-resultCh:
		return res.code, res.err
	case err := <-serveErrCh:
		if err != nil {
			return "", fmt.Errorf("auth: loopback callback server failed: %w", err)
		}
		return "", errors.New("auth: loopback callback server exited unexpectedly")
	case <-ctx.Done():
		return "", ctx.Err()
	}
}

func buildPKCEAuthorizeURL(cfg PKCELoginConfig, redirectURI string, pkce PKCEChallenge, state string) (string, error) {
	u, err := url.Parse(cfg.Metadata.AuthorizationEndpoint)
	if err != nil {
		return "", fmt.Errorf("auth: parse authorization_endpoint: %w", err)
	}
	q := u.Query()
	q.Set("response_type", "code")
	q.Set("client_id", strings.TrimSpace(cfg.ClientID))
	q.Set("redirect_uri", redirectURI)
	q.Set("code_challenge", pkce.Challenge)
	q.Set("code_challenge_method", pkce.Method)
	q.Set("state", state)
	if res := strings.TrimSpace(cfg.Resource); res != "" {
		q.Set("resource", res)
	}
	if scope := strings.TrimSpace(cfg.Scope); scope != "" {
		q.Set("scope", scope)
	}
	u.RawQuery = q.Encode()
	return u.String(), nil
}

func exchangePKCECode(
	ctx context.Context,
	doer Doer,
	cfg PKCELoginConfig,
	redirectURI, code, verifier string,
) (SessionRecord, error) {
	form := url.Values{
		"grant_type":    {"authorization_code"},
		"client_id":     {strings.TrimSpace(cfg.ClientID)},
		"code":          {code},
		"redirect_uri":  {redirectURI},
		"code_verifier": {verifier},
	}
	if res := strings.TrimSpace(cfg.Resource); res != "" {
		form.Set("resource", res)
	}
	statusCode, raw, err := postOAuthForm(ctx, doer, cfg.Metadata.TokenEndpoint, form, defaultOAuthMaxBodyBytes, verifier, code)
	if err != nil {
		return SessionRecord{}, err
	}
	parsed, expiresIn, err := parseInteractiveTokenResponse(statusCode, raw, verifier, code)
	if err != nil {
		return SessionRecord{}, err
	}
	clock := cfg.Clock
	if clock == nil {
		clock = time.Now
	}
	now := clock().UTC()
	scope := parsed.Scope
	if scope == "" {
		scope = strings.TrimSpace(cfg.Scope)
	}
	return SessionRecord{
		Issuer:             cfg.Metadata.Issuer,
		Resource:           strings.TrimSpace(cfg.Resource),
		ClientID:           strings.TrimSpace(cfg.ClientID),
		TokenEndpoint:      cfg.Metadata.TokenEndpoint,
		RevocationEndpoint: cfg.Metadata.RevocationEndpoint,
		AccessToken:        parsed.AccessToken,
		RefreshToken:       parsed.RefreshToken,
		TokenType:          parsed.TokenType,
		Scope:              scope,
		ExpiresAt:          now.Add(expiresIn),
		ObtainedAt:         now,
		Flow:               "pkce",
	}, nil
}

func randomBase64URL(rng io.Reader, n int) (string, error) {
	if rng == nil {
		rng = rand.Reader
	}
	buf := make([]byte, n)
	if _, err := io.ReadFull(rng, buf); err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(buf), nil
}
