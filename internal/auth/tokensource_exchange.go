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
)

// Token returns a cached access token or performs a single-flight exchange at
// POST /oauth/token when the cache is empty or within the proactive refresh
// window.
func (s *OAuthTokenSource) Token(ctx context.Context) (string, error) {
	now := s.clock()
	s.mu.Lock()
	if s.cachedToken != "" && now.Before(s.refreshAt) {
		tok := s.cachedToken
		s.mu.Unlock()
		return tok, nil
	}
	if s.inFlight != nil {
		flight := s.inFlight
		s.mu.Unlock()
		return waitTokenFlight(ctx, flight)
	}
	flight := &tokenFlight{done: make(chan struct{})}
	s.inFlight = flight
	s.mu.Unlock()

	go s.runFlight(ctx, flight)
	return waitTokenFlight(ctx, flight)
}

func waitTokenFlight(ctx context.Context, flight *tokenFlight) (string, error) {
	select {
	case <-flight.done:
		return flight.token, flight.err
	case <-ctx.Done():
		return "", ctx.Err()
	}
}

func (s *OAuthTokenSource) runFlight(callerCtx context.Context, flight *tokenFlight) {
	// Detach from a single caller's cancellation so one aborted waiter cannot
	// fail a shared single-flight token exchange for concurrent callers.
	exchangeCtx, cancel := context.WithTimeout(context.WithoutCancel(callerCtx), s.timeout)
	defer cancel()

	tok, expiresIn, err := s.exchangeToken(exchangeCtx)

	s.mu.Lock()
	if err == nil {
		s.cachedToken = tok
		s.refreshAt = s.computeRefreshAt(s.clock(), expiresIn)
		s.recordRecentTokenLocked(tok)
	}
	flight.token = tok
	flight.err = err
	s.inFlight = nil
	close(flight.done)
	s.mu.Unlock()
}

func (s *OAuthTokenSource) computeRefreshAt(now time.Time, expiresIn time.Duration) time.Time {
	lead := s.refreshSkew
	if lead <= 0 {
		lead = min(defaultRefreshLeadCap, expiresIn/5)
	}
	if lead >= expiresIn {
		return now
	}
	return now.Add(expiresIn - lead)
}

func (s *OAuthTokenSource) recordRecentTokenLocked(tok string) {
	if tok == "" {
		return
	}
	for _, existing := range s.recentTokens {
		if existing == tok {
			return
		}
	}
	const maxRemembered = 4
	if len(s.recentTokens) >= maxRemembered {
		s.recentTokens = append(s.recentTokens[1:], tok)
		return
	}
	s.recentTokens = append(s.recentTokens, tok)
}

// Invalidate clears the cached token only if it still matches staleToken,
// preventing concurrent 401 responses from triggering a refresh storm.
func (s *OAuthTokenSource) Invalidate(staleToken string) bool {
	if staleToken == "" {
		return false
	}
	s.mu.Lock()
	if s.cachedToken == staleToken {
		s.cachedToken = ""
		s.refreshAt = time.Time{}
	}
	s.mu.Unlock()
	return true
}

// Redact replaces configured secrets, private key material, and recently minted
// bearer tokens in text with [redacted].
func (s *OAuthTokenSource) Redact(text string) string {
	s.mu.Lock()
	tokens := append([]string(nil), s.recentTokens...)
	s.mu.Unlock()
	out := redactValues(text, s.staticSecrets...)
	return redactValues(out, tokens...)
}

type oauthTokenResponse struct {
	AccessToken      string `json:"access_token"`
	TokenType        string `json:"token_type"`
	ExpiresIn        int64  `json:"expires_in"`
	Error            string `json:"error"`
	ErrorDescription string `json:"error_description"`
}

func (s *OAuthTokenSource) exchangeToken(ctx context.Context) (string, time.Duration, error) {
	req, assertion, err := s.buildTokenRequest(ctx)
	if err != nil {
		return "", 0, err
	}
	res, err := s.client.Do(req)
	if err != nil {
		return "", 0, fmt.Errorf("auth: oauth token request failed: %s", s.redactExchange(err.Error(), assertion, ""))
	}
	defer func() { _ = res.Body.Close() }()
	if res.StatusCode >= 300 && res.StatusCode < 400 {
		return "", 0, fmt.Errorf("auth: oauth token endpoint attempted redirect (HTTP %d)", res.StatusCode)
	}
	raw, err := io.ReadAll(io.LimitReader(res.Body, s.maxBodyBytes+1))
	if err != nil {
		return "", 0, fmt.Errorf("auth: read oauth token response: %s", s.redactExchange(err.Error(), assertion, ""))
	}
	if int64(len(raw)) > s.maxBodyBytes {
		return "", 0, errors.New("auth: oauth token response exceeds configured byte limit")
	}
	return s.parseTokenResponse(res.StatusCode, raw, assertion)
}

func (s *OAuthTokenSource) buildTokenRequest(ctx context.Context) (*http.Request, string, error) {
	form := url.Values{"grant_type": {"client_credentials"}}
	if s.resource != "" {
		form.Set("resource", s.resource)
	}
	if s.scope != "" {
		form.Set("scope", s.scope)
	}
	var assertion string
	if s.authMethod == TokenAuthMethodPrivateKeyJWT {
		var err error
		assertion, err = signClientAssertion(s.signer, s.keyID, s.clientID, s.audience, s.clock(), s.assertionTTL, s.rng)
		if err != nil {
			return nil, "", fmt.Errorf("auth: sign client assertion: %s", s.redactExchange(err.Error(), "", ""))
		}
		form.Set("client_id", s.clientID)
		form.Set("client_assertion_type", jwtBearerAssertionType)
		form.Set("client_assertion", assertion)
	} else if s.clientSecretAuthMethod == IntrospectAuthMethodPost {
		form.Set("client_id", s.clientID)
		form.Set("client_secret", s.clientSecret)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.tokenURL, strings.NewReader(form.Encode()))
	if err != nil {
		return nil, "", fmt.Errorf("auth: build oauth token request: %s", s.redactExchange(err.Error(), assertion, ""))
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Accept", "application/json")
	if s.authMethod == TokenAuthMethodClientCredentials && s.basicAuthHeader != "" {
		req.Header.Set("Authorization", s.basicAuthHeader)
	}
	return req, assertion, nil
}

func (s *OAuthTokenSource) parseTokenResponse(statusCode int, raw []byte, assertion string) (string, time.Duration, error) {
	var parsed oauthTokenResponse
	decodeErr := json.Unmarshal(raw, &parsed)
	if statusCode < 200 || statusCode >= 300 {
		if decodeErr == nil && parsed.Error != "" {
			return "", 0, fmt.Errorf("auth: oauth token endpoint returned HTTP %d (%s)", statusCode, s.redactExchange(parsed.Error, assertion, parsed.AccessToken))
		}
		return "", 0, fmt.Errorf("auth: oauth token endpoint returned HTTP %d", statusCode)
	}
	if decodeErr != nil {
		return "", 0, errors.New("auth: malformed oauth token response")
	}
	tok := strings.TrimSpace(parsed.AccessToken)
	if tok == "" {
		return "", 0, errors.New("auth: oauth token response missing access_token")
	}
	if strings.ContainsAny(tok, "\r\n\x00") {
		return "", 0, errors.New("auth: oauth token response contains control character")
	}
	if parsed.ExpiresIn <= 0 {
		return "", 0, errors.New("auth: oauth token response missing positive expires_in")
	}
	const maxExpiresInSeconds = math.MaxInt64 / int64(time.Second)
	if parsed.ExpiresIn > maxExpiresInSeconds {
		return tok, time.Duration(maxExpiresInSeconds) * time.Second, nil
	}
	return tok, time.Duration(parsed.ExpiresIn) * time.Second, nil
}

func (s *OAuthTokenSource) redactExchange(text, assertion, accessToken string) string {
	out := s.Redact(text)
	return redactValues(out, assertion, accessToken)
}

func redactValues(text string, secrets ...string) string {
	pairs := make([]string, 0, len(secrets)*2)
	seen := make(map[string]struct{}, len(secrets))
	for _, secret := range secrets {
		if secret == "" {
			continue
		}
		if _, dup := seen[secret]; dup {
			continue
		}
		seen[secret] = struct{}{}
		pairs = append(pairs, secret, "[redacted]")
	}
	if len(pairs) == 0 {
		return text
	}
	return strings.NewReplacer(pairs...).Replace(text)
}

// RedactTokenSource redacts secrets known to ts plus the given token from text
// in a single pass so replacement markers are never re-scanned.
func RedactTokenSource(ts TokenSource, text, usedToken string) string {
	var secrets []string
	switch v := ts.(type) {
	case *OAuthTokenSource:
		v.mu.Lock()
		secrets = make([]string, 0, len(v.staticSecrets)+len(v.recentTokens)+1)
		secrets = append(secrets, v.staticSecrets...)
		secrets = append(secrets, v.recentTokens...)
		v.mu.Unlock()
	case *StaticTokenSource:
		secrets = append(secrets, v.token)
	case SecretRedactor:
		return redactValues(v.Redact(text), usedToken)
	}
	if usedToken != "" {
		secrets = append(secrets, usedToken)
	}
	return redactValues(text, secrets...)
}

type redactedError struct {
	msg   string
	cause error
}

func (e *redactedError) Error() string { return e.msg }
func (e *redactedError) Unwrap() error { return e.cause }

// RedactError wraps err with a redacted message while preserving errors.Is and
// errors.As unwrapping for callers that inspect transport errors (e.g. timeouts).
func RedactError(ts TokenSource, err error, usedToken string) error {
	if err == nil {
		return nil
	}
	msg := RedactTokenSource(ts, err.Error(), usedToken)
	if msg == err.Error() {
		return err
	}
	return &redactedError{msg: msg, cause: err}
}

// DoWithAuthRetry executes an authenticated HTTP request using ts. When the
// endpoint responds with HTTP 401 Unauthorized and ts.Invalidate(usedToken)
// returns true, it drains the 401 response, fetches a fresh token, and retries
// the request once.
func DoWithAuthRetry(
	ctx context.Context,
	ts TokenSource,
	buildReq func(token string) (*http.Request, error),
	do func(*http.Request) (*http.Response, error),
) (*http.Response, string, error) {
	var token string
	if ts != nil {
		var err error
		token, err = ts.Token(ctx)
		if err != nil {
			return nil, "", err
		}
	}
	req, err := buildReq(token)
	if err != nil {
		return nil, token, err
	}
	res, err := do(req)
	if err != nil || res.StatusCode != http.StatusUnauthorized || ts == nil || !ts.Invalidate(token) {
		return res, token, err
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(res.Body, 4096))
	_ = res.Body.Close()

	refreshed, err := ts.Token(ctx)
	if err != nil {
		return nil, token, err
	}
	retryReq, err := buildReq(refreshed)
	if err != nil {
		return nil, refreshed, err
	}
	retryRes, err := do(retryReq)
	return retryRes, refreshed, err
}
