package auth

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"slices"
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

	tok, tokenType, expiresIn, err := s.exchangeToken(exchangeCtx)

	s.mu.Lock()
	if err == nil {
		s.cachedToken = tok
		s.cachedTokenType = tokenType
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
	if slices.Contains(s.recentTokens, tok) {
		return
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
// access tokens in text with [redacted].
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

func (s *OAuthTokenSource) parseTokenResponseWithType(statusCode int, raw []byte, assertion, dpopProof string) (string, string, time.Duration, error) {
	var parsed oauthTokenResponse
	decodeErr := json.Unmarshal(raw, &parsed)
	if statusCode < 200 || statusCode >= 300 {
		if decodeErr == nil && parsed.Error != "" {
			return "", "", 0, fmt.Errorf("auth: oauth token endpoint returned HTTP %d (%s)", statusCode, s.redactExchange(parsed.Error, assertion, strings.TrimSpace(parsed.AccessToken), dpopProof))
		}
		return "", "", 0, fmt.Errorf("auth: oauth token endpoint returned HTTP %d", statusCode)
	}
	if decodeErr != nil {
		return "", "", 0, errors.New("auth: malformed oauth token response")
	}
	tok := strings.TrimSpace(parsed.AccessToken)
	if tok == "" {
		return "", "", 0, errors.New("auth: oauth token response missing access_token")
	}
	if strings.ContainsAny(tok, "\r\n\x00") {
		return "", "", 0, errors.New("auth: oauth token response contains control character")
	}
	if parsed.ExpiresIn <= 0 {
		return "", "", 0, errors.New("auth: oauth token response missing positive expires_in")
	}
	tokenType := strings.TrimSpace(parsed.TokenType)
	if tokenType == "" {
		tokenType = "Bearer"
	}
	const maxExpiresInSeconds = math.MaxInt64 / int64(time.Second)
	if parsed.ExpiresIn > maxExpiresInSeconds {
		return tok, tokenType, time.Duration(maxExpiresInSeconds) * time.Second, nil
	}
	return tok, tokenType, time.Duration(parsed.ExpiresIn) * time.Second, nil
}

func (s *OAuthTokenSource) redactExchange(text, assertion, accessToken, dpopProof string) string {
	out := s.Redact(text)
	return redactValues(out, assertion, accessToken, dpopProof)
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
	return redactTokenSourceWithExtra(ts, text, usedToken)
}

func redactTokenSourceWithExtra(ts TokenSource, text, usedToken string, extra ...string) string {
	var secrets []string
	switch v := ts.(type) {
	case *OAuthTokenSource:
		v.mu.Lock()
		secrets = make([]string, 0, len(v.staticSecrets)+len(v.recentTokens)+1+len(extra))
		secrets = append(secrets, v.staticSecrets...)
		secrets = append(secrets, v.recentTokens...)
		v.mu.Unlock()
	case *StaticTokenSource:
		secrets = append(secrets, v.token)
	case SecretRedactor:
		allExtra := make([]string, 0, 1+len(extra))
		if usedToken != "" {
			allExtra = append(allExtra, usedToken)
		}
		allExtra = append(allExtra, extra...)
		return redactValues(v.Redact(text), allExtra...)
	}
	if usedToken != "" {
		secrets = append(secrets, usedToken)
	}
	secrets = append(secrets, extra...)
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
	return redactErrorWithExtra(ts, err, usedToken)
}

func redactErrorWithExtra(ts TokenSource, err error, usedToken string, extra ...string) error {
	if err == nil {
		return nil
	}
	msg := redactTokenSourceWithExtra(ts, err.Error(), usedToken, extra...)
	if msg == err.Error() {
		return err
	}
	return &redactedError{msg: msg, cause: err}
}

// DoWithAuthRetry executes an authenticated HTTP request using ts. When DPoP
// is active and the resource server responds with HTTP 401 use_dpop_nonce and
// a DPoP-Nonce header, it captures the resource nonce (separately from the
// token-endpoint nonce) and retries once with the same token. When the
// endpoint responds with HTTP 401 Unauthorized and ts.Invalidate(usedToken)
// returns true, it drains the 401 response, fetches a fresh token, and retries
// the request once.
func DoWithAuthRetry(
	ctx context.Context,
	ts TokenSource,
	buildReq func(token string) (*http.Request, error),
	do func(*http.Request) (*http.Response, error),
) (*http.Response, string, error) {
	return doWithAuthRetry(ctx, ts, buildReq, do)
}
