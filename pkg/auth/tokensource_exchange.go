package auth

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/tokenlifecycle"
)

type extraSecretRedactor interface {
	RedactWithExtra(text string, extra ...string) string
}

// Token returns a cached access token or performs a single-flight exchange at
// POST /oauth/token when the cache is empty or within the proactive refresh
// window.
func (s *OAuthTokenSource) Token(ctx context.Context) (string, error) {
	if tok, ok := s.cache.Get(s.clock()); ok {
		return tok, nil
	}
	return s.flight.Do(ctx, s.timeout, func(exchangeCtx context.Context) (string, error) {
		if tok, ok := s.cache.Get(s.clock()); ok {
			return tok, nil
		}
		tok, tokenType, expiresIn, err := s.exchangeToken(exchangeCtx)
		if err != nil {
			return "", err
		}
		now := s.clock()
		s.mu.Lock()
		s.cachedTokenType = tokenType
		s.mu.Unlock()
		s.cache.Store(tok, tokenlifecycle.ComputeRefreshAt(now, now.Add(expiresIn), s.refreshSkew))
		s.secrets.Record(tok)
		return tok, nil
	})
}

// Invalidate clears the cached token only if it still matches staleToken,
// preventing concurrent 401 responses from triggering a refresh storm.
func (s *OAuthTokenSource) Invalidate(staleToken string) bool {
	return s.cache.Invalidate(staleToken)
}

// Redact replaces configured secrets, private key material, and recently minted
// access tokens in text with [redacted].
func (s *OAuthTokenSource) Redact(text string) string {
	return s.RedactWithExtra(text)
}

// RedactWithExtra replaces configured secrets, private key material, recently
// minted access tokens, and any extra secrets in text with [redacted] in a
// single pass.
func (s *OAuthTokenSource) RedactWithExtra(text string, extra ...string) string {
	return s.secrets.Redact(text, extra...)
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
	return tok, tokenType, tokenlifecycle.ClampExpiresIn(parsed.ExpiresIn), nil
}

func (s *OAuthTokenSource) redactExchange(text, assertion, accessToken, dpopProof string) string {
	return s.RedactWithExtra(text, assertion, accessToken, dpopProof)
}

// RedactTokenSource redacts secrets known to ts plus the given token from text
// in a single pass so replacement markers are never re-scanned.
func RedactTokenSource(ts TokenSource, text, usedToken string) string {
	return redactTokenSourceWithExtra(ts, text, usedToken)
}

func redactTokenSourceWithExtra(ts TokenSource, text, usedToken string, extra ...string) string {
	allExtra := make([]string, 0, 1+len(extra))
	if usedToken != "" {
		allExtra = append(allExtra, usedToken)
	}
	allExtra = append(allExtra, extra...)
	if r, ok := ts.(extraSecretRedactor); ok {
		return r.RedactWithExtra(text, allExtra...)
	}
	if r, ok := ts.(SecretRedactor); ok {
		return tokenlifecycle.RedactValues(r.Redact(text), allExtra...)
	}
	return tokenlifecycle.RedactValues(text, allExtra...)
}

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
	return &tokenlifecycle.RedactedError{Msg: msg, Cause: err}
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
