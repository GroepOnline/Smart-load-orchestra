package auth

import (
	"bytes"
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

const (
	// TokenExchangeGrantType is the RFC 8693 OAuth 2.0 Token Exchange grant type.
	TokenExchangeGrantType = "urn:ietf:params:oauth:grant-type:token-exchange"
	// AccessTokenType is the RFC 8693 token type identifier for access tokens.
	AccessTokenType = "urn:ietf:params:oauth:token-type:access_token"
)

// TokenExchangeRequest describes an RFC 8693 delegated token exchange request.
type TokenExchangeRequest struct {
	SubjectToken     string
	SubjectTokenType string
	ActorToken       string
	ActorTokenType   string
	Resource         string
	Audience         string
	Scope            string
}

// TokenExchangeResult holds the issued delegated token and its metadata.
type TokenExchangeResult struct {
	AccessToken     string
	TokenType       string
	IssuedTokenType string
	ExpiresIn       time.Duration
	Scope           string
}

type tokenExchangeResponse struct {
	AccessToken      string          `json:"access_token"`
	TokenType        string          `json:"token_type"`
	IssuedTokenType  string          `json:"issued_token_type"`
	ExpiresIn        json.RawMessage `json:"expires_in"`
	Scope            string          `json:"scope"`
	Error            string          `json:"error"`
	ErrorDescription string          `json:"error_description"`
}

// ExchangeToken performs an RFC 8693 Token Exchange against POST /oauth/token
// using the configured client authentication (private_key_jwt or
// client_credentials) and optional DPoP proof header with single-retry
// DPoP-Nonce challenge handling.
func (s *OAuthTokenSource) ExchangeToken(ctx context.Context, req TokenExchangeRequest) (TokenExchangeResult, error) {
	subjectToken := strings.TrimSpace(req.SubjectToken)
	if subjectToken == "" {
		return TokenExchangeResult{}, errors.New("auth: token exchange requires subject_token")
	}
	exchangeCtx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	res, nonce, err := s.doTokenExchange(exchangeCtx, req, "")
	if err != nil && nonce != "" && s.dpopSigner != nil {
		res, _, err = s.doTokenExchange(exchangeCtx, req, nonce)
	}
	return res, err
}

func (s *OAuthTokenSource) doTokenExchange(ctx context.Context, exReq TokenExchangeRequest, dpopNonce string) (TokenExchangeResult, string, error) {
	req, assertion, err := s.buildFormTokenRequest(ctx, s.buildTokenExchangeForm(exReq), dpopNonce)
	if err != nil {
		return TokenExchangeResult{}, "", err
	}
	res, err := s.client.Do(req)
	if err != nil {
		return TokenExchangeResult{}, "", fmt.Errorf("auth: token exchange request failed: %s", s.redactTokenExchange(err.Error(), assertion, exReq.SubjectToken, exReq.ActorToken, ""))
	}
	defer func() { _ = res.Body.Close() }()
	if res.StatusCode >= 300 && res.StatusCode < 400 {
		return TokenExchangeResult{}, "", fmt.Errorf("auth: oauth token endpoint attempted redirect (HTTP %d)", res.StatusCode)
	}
	raw, err := io.ReadAll(io.LimitReader(res.Body, s.maxBodyBytes+1))
	if err != nil {
		return TokenExchangeResult{}, "", fmt.Errorf("auth: read token exchange response: %s", s.redactTokenExchange(err.Error(), assertion, exReq.SubjectToken, exReq.ActorToken, ""))
	}
	if int64(len(raw)) > s.maxBodyBytes {
		return TokenExchangeResult{}, "", errors.New("auth: oauth token response exceeds configured byte limit")
	}
	return s.parseTokenExchangeResponse(res, raw, assertion, exReq)
}

func (s *OAuthTokenSource) buildTokenExchangeForm(exReq TokenExchangeRequest) url.Values {
	form := url.Values{
		"grant_type":         {TokenExchangeGrantType},
		"subject_token":      {strings.TrimSpace(exReq.SubjectToken)},
		"subject_token_type": {firstNonEmpty(exReq.SubjectTokenType, AccessTokenType)},
	}
	if actor := strings.TrimSpace(exReq.ActorToken); actor != "" {
		form.Set("actor_token", actor)
		form.Set("actor_token_type", firstNonEmpty(exReq.ActorTokenType, AccessTokenType))
	}
	if resource := firstNonEmpty(exReq.Resource, s.resource); resource != "" {
		form.Set("resource", resource)
	}
	if aud := strings.TrimSpace(exReq.Audience); aud != "" {
		form.Set("audience", aud)
	}
	if scope := strings.TrimSpace(exReq.Scope); scope != "" {
		form.Set("scope", scope)
	}
	return form
}

func (s *OAuthTokenSource) parseTokenExchangeResponse(res *http.Response, raw []byte, assertion string, exReq TokenExchangeRequest) (TokenExchangeResult, string, error) {
	var parsed tokenExchangeResponse
	decodeErr := json.Unmarshal(raw, &parsed)
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		if decodeErr == nil {
			if nextNonce, ok := extractDPoPNonceChallenge(res, parsed.Error); ok {
				return TokenExchangeResult{}, nextNonce, errors.New("auth: oauth token endpoint requested DPoP-Nonce")
			}
			if parsed.Error != "" {
				return TokenExchangeResult{}, "", fmt.Errorf("auth: token exchange returned HTTP %d (%s)", res.StatusCode, s.redactTokenExchange(parsed.Error, assertion, exReq.SubjectToken, exReq.ActorToken, parsed.AccessToken))
			}
		}
		return TokenExchangeResult{}, "", fmt.Errorf("auth: token exchange returned HTTP %d", res.StatusCode)
	}
	if decodeErr != nil {
		return TokenExchangeResult{}, "", errors.New("auth: malformed token exchange response")
	}
	tok := strings.TrimSpace(parsed.AccessToken)
	if tok == "" {
		return TokenExchangeResult{}, "", errors.New("auth: token exchange response missing access_token")
	}
	if strings.ContainsAny(tok, "\r\n\x00") {
		return TokenExchangeResult{}, "", errors.New("auth: token exchange response contains control character")
	}
	expiresIn, err := parseOptionalExpiresIn(parsed.ExpiresIn)
	if err != nil {
		return TokenExchangeResult{}, "", err
	}
	s.mu.Lock()
	s.recordRecentTokenLocked(tok)
	s.mu.Unlock()
	return TokenExchangeResult{
		AccessToken:     tok,
		TokenType:       firstNonEmpty(parsed.TokenType, "Bearer"),
		IssuedTokenType: firstNonEmpty(parsed.IssuedTokenType, AccessTokenType),
		ExpiresIn:       expiresIn,
		Scope:           strings.TrimSpace(parsed.Scope),
	}, "", nil
}

func parseOptionalExpiresIn(raw json.RawMessage) (time.Duration, error) {
	if len(raw) == 0 {
		return 0, nil
	}
	trimmed := bytes.TrimSpace(raw)
	if bytes.Equal(trimmed, []byte("null")) {
		return 0, errors.New("auth: token exchange response has invalid expires_in")
	}
	var expiresSec int64
	if err := json.Unmarshal(trimmed, &expiresSec); err != nil {
		return 0, errors.New("auth: malformed token exchange response")
	}
	const maxExpiresInSeconds = math.MaxInt64 / int64(time.Second)
	if expiresSec <= 0 || expiresSec > maxExpiresInSeconds {
		return 0, errors.New("auth: token exchange response has invalid expires_in")
	}
	return time.Duration(expiresSec) * time.Second, nil
}

func (s *OAuthTokenSource) redactTokenExchange(text, assertion, subjectToken, actorToken, accessToken string) string {
	out := s.Redact(text)
	return redactValues(out, assertion, subjectToken, actorToken, accessToken)
}

func (s *OAuthTokenSource) exchangeToken(ctx context.Context) (string, string, time.Duration, error) {
	tok, tokenType, expiresIn, nonce, err := s.doClientCredentialsExchange(ctx, "")
	if err != nil && nonce != "" && s.dpopSigner != nil {
		tok, tokenType, expiresIn, _, err = s.doClientCredentialsExchange(ctx, nonce)
	}
	return tok, tokenType, expiresIn, err
}

func (s *OAuthTokenSource) doClientCredentialsExchange(ctx context.Context, dpopNonce string) (string, string, time.Duration, string, error) {
	req, assertion, err := s.buildTokenRequestWithNonce(ctx, dpopNonce)
	if err != nil {
		return "", "", 0, "", err
	}
	res, err := s.client.Do(req)
	if err != nil {
		return "", "", 0, "", fmt.Errorf("auth: oauth token request failed: %s", s.redactExchange(err.Error(), assertion, ""))
	}
	defer func() { _ = res.Body.Close() }()
	if res.StatusCode >= 300 && res.StatusCode < 400 {
		return "", "", 0, "", fmt.Errorf("auth: oauth token endpoint attempted redirect (HTTP %d)", res.StatusCode)
	}
	raw, err := io.ReadAll(io.LimitReader(res.Body, s.maxBodyBytes+1))
	if err != nil {
		return "", "", 0, "", fmt.Errorf("auth: read oauth token response: %s", s.redactExchange(err.Error(), assertion, ""))
	}
	if int64(len(raw)) > s.maxBodyBytes {
		return "", "", 0, "", errors.New("auth: oauth token response exceeds configured byte limit")
	}
	if res.StatusCode == http.StatusBadRequest {
		var errBody oauthTokenResponse
		if json.Unmarshal(raw, &errBody) == nil {
			if nextNonce, ok := extractDPoPNonceChallenge(res, errBody.Error); ok {
				return "", "", 0, nextNonce, errors.New("auth: oauth token endpoint requested DPoP-Nonce")
			}
		}
	}
	tok, tokenType, expiresIn, err := s.parseTokenResponseWithType(res.StatusCode, raw, assertion)
	return tok, tokenType, expiresIn, "", err
}

func (s *OAuthTokenSource) buildTokenRequestWithNonce(ctx context.Context, dpopNonce string) (*http.Request, string, error) {
	form := url.Values{"grant_type": {"client_credentials"}}
	if s.resource != "" {
		form.Set("resource", s.resource)
	}
	if s.scope != "" {
		form.Set("scope", s.scope)
	}
	return s.buildFormTokenRequest(ctx, form, dpopNonce)
}

func (s *OAuthTokenSource) buildFormTokenRequest(ctx context.Context, form url.Values, dpopNonce string) (*http.Request, string, error) {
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
	if err := s.attachTokenDPoPHeader(req, dpopNonce, assertion); err != nil {
		return nil, "", err
	}
	return req, assertion, nil
}
