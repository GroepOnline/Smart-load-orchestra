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

	"github.com/GroepOnline/Smart-load-orchestra/internal/tokenlifecycle"
)

const (
	// TokenExchangeGrantType is the RFC 8693 OAuth 2.0 Token Exchange grant type.
	TokenExchangeGrantType = "urn:ietf:params:oauth:grant-type:token-exchange" //nolint:gosec // constant names an environment variable or OAuth URN, not a secret
	// AccessTokenType is the RFC 8693 token type identifier for access tokens.
	AccessTokenType = "urn:ietf:params:oauth:token-type:access_token" //nolint:gosec // constant names an environment variable or OAuth URN, not a secret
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
	req = normalizeTokenExchangeRequest(req)
	if req.SubjectToken == "" {
		return TokenExchangeResult{}, errors.New("auth: token exchange requires subject_token")
	}
	exchangeCtx := ctx
	if s.timeout > 0 {
		var cancel context.CancelFunc
		exchangeCtx, cancel = context.WithTimeout(ctx, s.timeout)
		defer cancel()
	}
	nonce := s.currentDPoPNonce()
	res, nextNonce, err := s.doTokenExchange(exchangeCtx, req, nonce)
	if err != nil && nextNonce != "" && nextNonce != nonce && s.dpopSigner != nil {
		res, _, err = s.doTokenExchange(exchangeCtx, req, nextNonce)
	}
	return res, err
}

func normalizeTokenExchangeRequest(req TokenExchangeRequest) TokenExchangeRequest {
	return TokenExchangeRequest{
		SubjectToken:     strings.TrimSpace(req.SubjectToken),
		SubjectTokenType: strings.TrimSpace(req.SubjectTokenType),
		ActorToken:       strings.TrimSpace(req.ActorToken),
		ActorTokenType:   strings.TrimSpace(req.ActorTokenType),
		Resource:         strings.TrimSpace(req.Resource),
		Audience:         strings.TrimSpace(req.Audience),
		Scope:            strings.TrimSpace(req.Scope),
	}
}

func (s *OAuthTokenSource) doTokenExchange(ctx context.Context, exReq TokenExchangeRequest, dpopNonce string) (TokenExchangeResult, string, error) {
	req, assertion, err := s.buildFormTokenRequest(ctx, s.buildTokenExchangeForm(exReq), dpopNonce)
	if err != nil {
		return TokenExchangeResult{}, "", err
	}
	dpopProof := req.Header.Get("DPoP")
	res, err := s.client.Do(req)
	if err != nil {
		return TokenExchangeResult{}, "", &tokenlifecycle.RedactedError{
			Msg:   fmt.Sprintf("auth: token exchange request failed: %s", s.redactTokenExchange(err.Error(), assertion, exReq.SubjectToken, exReq.ActorToken, "", dpopProof)),
			Cause: err,
		}
	}
	defer func() { _ = res.Body.Close() }()
	if res.StatusCode >= 300 && res.StatusCode < 400 {
		return TokenExchangeResult{}, "", fmt.Errorf("auth: oauth token endpoint attempted redirect (HTTP %d)", res.StatusCode)
	}
	s.recordDPoPNonce(res)
	raw, err := io.ReadAll(io.LimitReader(res.Body, s.maxBodyBytes+1))
	if err != nil {
		return TokenExchangeResult{}, "", &tokenlifecycle.RedactedError{
			Msg:   fmt.Sprintf("auth: read token exchange response: %s", s.redactTokenExchange(err.Error(), assertion, exReq.SubjectToken, exReq.ActorToken, "", dpopProof)),
			Cause: err,
		}
	}
	if int64(len(raw)) > s.maxBodyBytes {
		return TokenExchangeResult{}, "", errors.New("auth: oauth token response exceeds configured byte limit")
	}
	return s.parseTokenExchangeResponse(res, raw, assertion, dpopProof, exReq)
}

func (s *OAuthTokenSource) buildTokenExchangeForm(exReq TokenExchangeRequest) url.Values {
	form := url.Values{
		"grant_type":         {TokenExchangeGrantType},
		"subject_token":      {exReq.SubjectToken},
		"subject_token_type": {firstNonEmpty(exReq.SubjectTokenType, AccessTokenType)},
	}
	if exReq.ActorToken != "" {
		form.Set("actor_token", exReq.ActorToken)
		form.Set("actor_token_type", firstNonEmpty(exReq.ActorTokenType, AccessTokenType))
	}
	if resource := firstNonEmpty(exReq.Resource, s.resource); resource != "" {
		form.Set("resource", resource)
	}
	if exReq.Audience != "" {
		form.Set("audience", exReq.Audience)
	}
	if exReq.Scope != "" {
		form.Set("scope", exReq.Scope)
	}
	return form
}

func (s *OAuthTokenSource) parseTokenExchangeResponse(res *http.Response, raw []byte, assertion, dpopProof string, exReq TokenExchangeRequest) (TokenExchangeResult, string, error) {
	var parsed tokenExchangeResponse
	decodeErr := json.Unmarshal(raw, &parsed)
	tok := strings.TrimSpace(parsed.AccessToken)
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		if decodeErr == nil {
			if nextNonce, ok := extractDPoPNonceChallenge(res, parsed.Error); ok {
				return TokenExchangeResult{}, nextNonce, errors.New("auth: oauth token endpoint requested DPoP-Nonce")
			}
			if parsed.Error != "" {
				return TokenExchangeResult{}, "", fmt.Errorf("auth: token exchange returned HTTP %d (%s)", res.StatusCode, s.redactTokenExchange(parsed.Error, assertion, exReq.SubjectToken, exReq.ActorToken, tok, dpopProof))
			}
		}
		return TokenExchangeResult{}, "", fmt.Errorf("auth: token exchange returned HTTP %d", res.StatusCode)
	}
	if decodeErr != nil {
		return TokenExchangeResult{}, "", errors.New("auth: malformed token exchange response")
	}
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
	s.secrets.Record(tok)
	return TokenExchangeResult{
		AccessToken:     tok,
		TokenType:       firstNonEmpty(strings.TrimSpace(parsed.TokenType), "Bearer"),
		IssuedTokenType: firstNonEmpty(strings.TrimSpace(parsed.IssuedTokenType), AccessTokenType),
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

func (s *OAuthTokenSource) redactTokenExchange(text, assertion, subjectToken, actorToken, accessToken, dpopProof string) string {
	return s.RedactWithExtra(text, assertion, subjectToken, actorToken, accessToken, dpopProof)
}

func (s *OAuthTokenSource) exchangeToken(ctx context.Context) (string, string, time.Duration, error) {
	nonce := s.currentDPoPNonce()
	tok, tokenType, expiresIn, nextNonce, err := s.doClientCredentialsExchange(ctx, nonce)
	if err != nil && nextNonce != "" && nextNonce != nonce && s.dpopSigner != nil {
		tok, tokenType, expiresIn, _, err = s.doClientCredentialsExchange(ctx, nextNonce)
	}
	return tok, tokenType, expiresIn, err
}

func (s *OAuthTokenSource) doClientCredentialsExchange(ctx context.Context, dpopNonce string) (string, string, time.Duration, string, error) {
	req, assertion, err := s.buildTokenRequestWithNonce(ctx, dpopNonce)
	if err != nil {
		return "", "", 0, "", err
	}
	dpopProof := req.Header.Get("DPoP")
	res, err := s.client.Do(req)
	if err != nil {
		return "", "", 0, "", &tokenlifecycle.RedactedError{
			Msg:   fmt.Sprintf("auth: oauth token request failed: %s", s.redactExchange(err.Error(), assertion, "", dpopProof)),
			Cause: err,
		}
	}
	defer func() { _ = res.Body.Close() }()
	if res.StatusCode >= 300 && res.StatusCode < 400 {
		return "", "", 0, "", fmt.Errorf("auth: oauth token endpoint attempted redirect (HTTP %d)", res.StatusCode)
	}
	s.recordDPoPNonce(res)
	raw, err := io.ReadAll(io.LimitReader(res.Body, s.maxBodyBytes+1))
	if err != nil {
		return "", "", 0, "", &tokenlifecycle.RedactedError{
			Msg:   fmt.Sprintf("auth: read oauth token response: %s", s.redactExchange(err.Error(), assertion, "", dpopProof)),
			Cause: err,
		}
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
	tok, tokenType, expiresIn, err := s.parseTokenResponseWithType(res.StatusCode, raw, assertion, dpopProof)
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
			return nil, "", &tokenlifecycle.RedactedError{
				Msg:   fmt.Sprintf("auth: sign client assertion: %s", s.redactExchange(err.Error(), "", "", "")),
				Cause: err,
			}
		}
		form.Set("client_id", s.clientID)
		form.Set("client_assertion_type", jwtBearerAssertionType)
		form.Set("client_assertion", assertion)
	} else if s.clientSecretAuthMethod == ClientSecretAuthMethodPost {
		form.Set("client_id", s.clientID)
		form.Set("client_secret", s.clientSecret)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.tokenURL, strings.NewReader(form.Encode()))
	if err != nil {
		return nil, "", &tokenlifecycle.RedactedError{
			Msg:   fmt.Sprintf("auth: build oauth token request: %s", s.redactExchange(err.Error(), assertion, "", "")),
			Cause: err,
		}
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
