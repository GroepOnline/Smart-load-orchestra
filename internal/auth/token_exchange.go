package auth

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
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
	AccessToken      string `json:"access_token"`
	TokenType        string `json:"token_type"`
	IssuedTokenType  string `json:"issued_token_type"`
	ExpiresIn        int64  `json:"expires_in"`
	Scope            string `json:"scope"`
	Error            string `json:"error"`
	ErrorDescription string `json:"error_description"`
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
	res, nonce, err := s.doTokenExchange(ctx, req, "")
	if err != nil && nonce != "" && s.dpopSigner != nil {
		res, _, err = s.doTokenExchange(ctx, req, nonce)
	}
	return res, err
}

func (s *OAuthTokenSource) doTokenExchange(ctx context.Context, exReq TokenExchangeRequest, dpopNonce string) (TokenExchangeResult, string, error) {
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

	req, assertion, err := s.buildFormTokenRequest(ctx, form, dpopNonce)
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

	var parsed tokenExchangeResponse
	decodeErr := json.Unmarshal(raw, &parsed)
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		if decodeErr == nil && parsed.Error == "use_dpop_nonce" {
			if nextNonce := strings.TrimSpace(res.Header.Get("DPoP-Nonce")); nextNonce != "" {
				return TokenExchangeResult{}, nextNonce, errors.New("auth: oauth token endpoint requested DPoP-Nonce")
			}
		}
		if decodeErr == nil && parsed.Error != "" {
			return TokenExchangeResult{}, "", fmt.Errorf("auth: token exchange returned HTTP %d (%s)", res.StatusCode, s.redactTokenExchange(parsed.Error, assertion, exReq.SubjectToken, exReq.ActorToken, parsed.AccessToken))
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
	if parsed.ExpiresIn <= 0 {
		return TokenExchangeResult{}, "", errors.New("auth: token exchange response missing positive expires_in")
	}
	s.mu.Lock()
	s.recordRecentTokenLocked(tok)
	s.mu.Unlock()
	tokenType := strings.TrimSpace(parsed.TokenType)
	if tokenType == "" {
		tokenType = "Bearer"
	}
	return TokenExchangeResult{
		AccessToken:     tok,
		TokenType:       tokenType,
		IssuedTokenType: firstNonEmpty(parsed.IssuedTokenType, AccessTokenType),
		ExpiresIn:       time.Duration(parsed.ExpiresIn) * time.Second,
		Scope:           strings.TrimSpace(parsed.Scope),
	}, "", nil
}

func (s *OAuthTokenSource) redactTokenExchange(text, assertion, subjectToken, actorToken, accessToken string) string {
	out := s.Redact(text)
	return redactValues(out, assertion, subjectToken, actorToken, accessToken)
}
