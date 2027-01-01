package authgo

import (
	"bytes"
	"context"
	"crypto"
	"encoding/base64"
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
	TokenExchangeGrantType = "urn:ietf:params:oauth:grant-type:token-exchange" //nolint:gosec // RFC 8693 OAuth grant-type URN, not a credential
	// AccessTokenType is the RFC 8693 token type identifier for access tokens.
	AccessTokenType = "urn:ietf:params:oauth:token-type:access_token" //nolint:gosec // RFC 8693 OAuth token-type URN, not a credential
	// JWTBearerClientAssertionType is the RFC 7523 client assertion type.
	JWTBearerClientAssertionType = "urn:ietf:params:oauth:client-assertion-type:jwt-bearer" //nolint:gosec // RFC 7523 OAuth assertion-type URN, not a credential

	defaultMaxResponseBytes = 64 * 1024
)

// TokenExchangeRequest describes an RFC 8693 delegated token exchange request.
type TokenExchangeRequest struct {
	TokenURL         string
	ClientID         string
	ClientSecret     string
	AuthMethod       string // "client_secret_basic", "client_secret_post", or "private_key_jwt"
	ClientAssertion  string
	SubjectToken     string
	SubjectTokenType string
	ActorToken       string
	ActorTokenType   string
	Resource         string
	Audience         string
	Scope            string
	DPoPSigner       crypto.Signer
	DPoPNonce        string
	MaxBodyBytes     int64
	HTTPClient       *http.Client
	Now              func() time.Time
}

// TokenExchangeResult holds the issued delegated token and its metadata.
type TokenExchangeResult struct {
	AccessToken     string
	TokenType       string
	IssuedTokenType string
	ExpiresIn       time.Duration
	Scope           string
}

type tokenExchangeRespBody struct {
	AccessToken      string          `json:"access_token"`
	TokenType        string          `json:"token_type"`
	IssuedTokenType  string          `json:"issued_token_type"`
	ExpiresIn        json.RawMessage `json:"expires_in"`
	Scope            string          `json:"scope"`
	Error            string          `json:"error"`
	ErrorDescription string          `json:"error_description"`
}

// ExchangeDelegatedToken performs an RFC 8693 delegated token exchange with
// optional actor_token and optional RFC 9449 DPoP proof + single-retry DPoP-Nonce handling.
func ExchangeDelegatedToken(ctx context.Context, req TokenExchangeRequest) (TokenExchangeResult, error) {
	req.TokenURL = strings.TrimSpace(req.TokenURL)
	req.SubjectToken = strings.TrimSpace(req.SubjectToken)
	req.ActorToken = strings.TrimSpace(req.ActorToken)
	if req.TokenURL == "" {
		return TokenExchangeResult{}, errors.New("authgo: token exchange requires token_url")
	}
	if req.SubjectToken == "" {
		return TokenExchangeResult{}, errors.New("authgo: token exchange requires subject_token")
	}
	if req.Now == nil {
		req.Now = time.Now //nolint:forbidigo // fallback default clock when caller omits req.Now
	}
	if req.MaxBodyBytes <= 0 {
		req.MaxBodyBytes = defaultMaxResponseBytes
	}
	client := req.HTTPClient
	if client == nil {
		client = &http.Client{
			Timeout: 10 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		}
	}

	nonce := strings.TrimSpace(req.DPoPNonce)
	res, nextNonce, err := doTokenExchangeAttempt(ctx, client, req, nonce)
	if err != nil && nextNonce != "" && nextNonce != nonce && req.DPoPSigner != nil {
		res, _, err = doTokenExchangeAttempt(ctx, client, req, nextNonce)
	}
	return res, err
}

func doTokenExchangeAttempt(
	ctx context.Context,
	client *http.Client,
	exReq TokenExchangeRequest,
	dpopNonce string,
) (TokenExchangeResult, string, error) {
	form := buildTokenExchangeForm(exReq)
	secrets := []string{exReq.SubjectToken, exReq.ActorToken, exReq.ClientSecret, exReq.ClientAssertion}
	authHeader, secrets, err := applyClientAuth(exReq, form, secrets)
	if err != nil {
		return TokenExchangeResult{}, "", err
	}

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, exReq.TokenURL, strings.NewReader(form.Encode()))
	if err != nil {
		return TokenExchangeResult{}, "", fmt.Errorf("authgo: build token exchange request: %s", redactSecrets(err.Error(), secrets...))
	}
	httpReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	httpReq.Header.Set("Accept", "application/json")
	if authHeader != "" {
		httpReq.Header.Set("Authorization", authHeader)
	}
	if exReq.DPoPSigner != nil {
		proof, err := CreateProof(exReq.DPoPSigner, http.MethodPost, exReq.TokenURL, "", dpopNonce, exReq.Now())
		if err != nil {
			return TokenExchangeResult{}, "", fmt.Errorf("authgo: create DPoP proof: %s", redactSecrets(err.Error(), secrets...))
		}
		secrets = append(secrets, proof)
		httpReq.Header.Set("DPoP", proof)
	}

	resp, err := client.Do(httpReq)
	if err != nil {
		return TokenExchangeResult{}, "", fmt.Errorf("authgo: token exchange request failed: %s", redactSecrets(err.Error(), secrets...))
	}
	defer func() { _ = resp.Body.Close() }()

	return parseTokenExchangeResponse(resp, exReq.MaxBodyBytes, secrets)
}

func buildTokenExchangeForm(exReq TokenExchangeRequest) url.Values {
	form := url.Values{
		"grant_type":         {TokenExchangeGrantType},
		"subject_token":      {exReq.SubjectToken},
		"subject_token_type": {firstNonEmpty(strings.TrimSpace(exReq.SubjectTokenType), AccessTokenType)},
	}
	if exReq.ActorToken != "" {
		form.Set("actor_token", exReq.ActorToken)
		form.Set("actor_token_type", firstNonEmpty(strings.TrimSpace(exReq.ActorTokenType), AccessTokenType))
	}
	if resource := strings.TrimSpace(exReq.Resource); resource != "" {
		form.Set("resource", resource)
	}
	if audience := strings.TrimSpace(exReq.Audience); audience != "" {
		form.Set("audience", audience)
	}
	if scope := strings.TrimSpace(exReq.Scope); scope != "" {
		form.Set("scope", scope)
	}
	return form
}

func applyClientAuth(exReq TokenExchangeRequest, form url.Values, secrets []string) (string, []string, error) {
	method := strings.ToLower(strings.TrimSpace(exReq.AuthMethod))
	if method == "" {
		if exReq.ClientAssertion != "" {
			method = "private_key_jwt"
		} else {
			method = "client_secret_basic"
		}
	}
	switch method {
	case "private_key_jwt":
		if exReq.ClientAssertion == "" {
			return "", secrets, errors.New("authgo: private_key_jwt requires client_assertion")
		}
		if exReq.ClientID != "" {
			form.Set("client_id", exReq.ClientID)
		}
		form.Set("client_assertion_type", JWTBearerClientAssertionType)
		form.Set("client_assertion", exReq.ClientAssertion)
		return "", secrets, nil
	case "client_secret_post":
		form.Set("client_id", exReq.ClientID)
		form.Set("client_secret", exReq.ClientSecret)
		return "", secrets, nil
	case "client_secret_basic":
		if exReq.ClientID == "" && exReq.ClientSecret == "" {
			return "", secrets, nil
		}
		rawCred := url.QueryEscape(exReq.ClientID) + ":" + url.QueryEscape(exReq.ClientSecret)
		encoded := base64.StdEncoding.EncodeToString([]byte(rawCred))
		authHeader := "Basic " + encoded
		return authHeader, append(secrets, encoded, authHeader), nil
	default:
		return "", secrets, fmt.Errorf("authgo: unsupported client auth method %q", exReq.AuthMethod)
	}
}

func parseTokenExchangeResponse(resp *http.Response, maxBodyBytes int64, secrets []string) (TokenExchangeResult, string, error) {
	if resp.StatusCode >= 300 && resp.StatusCode < 400 {
		return TokenExchangeResult{}, "", fmt.Errorf("authgo: token endpoint attempted redirect (HTTP %d)", resp.StatusCode)
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxBodyBytes+1))
	if err != nil {
		return TokenExchangeResult{}, "", fmt.Errorf("authgo: read token exchange response: %s", redactSecrets(err.Error(), secrets...))
	}
	if int64(len(raw)) > maxBodyBytes {
		return TokenExchangeResult{}, "", errors.New("authgo: token exchange response exceeds byte limit")
	}

	var parsed tokenExchangeRespBody
	decodeErr := json.Unmarshal(raw, &parsed)
	tok := strings.TrimSpace(parsed.AccessToken)
	secrets = append(secrets, tok)

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return handleTokenExchangeError(resp, parsed, decodeErr, secrets)
	}
	if decodeErr != nil {
		return TokenExchangeResult{}, "", errors.New("authgo: malformed token exchange response")
	}
	if tok == "" || strings.ContainsAny(tok, "\r\n\x00") {
		return TokenExchangeResult{}, "", errors.New("authgo: invalid access_token in token exchange response")
	}
	expiresIn, err := parseOptionalExpiresIn(parsed.ExpiresIn)
	if err != nil {
		return TokenExchangeResult{}, "", err
	}
	return TokenExchangeResult{
		AccessToken:     tok,
		TokenType:       firstNonEmpty(strings.TrimSpace(parsed.TokenType), AuthSchemeBearer),
		IssuedTokenType: firstNonEmpty(strings.TrimSpace(parsed.IssuedTokenType), AccessTokenType),
		ExpiresIn:       expiresIn,
		Scope:           strings.TrimSpace(parsed.Scope),
	}, "", nil
}

func handleTokenExchangeError(resp *http.Response, parsed tokenExchangeRespBody, decodeErr error, secrets []string) (TokenExchangeResult, string, error) {
	if decodeErr == nil {
		if resp.StatusCode == http.StatusBadRequest && parsed.Error == "use_dpop_nonce" {
			if nextNonce := strings.TrimSpace(resp.Header.Get("DPoP-Nonce")); nextNonce != "" {
				return TokenExchangeResult{}, nextNonce, errors.New("authgo: token endpoint requested DPoP-Nonce")
			}
		}
		if parsed.Error != "" {
			return TokenExchangeResult{}, "", fmt.Errorf("authgo: token exchange returned HTTP %d (%s)", resp.StatusCode, redactSecrets(parsed.Error, secrets...))
		}
	}
	return TokenExchangeResult{}, "", fmt.Errorf("authgo: token exchange returned HTTP %d", resp.StatusCode)
}

func parseOptionalExpiresIn(raw json.RawMessage) (time.Duration, error) {
	if len(raw) == 0 {
		return 0, nil
	}
	trimmed := bytes.TrimSpace(raw)
	if bytes.Equal(trimmed, []byte("null")) {
		return 0, errors.New("authgo: invalid expires_in")
	}
	var expiresSec int64
	if err := json.Unmarshal(trimmed, &expiresSec); err != nil {
		return 0, errors.New("authgo: malformed expires_in")
	}
	const maxExpiresInSeconds = math.MaxInt64 / int64(time.Second)
	if expiresSec <= 0 || expiresSec > maxExpiresInSeconds {
		return 0, errors.New("authgo: invalid expires_in")
	}
	return time.Duration(expiresSec) * time.Second, nil
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if v != "" {
			return v
		}
	}
	return ""
}

func redactSecrets(text string, secrets ...string) string {
	out := text
	for _, s := range secrets {
		if s != "" {
			out = strings.ReplaceAll(out, s, "[redacted]")
		}
	}
	return out
}
