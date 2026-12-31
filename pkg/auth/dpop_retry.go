package auth

import (
	"context"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strings"
)

type dpopRequestAuthorizer interface {
	TokenType() string
	DPoPProof(method, rawURL, accessToken, nonce string) (string, error)
}

// DPoPResourceNonceStore caches per-origin DPoP-Nonce values returned by
// protected resource servers so DoWithAuthRetry can attach nonces proactively.
type DPoPResourceNonceStore interface {
	ResourceDPoPNonce(rawURL string) string
	RecordResourceDPoPNonce(rawURL, nonce string)
}

const maxResourceDPoPNonceOrigins = 32

func dpopResourceOrigin(rawURL string) string {
	htu, err := NormalizeDPoPHTU(rawURL)
	if err != nil {
		return ""
	}
	parsed, err := url.Parse(htu)
	if err != nil {
		return ""
	}
	return parsed.Scheme + "://" + parsed.Host
}

// ResourceDPoPNonce returns the cached resource-server DPoP-Nonce for rawURL's origin.
func (s *OAuthTokenSource) ResourceDPoPNonce(rawURL string) string {
	origin := dpopResourceOrigin(rawURL)
	if origin == "" {
		return ""
	}
	s.mu.Lock()
	nonce := s.resourceDPoPNonces[origin]
	s.mu.Unlock()
	return nonce
}

// RecordResourceDPoPNonce stores a resource-server DPoP-Nonce for rawURL's origin.
func (s *OAuthTokenSource) RecordResourceDPoPNonce(rawURL, nonce string) {
	nonce = strings.TrimSpace(nonce)
	if s.dpopSigner == nil || nonce == "" {
		return
	}
	origin := dpopResourceOrigin(rawURL)
	if origin == "" {
		return
	}
	s.mu.Lock()
	if s.resourceDPoPNonces == nil {
		s.resourceDPoPNonces = make(map[string]string)
	}
	if _, exists := s.resourceDPoPNonces[origin]; !exists && len(s.resourceDPoPNonces) >= maxResourceDPoPNonceOrigins {
		clear(s.resourceDPoPNonces)
	}
	s.resourceDPoPNonces[origin] = nonce
	s.mu.Unlock()
}

func isDPoPActive(ts TokenSource) bool {
	dpopTS, ok := ts.(dpopRequestAuthorizer)
	return ok && strings.EqualFold(dpopTS.TokenType(), "DPoP")
}

func recordResponseResourceDPoPNonce(ts TokenSource, req *http.Request, res *http.Response) {
	if res == nil || req == nil || req.URL == nil || !isDPoPActive(ts) {
		return
	}
	if store, ok := ts.(DPoPResourceNonceStore); ok {
		store.RecordResourceDPoPNonce(req.URL.String(), res.Header.Get("DPoP-Nonce"))
	}
}

func extractResourceDPoPNonceChallenge(res *http.Response) (string, bool) {
	if res == nil {
		return "", false
	}
	nextNonce := strings.TrimSpace(res.Header.Get("DPoP-Nonce"))
	if nextNonce == "" {
		return "", false
	}
	if !hasDPoPNonceWWWAuthenticate(res.Header.Values("WWW-Authenticate")) {
		return "", false
	}
	return nextNonce, true
}

func hasDPoPNonceWWWAuthenticate(headers []string) bool {
	return slices.ContainsFunc(headers, parseDPoPNonceWWWAuthenticate)
}

func skipHTTPAuthSpaces(s string, i int) int {
	for i < len(s) && (s[i] == ' ' || s[i] == '\t') {
		i++
	}
	return i
}

func skipHTTPAuthDelims(s string, i int) int {
	for i < len(s) && (s[i] == ' ' || s[i] == '\t' || s[i] == ',') {
		i++
	}
	return i
}

func readHTTPAuthToken(s string, i int) (string, int) {
	start := i
	for i < len(s) && s[i] != ' ' && s[i] != '\t' && s[i] != '=' && s[i] != ',' {
		i++
	}
	return s[start:i], i
}

func readHTTPAuthQuoted(s string, i int) (string, int) {
	i++ // skip opening '"'
	var sb strings.Builder
	for i < len(s) && s[i] != '"' {
		if s[i] == '\\' && i+1 < len(s) {
			i++
		}
		sb.WriteByte(s[i])
		i++
	}
	if i < len(s) && s[i] == '"' {
		i++
	}
	return sb.String(), i
}

func readHTTPAuthParamValue(s string, i int) (string, int) {
	i = skipHTTPAuthSpaces(s, i)
	if i < len(s) && s[i] == '"' {
		return readHTTPAuthQuoted(s, i)
	}
	start := i
	for i < len(s) && s[i] != ',' && s[i] != ' ' && s[i] != '\t' {
		i++
	}
	return s[start:i], i
}

func parseDPoPNonceWWWAuthenticate(header string) bool {
	scheme := ""
	for i := 0; i < len(header); {
		i = skipHTTPAuthDelims(header, i)
		if i >= len(header) {
			break
		}
		tok, next := readHTTPAuthToken(header, i)
		i = skipHTTPAuthSpaces(header, next)
		if i >= len(header) || header[i] != '=' {
			scheme = tok
			continue
		}
		val, afterVal := readHTTPAuthParamValue(header, i+1)
		i = afterVal
		if strings.EqualFold(scheme, "DPoP") && strings.EqualFold(tok, "error") && val == "use_dpop_nonce" {
			return true
		}
	}
	return false
}

func applyDPoPRequestAuth(ts TokenSource, req *http.Request, token, explicitNonce string) error {
	if ts == nil || req == nil || req.URL == nil || token == "" {
		return nil
	}
	dpopTS, ok := ts.(dpopRequestAuthorizer)
	if !ok || !strings.EqualFold(dpopTS.TokenType(), "DPoP") {
		return nil
	}
	nonce := strings.TrimSpace(explicitNonce)
	if nonce == "" {
		if store, ok := ts.(DPoPResourceNonceStore); ok {
			nonce = store.ResourceDPoPNonce(req.URL.String())
		}
	}
	proof, err := dpopTS.DPoPProof(req.Method, req.URL.String(), token, nonce)
	if err != nil {
		return RedactError(ts, err, token)
	}
	req.Header.Set("Authorization", "DPoP "+token)
	req.Header.Set("DPoP", proof)
	return nil
}

func buildAuthRetryRequest(ts TokenSource, token, nonce string, buildReq func(token string) (*http.Request, error)) (*http.Request, error) {
	req, err := buildReq(token)
	if err != nil {
		return nil, err
	}
	if err := applyDPoPRequestAuth(ts, req, token, nonce); err != nil {
		return nil, err
	}
	return req, nil
}

func drainAndCloseBody(res *http.Response) {
	if res == nil || res.Body == nil {
		return
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(res.Body, 4096))
	_ = res.Body.Close()
}

func executeAuthRequest(
	ts TokenSource,
	token, nonce string,
	buildReq func(token string) (*http.Request, error),
	do func(*http.Request) (*http.Response, error),
) (*http.Response, error) {
	req, err := buildAuthRetryRequest(ts, token, nonce, buildReq)
	if err != nil {
		return nil, err
	}
	dpopProof := req.Header.Get("DPoP")
	res, err := do(req)
	if err != nil {
		if dpopProof != "" {
			return res, redactErrorWithExtra(ts, err, token, dpopProof)
		}
		return res, RedactError(ts, err, token)
	}
	recordResponseResourceDPoPNonce(ts, req, res)
	return res, nil
}

func retryResourceDPoPNonce(
	ts TokenSource,
	token string,
	res *http.Response,
	buildReq func(token string) (*http.Request, error),
	do func(*http.Request) (*http.Response, error),
) (*http.Response, bool, error) {
	nextNonce, ok := extractResourceDPoPNonceChallenge(res)
	if !ok || !isDPoPActive(ts) {
		return res, false, nil
	}
	drainAndCloseBody(res)
	retryRes, err := executeAuthRequest(ts, token, nextNonce, buildReq, do)
	if err != nil {
		return retryRes, true, err
	}
	if retryRes.StatusCode != http.StatusUnauthorized {
		return retryRes, true, nil
	}
	_, stillNonce := extractResourceDPoPNonceChallenge(retryRes)
	return retryRes, stillNonce, nil
}

func doWithAuthRetry(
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
	res, err := executeAuthRequest(ts, token, "", buildReq, do)
	if err != nil || res.StatusCode != http.StatusUnauthorized || ts == nil {
		return res, token, err
	}
	res, done, err := retryResourceDPoPNonce(ts, token, res, buildReq, do)
	if err != nil || done {
		return res, token, err
	}
	if !ts.Invalidate(token) {
		return res, token, nil
	}
	drainAndCloseBody(res)

	refreshed, err := ts.Token(ctx)
	if err != nil {
		return nil, token, err
	}
	retryRes, err := executeAuthRequest(ts, refreshed, "", buildReq, do)
	return retryRes, refreshed, err
}
