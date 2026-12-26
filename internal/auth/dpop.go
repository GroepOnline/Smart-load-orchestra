package auth

import (
	"crypto"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/lestrrat-go/jwx/v4/jwk"
	"github.com/lestrrat-go/jwx/v4/jws"
	"github.com/lestrrat-go/jwx/v4/jwt"
)

const dpopJWTType = "dpop+jwt"

// NormalizeDPoPHTU normalizes rawURL to the RFC 9449 §4.2/§4.3 htu claim value
// (lowercased scheme and host with default ports stripped, empty path
// normalized to "/", and userinfo/query/fragment removed).
func NormalizeDPoPHTU(rawURL string) (string, error) {
	parsed, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil {
		return "", errors.New("auth: dpop htu requires a valid http(s) URL")
	}
	parsed.Scheme = strings.ToLower(parsed.Scheme)
	if parsed.Host == "" || (parsed.Scheme != "http" && parsed.Scheme != "https") {
		return "", errors.New("auth: dpop htu requires a valid http(s) URL")
	}
	parsed.Host = normalizeDPoPHost(parsed.Scheme, parsed.Host)
	if parsed.Path == "" {
		parsed.Path = "/"
	}
	parsed.User = nil
	parsed.RawQuery = ""
	parsed.Fragment = ""
	parsed.ForceQuery = false
	return parsed.String(), nil
}

func normalizeDPoPHost(scheme, rawHost string) string {
	u := url.URL{Host: rawHost}
	host := strings.ToLower(u.Hostname())
	port := u.Port()
	if (scheme == "https" && port == "443") || (scheme == "http" && port == "80") {
		port = ""
	}
	if port != "" {
		return net.JoinHostPort(host, port)
	}
	if strings.Contains(host, ":") {
		return "[" + host + "]"
	}
	return host
}

type lockedReader struct {
	mu sync.Mutex
	r  io.Reader
}

func (l *lockedReader) Read(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.r.Read(p)
}

func syncRandReader(r io.Reader) io.Reader {
	if r == nil || r == rand.Reader {
		return rand.Reader
	}
	return &lockedReader{r: r}
}

// AccessTokenHash computes the RFC 9449 §4.2 ath claim: base64url(SHA-256(token)).
func AccessTokenHash(accessToken string) string {
	sum := sha256.Sum256([]byte(accessToken))
	return base64.RawURLEncoding.EncodeToString(sum[:])
}

// JWKThumbprint computes the RFC 7638 SHA-256 JWK thumbprint for a supported
// EC P-256 or Ed25519 public key.
func JWKThumbprint(pub crypto.PublicKey) (string, error) {
	var canonical string
	switch k := pub.(type) {
	case *ecdsa.PublicKey:
		if k == nil || k.Curve != elliptic.P256() {
			return "", errors.New("auth: dpop EC key must use curve P-256")
		}
		uncompressed, err := k.Bytes()
		if err != nil {
			return "", fmt.Errorf("auth: encode dpop EC public key: %w", err)
		}
		if len(uncompressed) != 65 || uncompressed[0] != 0x04 {
			return "", errors.New("auth: invalid P-256 public key encoding")
		}
		xBuf := uncompressed[1:33]
		yBuf := uncompressed[33:65]
		raw, err := json.Marshal(struct {
			Crv string `json:"crv"`
			Kty string `json:"kty"`
			X   string `json:"x"`
			Y   string `json:"y"`
		}{
			Crv: "P-256",
			Kty: "EC",
			X:   base64.RawURLEncoding.EncodeToString(xBuf),
			Y:   base64.RawURLEncoding.EncodeToString(yBuf),
		})
		if err != nil {
			return "", err
		}
		canonical = string(raw)
	case ed25519.PublicKey:
		if len(k) != ed25519.PublicKeySize {
			return "", errors.New("auth: invalid Ed25519 public key")
		}
		raw, err := json.Marshal(struct {
			Crv string `json:"crv"`
			Kty string `json:"kty"`
			X   string `json:"x"`
		}{
			Crv: "Ed25519",
			Kty: "OKP",
			X:   base64.RawURLEncoding.EncodeToString(k),
		})
		if err != nil {
			return "", err
		}
		canonical = string(raw)
	default:
		return "", errors.New("auth: dpop requires an ES256 (P-256) or EdDSA (Ed25519) key")
	}
	sum := sha256.Sum256([]byte(canonical))
	return base64.RawURLEncoding.EncodeToString(sum[:]), nil
}

// SignDPoPProof creates an RFC 9449 DPoP proof JWT bound to method, rawURL,
// optional accessToken (ath), and optional server nonce.
func SignDPoPProof(signer crypto.Signer, method, rawURL, accessToken, nonce string, now time.Time, rng io.Reader) (string, error) {
	if signer == nil {
		return "", errors.New("auth: dpop signer is nil")
	}
	alg, err := assertionAlgorithm(signer)
	if err != nil {
		return "", err
	}
	htm := strings.ToUpper(strings.TrimSpace(method))
	if htm == "" {
		return "", errors.New("auth: dpop htm method is required")
	}
	htu, err := NormalizeDPoPHTU(rawURL)
	if err != nil {
		return "", err
	}
	if rng == nil {
		rng = rand.Reader
	}
	jti, err := randomJTI(rng)
	if err != nil {
		return "", err
	}
	pubJWK, err := jwk.Import[jwk.Key](signer.Public())
	if err != nil {
		return "", fmt.Errorf("auth: export dpop public jwk: %w", err)
	}
	if err := pubJWK.Set(jwk.AlgorithmKey, alg); err != nil {
		return "", fmt.Errorf("auth: set dpop jwk alg: %w", err)
	}
	builder := jwt.NewBuilder().
		JwtID(jti).
		IssuedAt(now.UTC()).
		Claim("htm", htm).
		Claim("htu", htu)
	if strings.TrimSpace(accessToken) != "" {
		builder = builder.Claim("ath", AccessTokenHash(accessToken))
	}
	if strings.TrimSpace(nonce) != "" {
		builder = builder.Claim("nonce", strings.TrimSpace(nonce))
	}
	tok, err := builder.Build()
	if err != nil {
		return "", fmt.Errorf("auth: build dpop proof claims: %w", err)
	}
	headers := jws.NewHeaders()
	if err := headers.Set(jws.TypeKey, dpopJWTType); err != nil {
		return "", fmt.Errorf("auth: set dpop typ header: %w", err)
	}
	if err := headers.Set(jws.JWKKey, pubJWK); err != nil {
		return "", fmt.Errorf("auth: set dpop jwk header: %w", err)
	}
	signed, err := jwt.Sign(tok, jwt.WithKey(alg, signer, jws.WithProtectedHeaders(headers)))
	if err != nil {
		return "", fmt.Errorf("auth: sign dpop proof: %w", err)
	}
	return string(signed), nil
}

func resolveDPoPSigner(explicit crypto.Signer, pemBytes []byte) (crypto.Signer, error) {
	if explicit == nil && len(pemBytes) == 0 {
		return nil, nil
	}
	return resolveAssertionSigner(explicit, pemBytes)
}

// TokenType returns the OAuth token_type of the most recently minted token
// ("DPoP" or "Bearer", defaulting to "Bearer").
func (s *OAuthTokenSource) TokenType() string {
	s.mu.Lock()
	tt := s.cachedTokenType
	s.mu.Unlock()
	if tt == "" {
		return "Bearer"
	}
	return tt
}

// DPoPThumbprint returns the RFC 7638 JWK thumbprint of the configured DPoP
// key, or an error when DPoP is not configured.
func (s *OAuthTokenSource) DPoPThumbprint() (string, error) {
	if s.dpopSigner == nil {
		return "", errors.New("auth: dpop key is not configured")
	}
	return JWKThumbprint(s.dpopSigner.Public())
}

// DPoPProof signs an RFC 9449 DPoP proof JWT for an outbound resource request.
func (s *OAuthTokenSource) DPoPProof(method, rawURL, accessToken, nonce string) (string, error) {
	if s.dpopSigner == nil {
		return "", errors.New("auth: dpop key is not configured")
	}
	return SignDPoPProof(s.dpopSigner, method, rawURL, accessToken, nonce, s.clock(), s.rng)
}

func (s *OAuthTokenSource) attachTokenDPoPHeader(req *http.Request, dpopNonce, assertion string) error {
	if s.dpopSigner == nil {
		return nil
	}
	proof, err := SignDPoPProof(s.dpopSigner, http.MethodPost, s.tokenURL, "", dpopNonce, s.clock(), s.rng)
	if err != nil {
		msg := s.redactExchange(err.Error(), assertion, "")
		if !strings.HasPrefix(msg, "auth: ") {
			msg = "auth: sign dpop proof: " + msg
		}
		return &redactedError{msg: msg, cause: err}
	}
	req.Header.Set("DPoP", proof)
	return nil
}

func (s *OAuthTokenSource) currentDPoPNonce() string {
	s.mu.Lock()
	nonce := s.dpopNonce
	s.mu.Unlock()
	return nonce
}

func (s *OAuthTokenSource) recordDPoPNonce(res *http.Response) string {
	if s.dpopSigner == nil || res == nil {
		return ""
	}
	nonce := strings.TrimSpace(res.Header.Get("DPoP-Nonce"))
	if nonce == "" {
		return ""
	}
	s.mu.Lock()
	s.dpopNonce = nonce
	s.mu.Unlock()
	return nonce
}

func extractDPoPNonceChallenge(res *http.Response, errCode string) (string, bool) {
	if errCode != "use_dpop_nonce" {
		return "", false
	}
	nextNonce := strings.TrimSpace(res.Header.Get("DPoP-Nonce"))
	if nextNonce == "" {
		return "", false
	}
	return nextNonce, true
}

type dpopRequestAuthorizer interface {
	TokenType() string
	DPoPProof(method, rawURL, accessToken, nonce string) (string, error)
}

func applyDPoPRequestAuth(ts TokenSource, req *http.Request, token string) error {
	if ts == nil || req == nil || req.URL == nil || token == "" {
		return nil
	}
	dpopTS, ok := ts.(dpopRequestAuthorizer)
	if !ok || !strings.EqualFold(dpopTS.TokenType(), "DPoP") {
		return nil
	}
	proof, err := dpopTS.DPoPProof(req.Method, req.URL.String(), token, "")
	if err != nil {
		return RedactError(ts, err, token)
	}
	req.Header.Set("Authorization", "DPoP "+token)
	req.Header.Set("DPoP", proof)
	return nil
}

func buildAuthRetryRequest(ts TokenSource, token string, buildReq func(token string) (*http.Request, error)) (*http.Request, error) {
	req, err := buildReq(token)
	if err != nil {
		return nil, err
	}
	if err := applyDPoPRequestAuth(ts, req, token); err != nil {
		return nil, err
	}
	return req, nil
}
