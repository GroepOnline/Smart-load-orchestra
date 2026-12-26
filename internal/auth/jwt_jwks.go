package auth

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/lestrrat-go/jwx/v4/jwa"
	"github.com/lestrrat-go/jwx/v4/jwk"
	"github.com/lestrrat-go/jwx/v4/jws"
)

// KeySetSource retrieves the current JWK verification set. Implementations
// must be safe for concurrent use.
type KeySetSource interface {
	Fetch(ctx context.Context) (jwk.Set, error)
}

// KeySetSourceFunc adapts a function to KeySetSource.
type KeySetSourceFunc func(ctx context.Context) (jwk.Set, error)

// Fetch implements KeySetSource.
func (f KeySetSourceFunc) Fetch(ctx context.Context) (jwk.Set, error) {
	return f(ctx)
}

// HTTPJWKSSource fetches a JWKS document over HTTP(S).
type HTTPJWKSSource struct {
	// URL is the JWKS document endpoint (Class-B bootstrap config).
	URL string
	// Client is the instrumented HTTP client.
	Client Doer
	// Timeout bounds one JWKS fetch call (Class-C policy, required > 0).
	Timeout time.Duration
	// MaxDocumentBytes caps the JWKS response body (Class-C policy, required > 0).
	MaxDocumentBytes int64
	// MaxKeys caps the number of keys parsed from the document (Class-C policy, required > 0).
	MaxKeys int
}

// NewHTTPJWKSSource validates the source configuration.
func NewHTTPJWKSSource(cfg HTTPJWKSSource) (*HTTPJWKSSource, error) {
	if cfg.URL == "" {
		return nil, fmt.Errorf("auth: JWKS URL is required")
	}
	if cfg.Client == nil {
		return nil, fmt.Errorf("auth: JWKS HTTP client is required")
	}
	if cfg.Timeout <= 0 {
		return nil, fmt.Errorf("auth: JWKS timeout must be positive (Class-C policy)")
	}
	if cfg.MaxDocumentBytes <= 0 || cfg.MaxKeys <= 0 {
		return nil, fmt.Errorf("auth: JWKS document and key limits must be positive (Class-C policy)")
	}
	src := cfg
	return &src, nil
}

// Fetch downloads, parses, and filters the JWKS document to asymmetric keys
// with allowlisted signing algorithms.
func (s *HTTPJWKSSource) Fetch(ctx context.Context) (jwk.Set, error) {
	ctx, cancel := context.WithTimeout(ctx, s.Timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.URL, nil)
	if err != nil {
		return nil, err
	}
	res, err := s.Client.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = res.Body.Close() }()
	if res.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("auth: JWKS endpoint answered %s", res.Status)
	}
	body, err := io.ReadAll(io.LimitReader(res.Body, s.MaxDocumentBytes+1))
	if err != nil {
		return nil, err
	}
	if int64(len(body)) > s.MaxDocumentBytes {
		return nil, fmt.Errorf("auth: JWKS document exceeds configured byte limit")
	}
	parsed, err := jwk.Parse(body, jwk.WithMaxKeys(s.MaxKeys))
	if err != nil {
		return nil, err
	}
	return filterAsymmetricKeys(parsed, defaultAllowedAlgorithms())
}

func isAsymmetricAllowedAlg(alg string) bool {
	switch alg {
	case jwa.EdDSA().String(),
		jwa.ES256().String(), jwa.ES384().String(), jwa.ES512().String(),
		jwa.RS256().String(), jwa.RS384().String(), jwa.RS512().String(),
		jwa.PS256().String(), jwa.PS384().String(), jwa.PS512().String():
		return true
	default:
		return false
	}
}

func defaultAllowedAlgorithms() map[string]struct{} {
	return map[string]struct{}{
		jwa.EdDSA().String(): {},
		jwa.ES256().String(): {},
		jwa.ES384().String(): {},
		jwa.ES512().String(): {},
		jwa.RS256().String(): {},
		jwa.RS384().String(): {},
		jwa.RS512().String(): {},
		jwa.PS256().String(): {},
		jwa.PS384().String(): {},
		jwa.PS512().String(): {},
	}
}

func filterAsymmetricKeys(raw jwk.Set, allowed map[string]struct{}) (jwk.Set, error) {
	if raw == nil {
		return nil, fmt.Errorf("auth: JWKS source returned nil key set")
	}
	filtered := jwk.NewSet()
	for _, key := range raw.All() {
		if jwk.IsUnsupportedKey(key) {
			continue
		}
		if key.KeyType() == jwa.OctetSeq() {
			continue
		}
		if _, isSym := key.(jwk.SymmetricKey); isSym {
			continue
		}
		if alg, hasAlg := key.Algorithm(); hasAlg {
			if _, ok := allowed[alg.String()]; !ok {
				continue
			}
		}
		if err := filtered.AddKey(key); err != nil {
			return nil, err
		}
	}
	return filtered, nil
}

// peekProtectedHeader extracts the JWS protected algorithm and key ID without
// trusting any token content. Multi-signature and headerless tokens are rejected.
func peekProtectedHeader(raw string) (jwa.SignatureAlgorithm, string, error) {
	msg, err := jws.ParseString(raw)
	if err != nil {
		return jwa.EmptySignatureAlgorithm(), "", err
	}
	sigs := msg.Signatures()
	if len(sigs) != 1 {
		return jwa.EmptySignatureAlgorithm(), "", fmt.Errorf("expected single JWS signature")
	}
	hdr := sigs[0].ProtectedHeaders()
	alg, hasAlg := hdr.Algorithm()
	if !hasAlg {
		return jwa.EmptySignatureAlgorithm(), "", fmt.Errorf("missing JWS alg header")
	}
	kid, _ := hdr.KeyID()
	return alg, kid, nil
}
