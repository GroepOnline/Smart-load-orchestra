package authgo

import (
	"context"
	"crypto"
	"crypto/ecdh"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"net/http"
	"net/netip"
	"net/url"
	"strings"
	"time"
)

// DPoPVerifierConfig configures server-side RFC 9449 DPoP proof verification.
type DPoPVerifierConfig struct {
	ClockSkew         time.Duration
	ReplayStore       ReplayStore
	PublicBaseURL     string
	TrustProxyHeaders bool
	TrustedProxyCIDRs []string
	Now               func() time.Time
}

// DPoPVerifier verifies RFC 9449 DPoP proofs (ES256 and EdDSA only) using only stdlib crypto.
type DPoPVerifier struct {
	cfg            DPoPVerifierConfig
	publicBase     *url.URL
	trustedProxies []netip.Prefix
}

// NewDPoPVerifier validates cfg and returns a DPoPVerifier.
func NewDPoPVerifier(cfg DPoPVerifierConfig) (*DPoPVerifier, error) {
	if cfg.ClockSkew <= 0 {
		cfg.ClockSkew = 60 * time.Second
	}
	trustedProxies, err := parseTrustedProxyCIDRs(cfg.TrustedProxyCIDRs, cfg.TrustProxyHeaders)
	if err != nil {
		return nil, err
	}
	var publicBase *url.URL
	if trimmed := strings.TrimSpace(cfg.PublicBaseURL); trimmed != "" {
		normalized, err := NormalizeHTU(trimmed)
		if err != nil {
			return nil, fmt.Errorf("authgo: invalid public base URL: %w", err)
		}
		parsed, err := url.Parse(normalized)
		if err != nil {
			return nil, fmt.Errorf("authgo: invalid public base URL: %w", err)
		}
		publicBase = parsed
	}
	if cfg.Now == nil {
		cfg.Now = time.Now //nolint:forbidigo // fallback default clock when caller omits cfg.Now
	}
	return &DPoPVerifier{
		cfg:            cfg,
		publicBase:     publicBase,
		trustedProxies: trustedProxies,
	}, nil
}

// VerifyProof validates a DPoP proof JWT against r, accessToken (ath), expectedJKT (cnf.jkt),
// and the configured ReplayStore.
func (v *DPoPVerifier) VerifyProof(r *http.Request, proof, accessToken, expectedJKT string) error {
	if v == nil || r == nil {
		return fmt.Errorf("%w: missing verifier or request", ErrInvalidDPoPProof)
	}
	parts := strings.Split(strings.TrimSpace(proof), ".")
	if len(parts) != 3 || parts[0] == "" || parts[1] == "" || parts[2] == "" {
		return fmt.Errorf("%w: proof must be a compact JWS", ErrInvalidDPoPProof)
	}
	alg, pubKey, err := parseDPoPHeader(parts[0])
	if err != nil {
		return err
	}
	sigBytes, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil {
		return fmt.Errorf("%w: invalid signature encoding", ErrInvalidDPoPProof)
	}
	if err := verifyDPoPSignature(alg, pubKey, parts[0]+"."+parts[1], sigBytes); err != nil {
		return err
	}
	thumbprint, err := JWKThumbprint(pubKey)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidDPoPProof, err)
	}
	jti, err := v.verifyProofClaims(r, parts[1], accessToken)
	if err != nil {
		return err
	}
	if expectedJKT != "" && subtle.ConstantTimeCompare([]byte(thumbprint), []byte(expectedJKT)) != 1 {
		return fmt.Errorf("%w: thumbprint mismatch", ErrDPoPBindingMismatch)
	}
	if v.cfg.ReplayStore == nil {
		return nil
	}
	return checkReplayOutcome(r.Context(), v.cfg.ReplayStore, jti, thumbprint, 2*v.cfg.ClockSkew+time.Second)
}

func checkReplayOutcome(ctx context.Context, store ReplayStore, jti, thumbprint string, ttl time.Duration) error {
	outcome, err := store.CheckAndRecord(ctx, jti, thumbprint, ttl)
	if errors.Is(err, ErrInvalidDPoPProof) {
		return err
	}
	switch outcome {
	case ReplayFresh:
		if err != nil {
			return fmt.Errorf("%w: %w", ErrDPoPReplayUnavailable, err)
		}
		return nil
	case ReplayDuplicate:
		return ErrDPoPProofReplayed
	case ReplayCapacityExceeded:
		return ErrDPoPReplayCapacityExceeded
	default:
		if err != nil {
			return fmt.Errorf("%w: %w", ErrDPoPReplayUnavailable, err)
		}
		return ErrDPoPReplayUnavailable
	}
}

func parseDPoPHeader(encodedHeader string) (string, crypto.PublicKey, error) {
	rawBytes, err := base64.RawURLEncoding.DecodeString(encodedHeader)
	if err != nil {
		return "", nil, fmt.Errorf("%w: malformed header encoding", ErrInvalidDPoPProof)
	}
	var hdr map[string]any
	if err := json.Unmarshal(rawBytes, &hdr); err != nil {
		return "", nil, fmt.Errorf("%w: malformed header JSON", ErrInvalidDPoPProof)
	}
	typ, _ := hdr["typ"].(string)
	if !strings.EqualFold(typ, dpopJWTType) {
		return "", nil, fmt.Errorf("%w: typ must be %s", ErrInvalidDPoPProof, dpopJWTType)
	}
	alg, _ := hdr["alg"].(string)
	if alg != "ES256" && alg != "EdDSA" {
		return "", nil, fmt.Errorf("%w: unsupported alg", ErrInvalidDPoPProof)
	}
	rawJWK, ok := hdr["jwk"].(map[string]any)
	if !ok || len(rawJWK) == 0 {
		return "", nil, fmt.Errorf("%w: missing embedded jwk", ErrInvalidDPoPProof)
	}
	for _, field := range forbiddenPrivateJWKFields {
		if _, has := rawJWK[field]; has {
			return "", nil, fmt.Errorf("%w: embedded jwk contains forbidden private field", ErrInvalidDPoPProof)
		}
	}
	if jwkAlg, ok := rawJWK["alg"].(string); ok && jwkAlg != "" && jwkAlg != alg {
		return "", nil, fmt.Errorf("%w: jwk alg mismatch", ErrInvalidDPoPProof)
	}
	pubKey, err := parsePublicJWK(alg, rawJWK)
	if err != nil {
		return "", nil, err
	}
	return alg, pubKey, nil
}

func parsePublicJWK(alg string, raw map[string]any) (crypto.PublicKey, error) {
	switch alg {
	case "ES256":
		return parseECPublicJWK(raw)
	case "EdDSA":
		return parseEd25519PublicJWK(raw)
	default:
		return nil, fmt.Errorf("%w: unsupported alg", ErrInvalidDPoPProof)
	}
}

func parseECPublicJWK(raw map[string]any) (crypto.PublicKey, error) {
	kty, _ := raw["kty"].(string)
	crv, _ := raw["crv"].(string)
	xStr, _ := raw["x"].(string)
	yStr, _ := raw["y"].(string)
	if kty != "EC" || crv != "P-256" || xStr == "" || yStr == "" {
		return nil, fmt.Errorf("%w: ES256 requires EC P-256 jwk", ErrInvalidDPoPProof)
	}
	xb, err := base64.RawURLEncoding.DecodeString(xStr)
	if err != nil || len(xb) != 32 {
		return nil, fmt.Errorf("%w: invalid EC x coordinate", ErrInvalidDPoPProof)
	}
	yb, err := base64.RawURLEncoding.DecodeString(yStr)
	if err != nil || len(yb) != 32 {
		return nil, fmt.Errorf("%w: invalid EC y coordinate", ErrInvalidDPoPProof)
	}
	uncompressed := make([]byte, 1+32+32)
	uncompressed[0] = 0x04
	copy(uncompressed[1:33], xb)
	copy(uncompressed[33:65], yb)
	if _, err := ecdh.P256().NewPublicKey(uncompressed); err != nil {
		return nil, fmt.Errorf("%w: EC point not on P-256", ErrInvalidDPoPProof)
	}
	x := new(big.Int).SetBytes(xb)
	y := new(big.Int).SetBytes(yb)
	return &ecdsa.PublicKey{Curve: elliptic.P256(), X: x, Y: y}, nil
}

func parseEd25519PublicJWK(raw map[string]any) (crypto.PublicKey, error) {
	kty, _ := raw["kty"].(string)
	crv, _ := raw["crv"].(string)
	xStr, _ := raw["x"].(string)
	if kty != "OKP" || crv != "Ed25519" || xStr == "" {
		return nil, fmt.Errorf("%w: EdDSA requires OKP Ed25519 jwk", ErrInvalidDPoPProof)
	}
	xb, err := base64.RawURLEncoding.DecodeString(xStr)
	if err != nil || len(xb) != ed25519.PublicKeySize {
		return nil, fmt.Errorf("%w: invalid Ed25519 public key", ErrInvalidDPoPProof)
	}
	return ed25519.PublicKey(xb), nil
}

func verifyDPoPSignature(alg string, pub crypto.PublicKey, signingInput string, sig []byte) error {
	switch alg {
	case "ES256":
		ecPub, ok := pub.(*ecdsa.PublicKey)
		if !ok || len(sig) != 64 {
			return fmt.Errorf("%w: invalid ES256 signature", ErrInvalidDPoPProof)
		}
		sum := sha256.Sum256([]byte(signingInput))
		r := new(big.Int).SetBytes(sig[:32])
		s := new(big.Int).SetBytes(sig[32:])
		if !ecdsa.Verify(ecPub, sum[:], r, s) {
			return fmt.Errorf("%w: ES256 signature verification failed", ErrInvalidDPoPProof)
		}
		return nil
	case "EdDSA":
		edPub, ok := pub.(ed25519.PublicKey)
		if !ok || len(sig) != ed25519.SignatureSize {
			return fmt.Errorf("%w: invalid EdDSA signature", ErrInvalidDPoPProof)
		}
		if !ed25519.Verify(edPub, []byte(signingInput), sig) {
			return fmt.Errorf("%w: EdDSA signature verification failed", ErrInvalidDPoPProof)
		}
		return nil
	default:
		return fmt.Errorf("%w: unsupported alg", ErrInvalidDPoPProof)
	}
}

func (v *DPoPVerifier) verifyProofClaims(r *http.Request, encodedClaims, accessToken string) (string, error) {
	rawBytes, err := base64.RawURLEncoding.DecodeString(encodedClaims)
	if err != nil {
		return "", fmt.Errorf("%w: malformed claims encoding", ErrInvalidDPoPProof)
	}
	var claims struct {
		JTI string `json:"jti"`
		HTM string `json:"htm"`
		HTU string `json:"htu"`
		IAT *int64 `json:"iat"`
		ATH string `json:"ath"`
	}
	if err := json.Unmarshal(rawBytes, &claims); err != nil {
		return "", fmt.Errorf("%w: malformed claims JSON", ErrInvalidDPoPProof)
	}
	if strings.TrimSpace(claims.JTI) == "" {
		return "", fmt.Errorf("%w: missing jti", ErrInvalidDPoPProof)
	}
	if claims.IAT == nil {
		return "", fmt.Errorf("%w: missing iat", ErrInvalidDPoPProof)
	}
	now := v.cfg.Now()
	iat := time.Unix(*claims.IAT, 0)
	if iat.Before(now.Add(-v.cfg.ClockSkew)) || iat.After(now.Add(v.cfg.ClockSkew)) {
		return "", fmt.Errorf("%w: iat outside allowed clock skew", ErrInvalidDPoPProof)
	}
	if !strings.EqualFold(strings.TrimSpace(claims.HTM), r.Method) {
		return "", fmt.Errorf("%w: htm mismatch", ErrInvalidDPoPProof)
	}
	if strings.TrimSpace(claims.HTU) == "" || strings.ContainsAny(claims.HTU, "?#") {
		return "", fmt.Errorf("%w: invalid htu", ErrInvalidDPoPProof)
	}
	proofHTU, err := NormalizeHTU(claims.HTU)
	if err != nil {
		return "", fmt.Errorf("%w: invalid htu", ErrInvalidDPoPProof)
	}
	expectedHTU, err := v.canonicalRequestHTU(r)
	if err != nil {
		return "", fmt.Errorf("%w: %w", ErrInvalidDPoPProof, err)
	}
	if proofHTU != expectedHTU {
		return "", fmt.Errorf("%w: htu mismatch", ErrInvalidDPoPProof)
	}
	if claims.ATH == "" {
		return "", fmt.Errorf("%w: missing ath", ErrInvalidDPoPProof)
	}
	expectedATH := AccessTokenHash(accessToken)
	if subtle.ConstantTimeCompare([]byte(claims.ATH), []byte(expectedATH)) != 1 {
		return "", fmt.Errorf("%w: ath mismatch", ErrInvalidDPoPProof)
	}
	return claims.JTI, nil
}

func (v *DPoPVerifier) canonicalRequestHTU(r *http.Request) (string, error) {
	reqPath := "/"
	if r.URL != nil && r.URL.Path != "" {
		reqPath = r.URL.Path
	}
	if v.publicBase != nil {
		return canonicalPublicBaseHTU(v.publicBase, reqPath)
	}
	scheme, host := resolveRequestSchemeAndHost(r, v.cfg.TrustProxyHeaders, v.trustedProxies)
	if host == "" {
		return "", errors.New("request host is empty")
	}
	return NormalizeHTU(scheme + "://" + host + reqPath)
}

func canonicalPublicBaseHTU(base *url.URL, reqPath string) (string, error) {
	path := reqPath
	basePath := strings.TrimRight(base.Path, "/")
	if basePath != "" && path != basePath && !strings.HasPrefix(path, basePath+"/") {
		if !strings.HasPrefix(path, "/") {
			path = "/" + path
		}
		path = basePath + path
	}
	return NormalizeHTU(base.Scheme + "://" + base.Host + path)
}

func resolveRequestSchemeAndHost(r *http.Request, trustProxy bool, trustedProxies []netip.Prefix) (string, string) {
	trusted := trustProxy && isTrustedProxyRemoteAddr(r.RemoteAddr, trustedProxies)

	scheme := "http"
	if r.TLS != nil {
		scheme = "https"
	} else {
		if r.URL != nil && (strings.EqualFold(r.URL.Scheme, "http") || strings.EqualFold(r.URL.Scheme, "https")) {
			scheme = strings.ToLower(r.URL.Scheme)
		}
		if trusted {
			if tok, ok := rightmostHeaderToken(r.Header.Values("X-Forwarded-Proto")); ok {
				switch strings.ToLower(tok) {
				case "http", "https":
					scheme = strings.ToLower(tok)
				}
			}
		}
	}

	if trusted {
		if tok, ok := rightmostHeaderToken(r.Header.Values("X-Forwarded-Host")); ok {
			if normalized, valid := normalizeForwardedHost(scheme, tok); valid {
				return scheme, normalized
			}
		}
	}

	host := strings.TrimSpace(r.Host)
	if host == "" && r.URL != nil {
		host = strings.TrimSpace(r.URL.Host)
	}
	return scheme, host
}
