package auth

import (
	"crypto"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/GroepOnline/Smart-load-orchestra/internal/clock"
	"net/http"
	"net/netip"
	"net/url"
	"strings"
	"time"

	"github.com/lestrrat-go/jwx/v4/jwa"
	"github.com/lestrrat-go/jwx/v4/jwk"
	"github.com/lestrrat-go/jwx/v4/jws"
	"github.com/lestrrat-go/jwx/v4/jwt"

	pkgauth "github.com/GroepOnline/Smart-load-orchestra/pkg/auth"
)

// DPoPVerifierConfig configures server-side RFC 9449 DPoP proof verification.
type DPoPVerifierConfig struct {
	// ClockSkew bounds how far a proof's iat claim may deviate from Now
	// (Class-C policy, required > 0).
	ClockSkew time.Duration
	// ReplayStore optionally tracks seen (jti, thumbprint) tuples to block
	// proof replays within the configured replay TTL.
	ReplayStore DPoPReplayStore
	// ReplayMetrics optionally records replay rejections, capacity rejections,
	// and store errors for Prometheus exposition.
	ReplayMetrics *DPoPReplayMetrics
	// Plane identifies the server plane label used when recording ReplayMetrics.
	Plane string
	// PublicBaseURL, when non-empty, supplies the canonical scheme, host, and
	// optional base path prefix used to normalize expected htu values behind a
	// reverse proxy.
	PublicBaseURL string
	// TrustProxyHeaders, when true and PublicBaseURL is empty, uses
	// X-Forwarded-Proto and X-Forwarded-Host from trusted reverse proxies to
	// reconstruct the external URL for htu validation.
	TrustProxyHeaders bool
	// TrustedProxyCIDRs restricts which direct peer IP addresses/CIDRs may
	// supply forwarded proxy headers when TrustProxyHeaders is true. Empty
	// defaults fail-closed to loopback (127.0.0.1/32 and ::1/128).
	TrustedProxyCIDRs []string
	// Now returns the current time; nil uses clock.Now.
	Now func() time.Time
}

// DPoPVerifier verifies RFC 9449 DPoP proof JWTs (ES256 and EdDSA only) and
// enforces cnf.jkt key-binding and replay protection.
type DPoPVerifier struct {
	cfg            DPoPVerifierConfig
	publicBase     *url.URL
	trustedProxies []netip.Prefix
}

// NewDPoPVerifier validates cfg and returns a DPoPVerifier.
func NewDPoPVerifier(cfg DPoPVerifierConfig) (*DPoPVerifier, error) {
	if cfg.ClockSkew <= 0 {
		return nil, fmt.Errorf("auth: DPoP clock skew must be positive (Class-C policy)")
	}
	trustedProxies, err := parseTrustedProxyCIDRs(cfg.TrustedProxyCIDRs, cfg.TrustProxyHeaders)
	if err != nil {
		return nil, err
	}
	var publicBase *url.URL
	if trimmed := strings.TrimSpace(cfg.PublicBaseURL); trimmed != "" {
		normalized, err := pkgauth.NormalizeDPoPHTU(trimmed)
		if err != nil {
			return nil, fmt.Errorf("auth: invalid DPoP public base URL: %w", err)
		}
		parsed, err := url.Parse(normalized)
		if err != nil {
			return nil, fmt.Errorf("auth: invalid DPoP public base URL: %w", err)
		}
		publicBase = parsed
	}
	if cfg.Now == nil {
		cfg.Now = clock.Now
	}
	return &DPoPVerifier{
		cfg:            cfg,
		publicBase:     publicBase,
		trustedProxies: trustedProxies,
	}, nil
}

// VerifyProof validates an RFC 9449 DPoP proof JWT against request r,
// accessToken (ath), and expectedJKT (cnf.jkt).
func (v *DPoPVerifier) VerifyProof(r *http.Request, proof, accessToken, expectedJKT string) error {
	if v == nil || r == nil {
		return fmt.Errorf("%w: missing verifier or request", ErrInvalidDPoPProof)
	}
	if err := inspectRawDPoPProtectedHeader(proof); err != nil {
		return err
	}
	alg, pubKey, err := extractDPoPHeaderKey(proof)
	if err != nil {
		return err
	}
	tok, err := jwt.ParseString(proof, jwt.WithKey(alg, pubKey), jwt.WithValidate(false))
	if err != nil {
		return fmt.Errorf("%w: signature verification failed", ErrInvalidDPoPProof)
	}
	thumbprint, err := pkgauth.JWKThumbprint(pubKey)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidDPoPProof, err)
	}
	jti, err := v.verifyProofClaims(r, tok, accessToken)
	if err != nil {
		return err
	}
	if expectedJKT != "" && subtle.ConstantTimeCompare([]byte(thumbprint), []byte(expectedJKT)) != 1 {
		return fmt.Errorf("%w: proof thumbprint does not match cnf.jkt", ErrDPoPBindingMismatch)
	}
	return v.checkReplay(r, jti, thumbprint)
}

func (v *DPoPVerifier) checkReplay(r *http.Request, jti, thumbprint string) error {
	if v.cfg.ReplayStore == nil {
		return nil
	}
	outcome, err := v.cfg.ReplayStore.CheckAndRecord(r.Context(), jti, thumbprint)
	if errors.Is(err, ErrInvalidDPoPProof) {
		return err
	}
	switch outcome {
	case DPoPReplayFresh:
		if err != nil {
			v.cfg.ReplayMetrics.RecordStoreError(v.cfg.Plane)
			return fmt.Errorf("%w: %w", ErrDPoPReplayUnavailable, err)
		}
		return nil
	case DPoPReplayDuplicate:
		v.cfg.ReplayMetrics.RecordReplayRejection(v.cfg.Plane)
		return fmt.Errorf("%w: duplicate jti", ErrDPoPProofReplayed)
	case DPoPReplayCapacityExceeded:
		v.cfg.ReplayMetrics.RecordCapacityRejection(v.cfg.Plane)
		return fmt.Errorf("%w: replay store at capacity", ErrDPoPReplayCapacityExceeded)
	case DPoPReplayUnavailable:
		v.cfg.ReplayMetrics.RecordStoreError(v.cfg.Plane)
		if err != nil {
			return fmt.Errorf("%w: %w", ErrDPoPReplayUnavailable, err)
		}
		return ErrDPoPReplayUnavailable
	default:
		v.cfg.ReplayMetrics.RecordStoreError(v.cfg.Plane)
		return fmt.Errorf("%w: unknown replay store outcome", ErrDPoPReplayUnavailable)
	}
}

var forbiddenDPoPPrivateJWKFields = []string{"d", "p", "q", "dp", "dq", "qi", "oth", "k"}

func inspectRawDPoPProtectedHeader(proof string) error {
	parts := strings.Split(proof, ".")
	if len(parts) != 3 || parts[0] == "" || parts[1] == "" || parts[2] == "" {
		return fmt.Errorf("%w: proof must be a compact JWS", ErrInvalidDPoPProof)
	}
	hdrBytes, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		return fmt.Errorf("%w: malformed protected header encoding", ErrInvalidDPoPProof)
	}
	var rawHdr map[string]any
	if err := json.Unmarshal(hdrBytes, &rawHdr); err != nil {
		return fmt.Errorf("%w: malformed protected header JSON", ErrInvalidDPoPProof)
	}
	rawJWK, ok := rawHdr["jwk"].(map[string]any)
	if !ok || len(rawJWK) == 0 {
		return fmt.Errorf("%w: missing embedded public jwk", ErrInvalidDPoPProof)
	}
	for _, field := range forbiddenDPoPPrivateJWKFields {
		if _, hasPrivate := rawJWK[field]; hasPrivate {
			return fmt.Errorf("%w: embedded jwk must not contain private key field %q", ErrInvalidDPoPProof, field)
		}
	}
	return nil
}

func extractDPoPHeaderKey(proof string) (jwa.SignatureAlgorithm, crypto.PublicKey, error) {
	msg, err := jws.ParseString(proof)
	if err != nil {
		return jwa.EmptySignatureAlgorithm(), nil, fmt.Errorf("%w: parse JWS: %w", ErrInvalidDPoPProof, err)
	}
	sigs := msg.Signatures()
	if len(sigs) != 1 {
		return jwa.EmptySignatureAlgorithm(), nil, fmt.Errorf("%w: expected single JWS signature", ErrInvalidDPoPProof)
	}
	hdr := sigs[0].ProtectedHeaders()
	typ, hasTyp := hdr.Type()
	if !hasTyp || !strings.EqualFold(typ, dpopJWTType) {
		return jwa.EmptySignatureAlgorithm(), nil, fmt.Errorf("%w: typ must be %s", ErrInvalidDPoPProof, dpopJWTType)
	}
	alg, hasAlg := hdr.Algorithm()
	if !hasAlg || !isAllowedDPoPAlg(alg) {
		return jwa.EmptySignatureAlgorithm(), nil, fmt.Errorf("%w: unsupported DPoP alg", ErrInvalidDPoPProof)
	}
	pubJWK, hasJWK := hdr.JWK()
	if !hasJWK || pubJWK == nil {
		return jwa.EmptySignatureAlgorithm(), nil, fmt.Errorf("%w: missing embedded jwk", ErrInvalidDPoPProof)
	}
	if jwkAlg, hasJWKAlg := pubJWK.Algorithm(); hasJWKAlg && jwkAlg.String() != alg.String() {
		return jwa.EmptySignatureAlgorithm(), nil, fmt.Errorf("%w: jwk alg does not match header alg", ErrInvalidDPoPProof)
	}
	pubKey, err := exportDPoPPublicKey(alg, pubJWK)
	if err != nil {
		return jwa.EmptySignatureAlgorithm(), nil, err
	}
	return alg, pubKey, nil
}

func isAllowedDPoPAlg(alg jwa.SignatureAlgorithm) bool {
	return alg == jwa.ES256() || alg == jwa.EdDSA()
}

func exportDPoPPublicKey(alg jwa.SignatureAlgorithm, key jwk.Key) (crypto.PublicKey, error) {
	raw, err := jwk.Export[any](key)
	if err != nil {
		return nil, fmt.Errorf("%w: export embedded jwk: %w", ErrInvalidDPoPProof, err)
	}
	switch alg {
	case jwa.ES256():
		ecPub, ok := raw.(*ecdsa.PublicKey)
		if !ok || ecPub == nil || ecPub.Curve != elliptic.P256() {
			return nil, fmt.Errorf("%w: ES256 requires a P-256 EC public key", ErrInvalidDPoPProof)
		}
		return ecPub, nil
	case jwa.EdDSA():
		edPub, ok := raw.(ed25519.PublicKey)
		if !ok || len(edPub) != ed25519.PublicKeySize {
			return nil, fmt.Errorf("%w: EdDSA requires an Ed25519 public key", ErrInvalidDPoPProof)
		}
		return edPub, nil
	default:
		return nil, fmt.Errorf("%w: unsupported DPoP alg", ErrInvalidDPoPProof)
	}
}

func (v *DPoPVerifier) verifyProofClaims(r *http.Request, tok jwt.Token, accessToken string) (string, error) {
	jti, hasJTI := tok.JwtID()
	if !hasJTI || strings.TrimSpace(jti) == "" {
		return "", fmt.Errorf("%w: missing jti claim", ErrInvalidDPoPProof)
	}
	iat, hasIAT := tok.IssuedAt()
	if !hasIAT {
		return "", fmt.Errorf("%w: missing iat claim", ErrInvalidDPoPProof)
	}
	now := v.cfg.Now()
	if iat.Before(now.Add(-v.cfg.ClockSkew)) || iat.After(now.Add(v.cfg.ClockSkew)) {
		return "", fmt.Errorf("%w: iat outside allowed clock skew window", ErrInvalidDPoPProof)
	}
	if err := verifyDPoPMethodAndURL(v, r, tok); err != nil {
		return "", err
	}
	ath, ok := stringClaim(tok, "ath")
	if !ok || ath == "" {
		return "", fmt.Errorf("%w: missing ath claim", ErrInvalidDPoPProof)
	}
	expectedATH := pkgauth.AccessTokenHash(accessToken)
	if subtle.ConstantTimeCompare([]byte(ath), []byte(expectedATH)) != 1 {
		return "", fmt.Errorf("%w: ath does not match access token", ErrInvalidDPoPProof)
	}
	return jti, nil
}

func verifyDPoPMethodAndURL(v *DPoPVerifier, r *http.Request, tok jwt.Token) error {
	htm, ok := stringClaim(tok, "htm")
	if !ok || !strings.EqualFold(strings.TrimSpace(htm), r.Method) {
		return fmt.Errorf("%w: htm does not match request method", ErrInvalidDPoPProof)
	}
	rawHTU, ok := stringClaim(tok, "htu")
	if !ok || strings.TrimSpace(rawHTU) == "" || strings.ContainsAny(rawHTU, "?#") {
		return fmt.Errorf("%w: invalid htu claim", ErrInvalidDPoPProof)
	}
	proofHTU, err := pkgauth.NormalizeDPoPHTU(rawHTU)
	if err != nil {
		return fmt.Errorf("%w: invalid htu claim", ErrInvalidDPoPProof)
	}
	expectedHTU, err := v.canonicalRequestHTU(r)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidDPoPProof, err)
	}
	if proofHTU != expectedHTU {
		return fmt.Errorf("%w: htu does not match request URL", ErrInvalidDPoPProof)
	}
	return nil
}

func stringClaim(tok jwt.Token, name string) (string, bool) {
	raw, ok := tok.Field(name)
	if !ok {
		return "", false
	}
	s, ok := raw.(string)
	return s, ok
}

func (v *DPoPVerifier) canonicalRequestHTU(r *http.Request) (string, error) {
	reqPath := "/"
	if r.URL != nil && r.URL.Path != "" {
		reqPath = r.URL.Path
	}
	if v.publicBase != nil {
		return normalizeWithPublicBase(v.publicBase, reqPath)
	}
	scheme, host := resolveRequestSchemeAndHost(r, v.cfg.TrustProxyHeaders, v.trustedProxies)
	if host == "" {
		return "", fmt.Errorf("request host is empty")
	}
	return pkgauth.NormalizeDPoPHTU(scheme + "://" + host + reqPath)
}

func normalizeWithPublicBase(base *url.URL, reqPath string) (string, error) {
	path := reqPath
	basePath := strings.TrimRight(base.Path, "/")
	if basePath != "" && path != basePath && !strings.HasPrefix(path, basePath+"/") {
		if !strings.HasPrefix(path, "/") {
			path = "/" + path
		}
		path = basePath + path
	}
	return pkgauth.NormalizeDPoPHTU(base.Scheme + "://" + base.Host + path)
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
