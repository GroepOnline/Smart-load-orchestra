package authgo

import (
	"crypto"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"net/http"
	"net/url"
	"strings"
	"time"
)

const (
	// AuthSchemeBearer is the RFC 6750 Bearer authorization scheme.
	AuthSchemeBearer = "Bearer"
	// AuthSchemeDPoP is the RFC 9449 DPoP authorization scheme.
	AuthSchemeDPoP = "DPoP"

	dpopJWTType = "dpop+jwt"
)

var (
	ErrMissingAuthHeader          = errors.New("authgo: missing authorization header")
	ErrMalformedAuthHeader        = errors.New("authgo: malformed authorization header")
	ErrMissingDPoPProof           = errors.New("authgo: missing DPoP proof header")
	ErrDuplicateDPoPProof         = errors.New("authgo: duplicate DPoP proof header")
	ErrInvalidDPoPProof           = errors.New("authgo: invalid DPoP proof")
	ErrDPoPBindingMismatch        = errors.New("authgo: DPoP key thumbprint does not match cnf.jkt")
	ErrDPoPProofReplayed          = errors.New("authgo: DPoP proof jti replayed")
	ErrDPoPReplayCapacityExceeded = errors.New("authgo: DPoP replay store capacity exceeded")
	ErrDPoPReplayUnavailable      = errors.New("authgo: DPoP replay store unavailable")
	ErrDPoPRequired               = errors.New("authgo: DPoP-bound token requires Authorization: DPoP")
	ErrDPoPUnboundToken           = errors.New("authgo: unbound token cannot be used with Authorization: DPoP")
)

var forbiddenPrivateJWKFields = []string{"d", "p", "q", "dp", "dq", "qi", "oth", "k"}

// AuthCredential holds a parsed Authorization header and optional DPoP proof header.
type AuthCredential struct {
	Scheme    string
	Token     string
	DPoPProof string
}

// ExtractAuthCredential parses RFC 6750 Bearer or RFC 9449 DPoP credentials from r.
func ExtractAuthCredential(r *http.Request) (AuthCredential, error) {
	if r == nil {
		return AuthCredential{}, ErrMissingAuthHeader
	}
	authValues := r.Header.Values("Authorization")
	if len(authValues) == 0 || (len(authValues) == 1 && strings.TrimSpace(authValues[0]) == "") {
		return AuthCredential{}, ErrMissingAuthHeader
	}
	if len(authValues) > 1 {
		return AuthCredential{}, ErrMalformedAuthHeader
	}
	trimmed := strings.TrimSpace(authValues[0])
	sep := strings.IndexAny(trimmed, " \t")
	if sep <= 0 {
		return AuthCredential{}, ErrMalformedAuthHeader
	}
	scheme := trimmed[:sep]
	token := strings.TrimSpace(trimmed[sep+1:])
	if token == "" || strings.ContainsAny(token, " \t\r\n") {
		return AuthCredential{}, ErrMalformedAuthHeader
	}
	dpopValues := r.Header.Values("DPoP")
	if len(dpopValues) > 1 {
		return AuthCredential{}, ErrDuplicateDPoPProof
	}
	switch {
	case strings.EqualFold(scheme, AuthSchemeBearer):
		return AuthCredential{Scheme: AuthSchemeBearer, Token: token}, nil
	case strings.EqualFold(scheme, AuthSchemeDPoP):
		if len(dpopValues) == 0 {
			return AuthCredential{}, ErrMissingDPoPProof
		}
		proof := strings.TrimSpace(dpopValues[0])
		if proof == "" {
			return AuthCredential{}, ErrMissingDPoPProof
		}
		if strings.ContainsAny(proof, " \t\r\n,") {
			return AuthCredential{}, ErrInvalidDPoPProof
		}
		return AuthCredential{Scheme: AuthSchemeDPoP, Token: token, DPoPProof: proof}, nil
	default:
		return AuthCredential{}, ErrMalformedAuthHeader
	}
}

// EnforceSchemeParity rejects DPoP-bound tokens presented as Bearer and unbound
// tokens presented as DPoP.
func EnforceSchemeParity(scheme, confirmationJKT string) error {
	bound := confirmationJKT != ""
	if strings.EqualFold(scheme, AuthSchemeBearer) && bound {
		return ErrDPoPRequired
	}
	if strings.EqualFold(scheme, AuthSchemeDPoP) && !bound {
		return ErrDPoPUnboundToken
	}
	return nil
}

// AccessTokenHash computes the RFC 9449 `ath` claim (base64url(SHA-256(token))).
func AccessTokenHash(accessToken string) string {
	sum := sha256.Sum256([]byte(accessToken))
	return base64.RawURLEncoding.EncodeToString(sum[:])
}

// NormalizeHTU strips query and fragment components and normalizes scheme/host per RFC 9449.
func NormalizeHTU(rawURL string) (string, error) {
	parsed, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil {
		return "", fmt.Errorf("invalid URL: %w", err)
	}
	scheme := strings.ToLower(parsed.Scheme)
	if scheme != "http" && scheme != "https" {
		return "", fmt.Errorf("unsupported htu scheme %q", parsed.Scheme)
	}
	if parsed.Host == "" {
		return "", errors.New("htu host is empty")
	}
	host := strings.ToLower(parsed.Host)
	if (scheme == "http" && strings.HasSuffix(host, ":80")) ||
		(scheme == "https" && strings.HasSuffix(host, ":443")) {
		host = host[:strings.LastIndex(host, ":")]
	}
	path := parsed.EscapedPath()
	if path == "" {
		path = "/"
	}
	return scheme + "://" + host + path, nil
}

// JWKThumbprint computes the RFC 7638 SHA-256 JWK thumbprint for a P-256 ECDSA
// or Ed25519 public key.
func JWKThumbprint(pub crypto.PublicKey) (string, error) {
	var canonical string
	switch k := pub.(type) {
	case *ecdsa.PublicKey:
		if k == nil || k.Curve != elliptic.P256() || k.X == nil || k.Y == nil {
			return "", errors.New("ES256 thumbprint requires P-256 ECDSA public key")
		}
		x := base64.RawURLEncoding.EncodeToString(k.X.FillBytes(make([]byte, 32)))
		y := base64.RawURLEncoding.EncodeToString(k.Y.FillBytes(make([]byte, 32)))
		canonical = fmt.Sprintf(`{"crv":"P-256","kty":"EC","x":%q,"y":%q}`, x, y)
	case ed25519.PublicKey:
		if len(k) != ed25519.PublicKeySize {
			return "", errors.New("EdDSA thumbprint requires 32-byte Ed25519 public key")
		}
		x := base64.RawURLEncoding.EncodeToString(k)
		canonical = fmt.Sprintf(`{"crv":"Ed25519","kty":"OKP","x":%q}`, x)
	default:
		return "", errors.New("unsupported public key type for JWK thumbprint")
	}
	sum := sha256.Sum256([]byte(canonical))
	return base64.RawURLEncoding.EncodeToString(sum[:]), nil
}

// CreateProof signs an RFC 9449 DPoP proof JWT using an ES256 (*ecdsa.PrivateKey
// on P-256) or EdDSA (ed25519.PrivateKey) signer.
func CreateProof(signer crypto.Signer, method, rawURL, accessToken, nonce string, now time.Time) (string, error) {
	if signer == nil {
		return "", errors.New("authgo: DPoP signer is required")
	}
	htu, err := NormalizeHTU(rawURL)
	if err != nil {
		return "", fmt.Errorf("authgo: normalize htu: %w", err)
	}
	htm := strings.ToUpper(strings.TrimSpace(method))
	if htm == "" {
		return "", errors.New("authgo: DPoP method is required")
	}
	var (
		alg    string
		pubJWK map[string]string
	)
	switch pub := signer.Public().(type) {
	case *ecdsa.PublicKey:
		if pub.Curve != elliptic.P256() {
			return "", errors.New("authgo: ES256 requires P-256 key")
		}
		alg = "ES256"
		pubJWK = map[string]string{
			"kty": "EC",
			"crv": "P-256",
			"x":   base64.RawURLEncoding.EncodeToString(pub.X.FillBytes(make([]byte, 32))),
			"y":   base64.RawURLEncoding.EncodeToString(pub.Y.FillBytes(make([]byte, 32))),
		}
	case ed25519.PublicKey:
		if len(pub) != ed25519.PublicKeySize {
			return "", errors.New("authgo: EdDSA requires Ed25519 key")
		}
		alg = "EdDSA"
		pubJWK = map[string]string{
			"kty": "OKP",
			"crv": "Ed25519",
			"x":   base64.RawURLEncoding.EncodeToString(pub),
		}
	default:
		return "", errors.New("authgo: unsupported DPoP signer algorithm")
	}
	if now.IsZero() {
		now = time.Now()
	}
	var jtiBuf [16]byte
	if _, err := rand.Read(jtiBuf[:]); err != nil {
		return "", fmt.Errorf("authgo: generate jti: %w", err)
	}
	hdrJSON, err := json.Marshal(map[string]any{
		"typ": dpopJWTType,
		"alg": alg,
		"jwk": pubJWK,
	})
	if err != nil {
		return "", err
	}
	claims := map[string]any{
		"jti": hex.EncodeToString(jtiBuf[:]),
		"htm": htm,
		"htu": htu,
		"iat": now.Unix(),
	}
	if accessToken != "" {
		claims["ath"] = AccessTokenHash(accessToken)
	}
	if nonce != "" {
		claims["nonce"] = nonce
	}
	claimsJSON, err := json.Marshal(claims)
	if err != nil {
		return "", err
	}
	signingInput := base64.RawURLEncoding.EncodeToString(hdrJSON) + "." +
		base64.RawURLEncoding.EncodeToString(claimsJSON)

	var sig []byte
	switch k := signer.(type) {
	case *ecdsa.PrivateKey:
		sum := sha256.Sum256([]byte(signingInput))
		r, s, err := ecdsa.Sign(rand.Reader, k, sum[:])
		if err != nil {
			return "", fmt.Errorf("authgo: sign ES256 DPoP proof: %w", err)
		}
		sig = make([]byte, 64)
		r.FillBytes(sig[:32])
		s.FillBytes(sig[32:])
	case ed25519.PrivateKey:
		sig = ed25519.Sign(k, []byte(signingInput))
	default:
		return "", errors.New("authgo: unsupported DPoP signer type")
	}
	return signingInput + "." + base64.RawURLEncoding.EncodeToString(sig), nil
}

// DPoPVerifierConfig configures server-side RFC 9449 DPoP proof verification.
type DPoPVerifierConfig struct {
	ClockSkew         time.Duration
	ReplayStore       ReplayStore
	PublicBaseURL     string
	TrustProxyHeaders bool
	Now               func() time.Time
}

// DPoPVerifier verifies RFC 9449 DPoP proofs (ES256 and EdDSA only) using only stdlib crypto.
type DPoPVerifier struct {
	cfg        DPoPVerifierConfig
	publicBase *url.URL
}

// NewDPoPVerifier validates cfg and returns a DPoPVerifier.
func NewDPoPVerifier(cfg DPoPVerifierConfig) (*DPoPVerifier, error) {
	if cfg.ClockSkew <= 0 {
		cfg.ClockSkew = 60 * time.Second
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
		cfg.Now = time.Now
	}
	return &DPoPVerifier{cfg: cfg, publicBase: publicBase}, nil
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
	ttl := v.cfg.ClockSkew + time.Second
	outcome, err := v.cfg.ReplayStore.CheckAndRecord(r.Context(), jti, thumbprint, ttl)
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
	kty, _ := raw["kty"].(string)
	crv, _ := raw["crv"].(string)
	xStr, _ := raw["x"].(string)
	switch alg {
	case "ES256":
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
		x := new(big.Int).SetBytes(xb)
		y := new(big.Int).SetBytes(yb)
		curve := elliptic.P256()
		if !curve.IsOnCurve(x, y) {
			return nil, fmt.Errorf("%w: EC point not on P-256", ErrInvalidDPoPProof)
		}
		return &ecdsa.PublicKey{Curve: curve, X: x, Y: y}, nil
	case "EdDSA":
		if kty != "OKP" || crv != "Ed25519" || xStr == "" {
			return nil, fmt.Errorf("%w: EdDSA requires OKP Ed25519 jwk", ErrInvalidDPoPProof)
		}
		xb, err := base64.RawURLEncoding.DecodeString(xStr)
		if err != nil || len(xb) != ed25519.PublicKeySize {
			return nil, fmt.Errorf("%w: invalid Ed25519 public key", ErrInvalidDPoPProof)
		}
		return ed25519.PublicKey(xb), nil
	default:
		return nil, fmt.Errorf("%w: unsupported alg", ErrInvalidDPoPProof)
	}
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
		path := reqPath
		basePath := strings.TrimRight(v.publicBase.Path, "/")
		if basePath != "" && path != basePath && !strings.HasPrefix(path, basePath+"/") {
			if !strings.HasPrefix(path, "/") {
				path = "/" + path
			}
			path = basePath + path
		}
		return NormalizeHTU(v.publicBase.Scheme + "://" + v.publicBase.Host + path)
	}
	scheme := "http"
	if r.URL != nil && (strings.EqualFold(r.URL.Scheme, "http") || strings.EqualFold(r.URL.Scheme, "https")) {
		scheme = strings.ToLower(r.URL.Scheme)
	} else if r.TLS != nil {
		scheme = "https"
	}
	host := strings.TrimSpace(r.Host)
	if host == "" && r.URL != nil {
		host = strings.TrimSpace(r.URL.Host)
	}
	if v.cfg.TrustProxyHeaders {
		if proto := firstForwarded(r.Header.Get("X-Forwarded-Proto")); proto == "http" || proto == "https" {
			scheme = proto
		}
		if fwdHost := firstForwarded(r.Header.Get("X-Forwarded-Host")); fwdHost != "" {
			host = fwdHost
		}
	}
	if host == "" {
		return "", errors.New("request host is empty")
	}
	return NormalizeHTU(scheme + "://" + host + reqPath)
}

func firstForwarded(raw string) string {
	if raw == "" {
		return ""
	}
	first, _, _ := strings.Cut(raw, ",")
	return strings.ToLower(strings.TrimSpace(first))
}
