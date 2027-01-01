package authgo

import (
	"crypto"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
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
	scheme, token, err := parseAuthorizationHeader(r.Header.Values("Authorization"))
	if err != nil {
		return AuthCredential{}, err
	}
	dpopValues := r.Header.Values("DPoP")
	if len(dpopValues) > 1 {
		return AuthCredential{}, ErrDuplicateDPoPProof
	}
	switch {
	case strings.EqualFold(scheme, AuthSchemeBearer):
		return AuthCredential{Scheme: AuthSchemeBearer, Token: token}, nil
	case strings.EqualFold(scheme, AuthSchemeDPoP):
		proof, err := parseDPoPProofHeader(dpopValues)
		if err != nil {
			return AuthCredential{}, err
		}
		return AuthCredential{Scheme: AuthSchemeDPoP, Token: token, DPoPProof: proof}, nil
	default:
		return AuthCredential{}, ErrMalformedAuthHeader
	}
}

func parseAuthorizationHeader(authValues []string) (string, string, error) {
	if len(authValues) == 0 || (len(authValues) == 1 && strings.TrimSpace(authValues[0]) == "") {
		return "", "", ErrMissingAuthHeader
	}
	if len(authValues) > 1 {
		return "", "", ErrMalformedAuthHeader
	}
	trimmed := strings.TrimSpace(authValues[0])
	sep := strings.IndexAny(trimmed, " \t")
	if sep <= 0 {
		return "", "", ErrMalformedAuthHeader
	}
	scheme := trimmed[:sep]
	token := strings.TrimSpace(trimmed[sep+1:])
	if token == "" || strings.ContainsAny(token, " \t\r\n") {
		return "", "", ErrMalformedAuthHeader
	}
	return scheme, token, nil
}

func parseDPoPProofHeader(dpopValues []string) (string, error) {
	if len(dpopValues) == 0 {
		return "", ErrMissingDPoPProof
	}
	proof := strings.TrimSpace(dpopValues[0])
	if proof == "" {
		return "", ErrMissingDPoPProof
	}
	if strings.ContainsAny(proof, " \t\r\n,") {
		return "", ErrInvalidDPoPProof
	}
	return proof, nil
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
		x, y, err := p256Coords(k)
		if err != nil {
			return "", errors.New("ES256 thumbprint requires P-256 ECDSA public key")
		}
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
	alg, pubJWK, err := dpopSignerAlgAndJWK(signer.Public())
	if err != nil {
		return "", err
	}
	if now.IsZero() {
		now = time.Now() //nolint:forbidigo // fallback default clock when caller omits explicit timestamp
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
	sig, err := signDPoPInput(signer, signingInput)
	if err != nil {
		return "", err
	}
	return signingInput + "." + base64.RawURLEncoding.EncodeToString(sig), nil
}

func dpopSignerAlgAndJWK(pub crypto.PublicKey) (string, map[string]string, error) {
	switch k := pub.(type) {
	case *ecdsa.PublicKey:
		x, y, err := p256Coords(k)
		if err != nil {
			return "", nil, errors.New("authgo: ES256 requires P-256 key")
		}
		return "ES256", map[string]string{
			"kty": "EC",
			"crv": "P-256",
			"x":   x,
			"y":   y,
		}, nil
	case ed25519.PublicKey:
		if len(k) != ed25519.PublicKeySize {
			return "", nil, errors.New("authgo: EdDSA requires Ed25519 key")
		}
		return "EdDSA", map[string]string{
			"kty": "OKP",
			"crv": "Ed25519",
			"x":   base64.RawURLEncoding.EncodeToString(k),
		}, nil
	default:
		return "", nil, errors.New("authgo: unsupported DPoP signer algorithm")
	}
}

func p256Coords(k *ecdsa.PublicKey) (string, string, error) {
	if k == nil || k.Curve != elliptic.P256() {
		return "", "", errors.New("authgo: P-256 ECDSA public key required")
	}
	ecdhPub, err := k.ECDH()
	if err != nil {
		return "", "", err
	}
	raw := ecdhPub.Bytes()
	if len(raw) != 65 || raw[0] != 0x04 {
		return "", "", errors.New("authgo: unexpected P-256 public key encoding")
	}
	return base64.RawURLEncoding.EncodeToString(raw[1:33]),
		base64.RawURLEncoding.EncodeToString(raw[33:65]),
		nil
}

func signDPoPInput(signer crypto.Signer, signingInput string) ([]byte, error) {
	switch k := signer.(type) {
	case *ecdsa.PrivateKey:
		sum := sha256.Sum256([]byte(signingInput))
		r, s, err := ecdsa.Sign(rand.Reader, k, sum[:])
		if err != nil {
			return nil, fmt.Errorf("authgo: sign ES256 DPoP proof: %w", err)
		}
		sig := make([]byte, 64)
		r.FillBytes(sig[:32])
		s.FillBytes(sig[32:])
		return sig, nil
	case ed25519.PrivateKey:
		return ed25519.Sign(k, []byte(signingInput)), nil
	default:
		return nil, errors.New("authgo: unsupported DPoP signer type")
	}
}
