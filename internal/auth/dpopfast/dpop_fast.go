package dpopfast

import (
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/big"
	"strings"
	"time"

	pkgauth "github.com/GroepOnline/Smart-load-orchestra/pkg/auth"
)

const (
	dpopJWTType  = "dpop+jwt"
	dpopAlgES256 = "ES256"
	dpopAlgEdDSA = "EdDSA"
)

type compactHeaderPeek struct {
	Alg string `json:"alg"`
	Kid string `json:"kid"`
}

type protectedHeader struct {
	Typ string          `json:"typ"`
	Alg string          `json:"alg"`
	JWK json.RawMessage `json:"jwk"`
}

type embeddedJWK struct {
	Kty string `json:"kty"`
	Crv string `json:"crv"`
	X   string `json:"x"`
	Y   string `json:"y"`
	Alg string `json:"alg"`
	// Forbidden private / symmetric JWK fields (RFC 7517 / RFC 9449 §4.2).
	D   json.RawMessage `json:"d"`
	P   json.RawMessage `json:"p"`
	Q   json.RawMessage `json:"q"`
	DP  json.RawMessage `json:"dp"`
	DQ  json.RawMessage `json:"dq"`
	QI  json.RawMessage `json:"qi"`
	Oth json.RawMessage `json:"oth"`
	K   json.RawMessage `json:"k"`
}

type payloadClaims struct {
	JTI string   `json:"jti"`
	IAT *float64 `json:"iat"`
	HTM string   `json:"htm"`
	HTU string   `json:"htu"`
	ATH string   `json:"ath"`
}

// SplitCompactJWS splits a compact JWS ("header.payload.signature") without
// allocating a slice. It rejects missing segments or extra dots.
func SplitCompactJWS(raw string) (hdr, payload, sig, signingInput string, ok bool) {
	dot1 := strings.IndexByte(raw, '.')
	if dot1 <= 0 {
		return "", "", "", "", false
	}
	rest := raw[dot1+1:]
	dot2Rel := strings.IndexByte(rest, '.')
	if dot2Rel <= 0 {
		return "", "", "", "", false
	}
	dot2 := dot1 + 1 + dot2Rel
	if dot2+1 >= len(raw) {
		return "", "", "", "", false
	}
	sig = raw[dot2+1:]
	if strings.IndexByte(sig, '.') >= 0 {
		return "", "", "", "", false
	}
	return raw[:dot1], raw[dot1+1 : dot2], sig, raw[:dot2], true
}

// DecodeBase64RawURL decodes src using base64.RawURLEncoding into scratch when
// it fits, falling back to a newly allocated slice otherwise.
func DecodeBase64RawURL(src string, scratch []byte) ([]byte, error) {
	needed := base64.RawURLEncoding.DecodedLen(len(src))
	dst := scratch
	if needed > len(dst) {
		dst = make([]byte, needed)
	}
	n, err := base64.RawURLEncoding.Decode(dst, []byte(src))
	if err != nil {
		return nil, err
	}
	return dst[:n], nil
}

// PeekCompactHeader decodes only the protected header of a compact JWS to
// extract alg and kid without parsing the payload or signature.
func PeekCompactHeader(raw string) (alg, kid string, ok bool) {
	hdrB64, _, _, _, splitOK := SplitCompactJWS(raw)
	if !splitOK {
		return "", "", false
	}
	var scratch [256]byte
	hdrBytes, err := DecodeBase64RawURL(hdrB64, scratch[:])
	if err != nil {
		return "", "", false
	}
	var peek compactHeaderPeek
	if err := json.Unmarshal(hdrBytes, &peek); err != nil || peek.Alg == "" {
		return "", "", false
	}
	return peek.Alg, peek.Kid, true
}

// VerifyHeaderAndSignature validates the DPoP protected header (typ, alg,
// embedded public-only JWK), verifies the ES256 or EdDSA JWS signature, and
// returns the RFC 7638 JWK thumbprint.
func VerifyHeaderAndSignature(hdrB64, sigB64, signingInput string) (string, error) {
	alg, key, err := parseHeader(hdrB64)
	if err != nil {
		return "", err
	}
	switch alg {
	case dpopAlgES256:
		return verifyES256(&key, signingInput, sigB64)
	case dpopAlgEdDSA:
		return verifyEdDSA(&key, signingInput, sigB64)
	default:
		return "", errors.New("unsupported DPoP alg")
	}
}

func parseHeader(hdrB64 string) (string, embeddedJWK, error) {
	var scratch [512]byte
	hdrBytes, err := DecodeBase64RawURL(hdrB64, scratch[:])
	if err != nil {
		return "", embeddedJWK{}, errors.New("malformed protected header encoding")
	}
	var hdr protectedHeader
	if err := json.Unmarshal(hdrBytes, &hdr); err != nil {
		return "", embeddedJWK{}, errors.New("malformed protected header JSON")
	}
	if !isJSONObject(hdr.JWK) {
		return "", embeddedJWK{}, errors.New("missing embedded public jwk")
	}
	var key embeddedJWK
	if err := json.Unmarshal(hdr.JWK, &key); err != nil {
		return "", embeddedJWK{}, errors.New("malformed embedded jwk")
	}
	if field, hasPriv := hasForbiddenPrivateJWKField(&key); hasPriv {
		return "", embeddedJWK{}, fmt.Errorf("embedded jwk must not contain private key field %q", field)
	}
	if !strings.EqualFold(hdr.Typ, dpopJWTType) {
		return "", embeddedJWK{}, fmt.Errorf("typ must be %s", dpopJWTType)
	}
	if hdr.Alg != dpopAlgES256 && hdr.Alg != dpopAlgEdDSA {
		return "", embeddedJWK{}, errors.New("unsupported DPoP alg")
	}
	if key.Alg != "" && key.Alg != hdr.Alg {
		return "", embeddedJWK{}, errors.New("jwk alg does not match header alg")
	}
	return hdr.Alg, key, nil
}

func hasForbiddenPrivateJWKField(j *embeddedJWK) (string, bool) {
	switch {
	case len(j.D) > 0:
		return "d", true
	case len(j.P) > 0:
		return "p", true
	case len(j.Q) > 0:
		return "q", true
	case len(j.DP) > 0:
		return "dp", true
	case len(j.DQ) > 0:
		return "dq", true
	case len(j.QI) > 0:
		return "qi", true
	case len(j.Oth) > 0:
		return "oth", true
	case len(j.K) > 0:
		return "k", true
	default:
		return "", false
	}
}

func isJSONObject(raw json.RawMessage) bool {
	for i := range len(raw) {
		switch raw[i] {
		case ' ', '\t', '\r', '\n':
			continue
		case '{':
			return true
		default:
			return false
		}
	}
	return false
}

func verifyES256(key *embeddedJWK, signingInput, sigB64 string) (string, error) {
	if key.Kty != "EC" || key.Crv != "P-256" {
		return "", errors.New("ES256 requires a P-256 EC public key")
	}
	var x32, y32 [32]byte
	if !decodeP256Coord(key.X, &x32) || !decodeP256Coord(key.Y, &y32) {
		return "", errors.New("ES256 requires a P-256 EC public key")
	}
	var uncompressed [65]byte
	uncompressed[0] = 0x04
	copy(uncompressed[1:33], x32[:])
	copy(uncompressed[33:65], y32[:])
	ecPub, err := ecdsa.ParseUncompressedPublicKey(elliptic.P256(), uncompressed[:])
	if err != nil {
		return "", errors.New("ES256 requires a valid P-256 EC public key")
	}

	var sigScratch [96]byte
	sigBytes, err := DecodeBase64RawURL(sigB64, sigScratch[:])
	if err != nil || len(sigBytes) != 64 {
		return "", errors.New("signature verification failed")
	}
	r := new(big.Int).SetBytes(sigBytes[:32])
	s := new(big.Int).SetBytes(sigBytes[32:64])
	if r.Sign() <= 0 || s.Sign() <= 0 {
		return "", errors.New("signature verification failed")
	}
	digest := sha256.Sum256([]byte(signingInput))
	if !ecdsa.Verify(ecPub, digest[:], r, s) {
		return "", errors.New("signature verification failed")
	}
	return P256Thumbprint(&x32, &y32), nil
}

func verifyEdDSA(key *embeddedJWK, signingInput, sigB64 string) (string, error) {
	if key.Kty != "OKP" || key.Crv != "Ed25519" {
		return "", errors.New("EdDSA requires an Ed25519 public key")
	}
	var xScratch [48]byte
	xBytes, err := DecodeBase64RawURL(key.X, xScratch[:])
	if err != nil || len(xBytes) != ed25519.PublicKeySize {
		return "", errors.New("EdDSA requires an Ed25519 public key")
	}
	var sigScratch [96]byte
	sigBytes, err := DecodeBase64RawURL(sigB64, sigScratch[:])
	if err != nil || len(sigBytes) != ed25519.SignatureSize {
		return "", errors.New("signature verification failed")
	}
	if !ed25519.Verify(ed25519.PublicKey(xBytes), []byte(signingInput), sigBytes) {
		return "", errors.New("signature verification failed")
	}
	return Ed25519Thumbprint(xBytes), nil
}

func decodeP256Coord(encoded string, dst *[32]byte) bool {
	if encoded == "" {
		return false
	}
	var scratch [48]byte
	raw, err := DecodeBase64RawURL(encoded, scratch[:])
	if err != nil || len(raw) == 0 || len(raw) > 32 {
		return false
	}
	copy(dst[32-len(raw):], raw)
	return true
}

// P256Thumbprint computes the RFC 7638 SHA-256 JWK thumbprint for a P-256 key
// directly on the stack without json.Marshal allocations.
func P256Thumbprint(x32, y32 *[32]byte) string {
	var buf [128]byte
	n := copy(buf[:], `{"crv":"P-256","kty":"EC","x":"`)
	base64.RawURLEncoding.Encode(buf[n:n+43], x32[:])
	n += 43
	n += copy(buf[n:], `","y":"`)
	base64.RawURLEncoding.Encode(buf[n:n+43], y32[:])
	n += 43
	n += copy(buf[n:], `"}`)
	sum := sha256.Sum256(buf[:n])
	var out [43]byte
	base64.RawURLEncoding.Encode(out[:], sum[:])
	return string(out[:])
}

// Ed25519Thumbprint computes the RFC 7638 SHA-256 JWK thumbprint for an
// Ed25519 public key directly on the stack without json.Marshal allocations.
func Ed25519Thumbprint(pub []byte) string {
	var buf [96]byte
	n := copy(buf[:], `{"crv":"Ed25519","kty":"OKP","x":"`)
	base64.RawURLEncoding.Encode(buf[n:n+43], pub)
	n += 43
	n += copy(buf[n:], `"}`)
	sum := sha256.Sum256(buf[:n])
	var out [43]byte
	base64.RawURLEncoding.Encode(out[:], sum[:])
	return string(out[:])
}

// VerifyClaims decodes and validates the RFC 9449 DPoP proof payload claims
// (jti, iat within clockSkew, htm, htu matching expectedHTU, and constant-time
// ath) and returns the verified jti.
func VerifyClaims(
	payloadB64, method, expectedHTU, accessToken string,
	now time.Time,
	clockSkew time.Duration,
) (string, error) {
	var scratch [512]byte
	payloadBytes, err := DecodeBase64RawURL(payloadB64, scratch[:])
	if err != nil {
		return "", errors.New("malformed payload encoding")
	}
	var claims payloadClaims
	if err := json.Unmarshal(payloadBytes, &claims); err != nil {
		return "", errors.New("malformed payload JSON")
	}
	if strings.TrimSpace(claims.JTI) == "" {
		return "", errors.New("missing jti claim")
	}
	iat, ok := parseNumericDate(claims.IAT)
	if !ok {
		return "", errors.New("missing iat claim")
	}
	if iat.Before(now.Add(-clockSkew)) || iat.After(now.Add(clockSkew)) {
		return "", errors.New("iat outside allowed clock skew window")
	}
	if !strings.EqualFold(strings.TrimSpace(claims.HTM), method) {
		return "", errors.New("htm does not match request method")
	}
	if strings.TrimSpace(claims.HTU) == "" || strings.ContainsAny(claims.HTU, "?#") {
		return "", errors.New("invalid htu claim")
	}
	proofHTU, err := NormalizeHTU(claims.HTU)
	if err != nil {
		return "", errors.New("invalid htu claim")
	}
	if proofHTU != expectedHTU {
		return "", errors.New("htu does not match request URL")
	}
	if claims.ATH == "" {
		return "", errors.New("missing ath claim")
	}
	expectedATH := sha256.Sum256([]byte(accessToken))
	var expectedATHB64 [43]byte
	base64.RawURLEncoding.Encode(expectedATHB64[:], expectedATH[:])
	if subtle.ConstantTimeCompare([]byte(claims.ATH), expectedATHB64[:]) != 1 {
		return "", errors.New("ath does not match access token")
	}
	return claims.JTI, nil
}

func parseNumericDate(v *float64) (time.Time, bool) {
	if v == nil || math.IsNaN(*v) || math.IsInf(*v, 0) {
		return time.Time{}, false
	}
	const minUnix = -62135596800.0
	const maxUnix = 253402300799.0
	if *v < minUnix || *v > maxUnix {
		return time.Time{}, false
	}
	sec, frac := math.Modf(*v)
	return time.Unix(int64(sec), int64(frac*1e9)).UTC(), true
}

// NormalizeHTU avoids net/url.Parse allocations for already-canonical
// http(s)://lowercase-host/clean-path URLs and falls back to
// pkgauth.NormalizeDPoPHTU for any non-canonical or complex URL.
func NormalizeHTU(rawURL string) (string, error) {
	var hostStart int
	switch {
	case strings.HasPrefix(rawURL, "https://"):
		hostStart = len("https://")
	case strings.HasPrefix(rawURL, "http://"):
		hostStart = len("http://")
	default:
		return pkgauth.NormalizeDPoPHTU(rawURL)
	}
	slashIdx := -1
	for i := hostStart; i < len(rawURL); i++ {
		c := rawURL[i]
		if c == '/' {
			slashIdx = i
			break
		}
		if !isCanonicalHTUHostByte(c) {
			return pkgauth.NormalizeDPoPHTU(rawURL)
		}
	}
	if slashIdx <= hostStart {
		return pkgauth.NormalizeDPoPHTU(rawURL)
	}
	for i := slashIdx; i < len(rawURL); i++ {
		if !isCanonicalHTUPathByte(rawURL[i]) {
			return pkgauth.NormalizeDPoPHTU(rawURL)
		}
	}
	return rawURL, nil
}

func isCanonicalHTUHostByte(c byte) bool {
	return (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '.' || c == '-'
}

func isCanonicalHTUPathByte(c byte) bool {
	if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') {
		return true
	}
	switch c {
	case '/', '-', '.', '_', '~', '!', '$', '&', '\'', '(', ')', '*', '+', ',', ';', '=', ':', '@':
		return true
	default:
		return false
	}
}
