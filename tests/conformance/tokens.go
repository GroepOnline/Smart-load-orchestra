package conformance

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"time"
)

// TokenKind enumerates the bearer-token scenarios the Plane-2 contract must
// reject or accept. A language-agnostic port maps each kind to the same
// JWT claim mutations.
type TokenKind string

const (
	TokenValid          TokenKind = "valid"
	TokenWrongSubject   TokenKind = "wrong-subject"
	TokenExpired        TokenKind = "expired"
	TokenOversizedTTL   TokenKind = "oversized-ttl"
	TokenWrongAudience  TokenKind = "wrong-audience"
	TokenMissingSubject TokenKind = "missing-subject"
	TokenBadSignature   TokenKind = "bad-signature"
)

// ErrTokenUnavailable marks a scenario a TokenProvider cannot mint (for
// example a live target without a token command); checks skip on it.
var ErrTokenUnavailable = errors.New("conformance: token scenario unavailable")

// TokenProvider mints a bearer token for a scenario bound to sysID.
type TokenProvider interface {
	Token(kind TokenKind, sysID string) (string, error)
}

// mockSigningKey is the public test-only HMAC key the reference server trusts.
// It is a fixture, not a secret: real deployments validate asymmetric JWKS
// JWTs, which the suite exercises through the same claim-level outcomes.
var mockSigningKey = []byte("chef-conformance-mock-signing-key")

const mockIssuer = "chef-conformance"
const mockAudience = "node"
const mockMaxTokenTTL = 600 // mirrors configs/bootstrap node_jwt_max_ttl_sec

func b64json(v any) string {
	raw, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return base64.RawURLEncoding.EncodeToString(raw)
}

func signHS256(key []byte, input string) string {
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte(input))
	return base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
}

// mockClaims builds the JWT claim set for a scenario at the fixed epoch.
func mockClaims(kind TokenKind, sysID string) map[string]any {
	iat := MockEpoch.Unix()
	exp := iat + 300
	switch kind {
	case TokenExpired:
		iat, exp = iat-400, iat-100
	case TokenOversizedTTL:
		exp = iat + int64(mockMaxTokenTTL) + 1
	default:
		// Valid, wrong-subject, wrong-audience, missing-subject, and bad-signature use default TTL.
	}
	claims := map[string]any{
		"iss": mockIssuer,
		"aud": []string{mockAudience},
		"iat": iat,
		"exp": exp,
	}
	if kind != TokenMissingSubject {
		sub := sysID
		if kind == TokenWrongSubject {
			sub = OtherSubject
		}
		claims["sub"] = sub
	}
	if kind == TokenWrongAudience {
		claims["aud"] = []string{"control"}
	}
	return claims
}

// MockTokenProvider mints deterministic HS256 JWTs the reference server
// accepts. It is also usable to pre-mint tokens for CHEF_CONFORMANCE_TOKEN_*
// variables in live runs against the mock.
type MockTokenProvider struct{}

func (MockTokenProvider) Token(kind TokenKind, sysID string) (string, error) {
	input := b64json(map[string]any{"alg": "HS256", "typ": "JWT"}) + "." + b64json(mockClaims(kind, sysID))
	key := mockSigningKey
	if kind == TokenBadSignature {
		key = []byte("chef-conformance-wrong-key")
	}
	return input + "." + signHS256(key, input), nil
}

// tamperSignature corrupts the signature segment of a compact JWS so the
// token stays well-formed but fails verification.
func tamperSignature(token string) string {
	parts := strings.Split(token, ".")
	if len(parts) != 3 || parts[2] == "" {
		return token
	}
	last := parts[2][len(parts[2])-1]
	if last == 'A' {
		parts[2] = parts[2][:len(parts[2])-1] + "B"
	} else {
		parts[2] = parts[2][:len(parts[2])-1] + "A"
	}
	return strings.Join(parts, ".")
}

// noneAlgToken builds an unsigned alg=none JWT; conforming servers must
// reject it (Vlak 2 accepts only locally validated JWKS JWTs).
func noneAlgToken() string {
	input := b64json(map[string]any{"alg": "none", "typ": "JWT"}) + "." + b64json(map[string]any{"sub": SysOnline})
	return input + "."
}

// jwtClaims is the verified claim view the mock extracts from a bearer token.
type jwtClaims struct {
	Subject string
	Expires int64
	Issued  int64
	AudOK   bool
}

// verifyMockJWT validates an HS256 JWT against the mock trust root and the
// Plane-2 token policy: node audience, exp in the future, TTL within
// node_jwt_max_ttl_sec, non-empty sub.
func verifyMockJWT(raw string, now time.Time) (jwtClaims, bool) {
	parts := strings.Split(raw, ".")
	if len(parts) != 3 {
		return jwtClaims{}, false
	}
	headerRaw, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		return jwtClaims{}, false
	}
	var header struct {
		Alg string `json:"alg"`
	}
	if err := json.Unmarshal(headerRaw, &header); err != nil || header.Alg != "HS256" {
		return jwtClaims{}, false
	}
	sig, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil {
		return jwtClaims{}, false
	}
	mac := hmac.New(sha256.New, mockSigningKey)
	mac.Write([]byte(parts[0] + "." + parts[1]))
	if !hmac.Equal(sig, mac.Sum(nil)) {
		return jwtClaims{}, false
	}
	claimsRaw, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return jwtClaims{}, false
	}
	var claims struct {
		Sub any    `json:"sub"`
		Aud any    `json:"aud"`
		Iat int64  `json:"iat"`
		Exp int64  `json:"exp"`
		Iss string `json:"iss"`
	}
	if err := json.Unmarshal(claimsRaw, &claims); err != nil || claims.Iss != mockIssuer {
		return jwtClaims{}, false
	}
	sub, ok := claims.Sub.(string)
	if !ok || sub == "" {
		return jwtClaims{}, false
	}
	if !hasMockAudience(claims.Aud) || !validMockTokenTiming(claims.Iat, claims.Exp, now) {
		return jwtClaims{}, false
	}
	return jwtClaims{Subject: sub, Expires: claims.Exp, Issued: claims.Iat, AudOK: true}, true
}

func validMockTokenTiming(issued, expires int64, now time.Time) bool {
	return expires > now.Unix() && expires-issued <= mockMaxTokenTTL && expires > issued
}

func hasMockAudience(value any) bool {
	audOK := false
	switch aud := value.(type) {
	case string:
		audOK = aud == mockAudience
	case []any:
		for _, a := range aud {
			if a == mockAudience {
				audOK = true
			}
		}
	}
	return audOK
}

// EnvTokenProvider resolves live-run tokens from CHEF_CONFORMANCE_* variables,
// falling back to CHEF_CONFORMANCE_TOKEN_CMD: a shell command invoked as
// `sh -c '<cmd> "$@"' chef-token <sysID> <kind>` that prints a JWT on stdout.
type EnvTokenProvider struct {
	primarySys string
	cmd        string
}

var envTokenNames = map[TokenKind]string{ //nolint:gosec // conformance test mock token helper
	TokenValid:          "CHEF_CONFORMANCE_TOKEN",
	TokenWrongSubject:   "CHEF_CONFORMANCE_TOKEN_WRONG_SUBJECT",
	TokenExpired:        "CHEF_CONFORMANCE_TOKEN_EXPIRED",
	TokenOversizedTTL:   "CHEF_CONFORMANCE_TOKEN_OVERSIZED_TTL",
	TokenWrongAudience:  "CHEF_CONFORMANCE_TOKEN_WRONG_AUDIENCE",
	TokenMissingSubject: "CHEF_CONFORMANCE_TOKEN_MISSING_SUBJECT",
}

func NewEnvTokenProvider() *EnvTokenProvider {
	return &EnvTokenProvider{
		primarySys: os.Getenv("CHEF_CONFORMANCE_SYS_ID"),
		cmd:        os.Getenv("CHEF_CONFORMANCE_TOKEN_CMD"),
	}
}

func (p *EnvTokenProvider) Token(kind TokenKind, sysID string) (string, error) {
	if kind == TokenBadSignature {
		base, err := p.Token(TokenValid, sysID)
		if err != nil {
			return "", err
		}
		return tamperSignature(base), nil
	}
	if kind == TokenValid && sysID != "" && sysID != p.primarySys {
		return p.mint(sysID, kind)
	}
	if name, ok := envTokenNames[kind]; ok {
		if v := os.Getenv(name); v != "" {
			return v, nil
		}
	}
	return p.mint(sysID, kind)
}

func (p *EnvTokenProvider) mint(sysID string, kind TokenKind) (string, error) {
	if p.cmd == "" {
		return "", ErrTokenUnavailable
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	// Positional params for the script: $0=chef-conformance-token,
	// $1=sysID, $2=kind.
	out, err := exec.CommandContext(ctx, "sh", "-c", p.cmd, "chef-conformance-token", sysID, string(kind)).Output() //nolint:gosec // integration test harness launches test binary
	if err != nil {
		return "", fmt.Errorf("conformance: token command failed: %w", err)
	}
	token := strings.TrimSpace(string(out))
	if token == "" {
		return "", ErrTokenUnavailable
	}
	return token, nil
}
