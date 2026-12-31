package auth

import (
	"context"
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	pkgauth "github.com/GroepOnline/Smart-load-orchestra/pkg/auth"
)

const (
	// DPoPKeySourceSession indicates an auto-generated per-session DPoP key
	// persisted atomically inside the credential store.
	DPoPKeySourceSession = "session"
	// DPoPKeySourceFile indicates an operator-supplied external PEM key file
	// configured via --dpop-key-file or CHEF_AUTH_DPOP_KEY_FILE.
	DPoPKeySourceFile = "file"

	maxDPoPKeyFileBytes       = 64 << 10
	maxResourceDPoPNonceCache = 32
)

// GenerateDPoPKey generates a fresh ES256 (P-256) key pair for interactive DPoP
// token binding.
func GenerateDPoPKey() (*ecdsa.PrivateKey, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, fmt.Errorf("auth: generate ES256 DPoP key: %w", err)
	}
	return key, nil
}

// EncodeDPoPPrivateKey encodes a supported ES256 (P-256) or Ed25519 private key
// as compact unpadded base64url PKCS#8 DER for atomic credential store storage.
func EncodeDPoPPrivateKey(signer crypto.Signer) (string, error) {
	if signer == nil {
		return "", errors.New("auth: dpop signer is nil")
	}
	if _, err := pkgauth.JWKThumbprint(signer.Public()); err != nil {
		return "", err
	}
	der, err := x509.MarshalPKCS8PrivateKey(signer)
	if err != nil {
		return "", fmt.Errorf("auth: marshal dpop private key: %w", err)
	}
	return base64.RawURLEncoding.EncodeToString(der), nil
}

// DecodeDPoPPrivateKey decodes a compact base64url PKCS#8 DER DPoP private key
// and validates that it uses a supported ES256 (P-256) or Ed25519 curve.
func DecodeDPoPPrivateKey(encoded string) (crypto.Signer, error) {
	trimmed := strings.TrimSpace(encoded)
	if trimmed == "" {
		return nil, errors.New("auth: dpop private key is empty")
	}
	der, err := base64.RawURLEncoding.DecodeString(trimmed)
	if err != nil {
		return nil, errors.New("auth: decode stored dpop private key failed")
	}
	key, err := x509.ParsePKCS8PrivateKey(der)
	if err != nil {
		return nil, errors.New("auth: parse stored dpop private key failed")
	}
	signer, ok := key.(crypto.Signer)
	if !ok {
		return nil, errors.New("auth: stored dpop private key is not a signer")
	}
	if _, err := pkgauth.JWKThumbprint(signer.Public()); err != nil {
		return nil, err
	}
	return signer, nil
}

// LoadDPoPKeyFile reads and parses a PEM-encoded ES256 (P-256) or Ed25519
// private key from path.
func LoadDPoPKeyFile(path string) (crypto.Signer, error) {
	trimmed := strings.TrimSpace(path)
	if trimmed == "" {
		return nil, errors.New("auth: dpop key file path is empty")
	}
	f, err := os.Open(trimmed) //nolint:gosec // reads operator-configured DPoP private key file path
	if err != nil {
		return nil, fmt.Errorf("auth: read dpop key file: %w", err)
	}
	defer func() { _ = f.Close() }()
	raw, err := io.ReadAll(io.LimitReader(f, maxDPoPKeyFileBytes+1))
	if err != nil {
		return nil, fmt.Errorf("auth: read dpop key file: %w", err)
	}
	if int64(len(raw)) > maxDPoPKeyFileBytes {
		return nil, errors.New("auth: dpop key file exceeds maximum size")
	}
	if strings.TrimSpace(string(raw)) == "" {
		return nil, errors.New("auth: dpop key file is empty")
	}
	return pkgauth.ParsePrivateKeyPEM(raw)
}

// ResolveLoginDPoPSigner resolves the DPoP signing key for interactive login.
// By default it generates a fresh per-session ES256 key pair unless overridden
// by keyFileFlag, CHEF_AUTH_DPOP_KEY_FILE, or disableDPoP (--no-dpop).
func ResolveLoginDPoPSigner(keyFileFlag string, disableDPoP bool) (crypto.Signer, string, error) {
	flagPath := strings.TrimSpace(keyFileFlag)
	if disableDPoP {
		if flagPath != "" {
			return nil, "", errors.New("auth: --no-dpop cannot be combined with --dpop-key-file")
		}
		return nil, "", nil
	}
	if path := firstTrimmed(flagPath, os.Getenv(pkgauth.EnvAuthDPoPKeyFile)); path != "" {
		signer, err := LoadDPoPKeyFile(path)
		if err != nil {
			return nil, "", err
		}
		return signer, DPoPKeySourceFile, nil
	}
	signer, err := GenerateDPoPKey()
	if err != nil {
		return nil, "", err
	}
	return signer, DPoPKeySourceSession, nil
}

func dpopResourceOrigin(rawURL string) string {
	htu, err := pkgauth.NormalizeDPoPHTU(rawURL)
	if err != nil {
		return ""
	}
	parsed, err := url.Parse(htu)
	if err != nil {
		return ""
	}
	return parsed.Scheme + "://" + parsed.Host
}

type dpopTokenPostConfig struct {
	client       pkgauth.Doer
	tokenURL     string
	form         url.Values
	signer       crypto.Signer
	initialNonce string
	now          func() time.Time
	rng          io.Reader
	opPrefix     string
	redact       func(string, ...string) string
}

// postOAuthTokenWithDPoP executes an OAuth token-endpoint POST request,
// attaching an RFC 9449 DPoP proof when signer is non-nil and retrying once
// when the issuer challenges with HTTP 400 error="use_dpop_nonce" and a
// DPoP-Nonce header.
func postOAuthTokenWithDPoP(ctx context.Context, cfg dpopTokenPostConfig) (statusCode int, raw []byte, latestNonce string, err error) {
	nonce := strings.TrimSpace(cfg.initialNonce)
	encodedForm := cfg.form.Encode()
	for attempt := range 2 {
		statusCode, raw, nextNonce, retry, reqErr := postOAuthTokenOnce(ctx, cfg, encodedForm, nonce, attempt == 0)
		if nextNonce != "" {
			nonce = nextNonce
		}
		if reqErr != nil {
			return 0, nil, nonce, reqErr
		}
		if !retry {
			return statusCode, raw, nonce, nil
		}
	}
	return statusCode, raw, nonce, nil
}

func postOAuthTokenOnce(
	ctx context.Context,
	cfg dpopTokenPostConfig,
	encodedForm, nonce string,
	allowNonceRetry bool,
) (statusCode int, raw []byte, nextNonce string, retry bool, err error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, cfg.tokenURL, strings.NewReader(encodedForm))
	if err != nil {
		return 0, nil, "", false, fmt.Errorf("auth: build %s request: %s", cfg.opPrefix, cfg.redact(err.Error()))
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Accept", "application/json")

	var dpopProof string
	if cfg.signer != nil {
		dpopProof, err = pkgauth.SignDPoPProof(cfg.signer, http.MethodPost, cfg.tokenURL, "", nonce, cfg.now(), cfg.rng)
		if err != nil {
			return 0, nil, "", false, fmt.Errorf("auth: sign %s dpop proof: %s", cfg.opPrefix, cfg.redact(err.Error()))
		}
		req.Header.Set("DPoP", dpopProof)
	}

	res, err := cfg.client.Do(req)
	if err != nil {
		return 0, nil, "", false, fmt.Errorf("auth: %s request failed: %s", cfg.opPrefix, cfg.redact(err.Error(), dpopProof))
	}
	defer func() { _ = res.Body.Close() }()

	if res.StatusCode >= 300 && res.StatusCode < 400 {
		return 0, nil, "", false, fmt.Errorf("auth: %s endpoint attempted redirect (HTTP %d)", cfg.opPrefix, res.StatusCode)
	}
	raw, err = io.ReadAll(io.LimitReader(res.Body, defaultTokenMaxBodyBytes+1))
	if err != nil {
		return 0, nil, "", false, fmt.Errorf("auth: read %s response: %s", cfg.opPrefix, cfg.redact(err.Error(), dpopProof))
	}
	if int64(len(raw)) > defaultTokenMaxBodyBytes {
		return 0, nil, "", false, fmt.Errorf("auth: %s response exceeds byte limit", cfg.opPrefix)
	}

	hdrNonce := strings.TrimSpace(res.Header.Get("DPoP-Nonce"))
	if allowNonceRetry && cfg.signer != nil && res.StatusCode == http.StatusBadRequest && hdrNonce != "" {
		var errBody struct {
			Error string `json:"error"`
		}
		if json.Unmarshal(raw, &errBody) == nil && errBody.Error == "use_dpop_nonce" {
			return res.StatusCode, raw, hdrNonce, true, nil
		}
	}
	return res.StatusCode, raw, hdrNonce, false, nil
}

// TokenType returns the active session token_type ("DPoP" or "Bearer",
// defaulting to "Bearer").
func (s *SessionTokenSource) TokenType() string {
	s.mu.Lock()
	var tt string
	if s.cached != nil {
		tt = strings.TrimSpace(s.cached.TokenType)
	}
	s.mu.Unlock()
	if tt == "" {
		return "Bearer"
	}
	return tt
}

// DPoPThumbprint returns the RFC 7638 JWK thumbprint of the session's active
// DPoP key, or an error when DPoP is not active.
func (s *SessionTokenSource) DPoPThumbprint() (string, error) {
	s.mu.Lock()
	jkt := s.dpopThumbprint
	s.mu.Unlock()
	if jkt != "" {
		return jkt, nil
	}
	if s.explicitDPoPSigner != nil {
		return pkgauth.JWKThumbprint(s.explicitDPoPSigner.Public())
	}
	return "", errors.New("auth: dpop key is not configured")
}

// DPoPProof signs an RFC 9449 DPoP proof JWT for an outbound resource request
// and records the signed proof in the session redaction cache.
func (s *SessionTokenSource) DPoPProof(method, rawURL, accessToken, nonce string) (string, error) {
	s.mu.Lock()
	signer := s.dpopSigner
	s.mu.Unlock()
	if signer == nil {
		return "", errors.New("auth: dpop key is not configured")
	}
	proof, err := pkgauth.SignDPoPProof(signer, method, rawURL, accessToken, nonce, s.clock(), s.rng)
	if err != nil {
		return "", err
	}
	s.secrets.Record(proof)
	return proof, nil
}

// ResourceDPoPNonce returns the cached resource-server DPoP-Nonce for rawURL's origin.
func (s *SessionTokenSource) ResourceDPoPNonce(rawURL string) string {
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
func (s *SessionTokenSource) RecordResourceDPoPNonce(rawURL, nonce string) {
	nonce = strings.TrimSpace(nonce)
	if nonce == "" {
		return
	}
	origin := dpopResourceOrigin(rawURL)
	if origin == "" {
		return
	}
	s.mu.Lock()
	if s.dpopSigner == nil {
		s.mu.Unlock()
		return
	}
	if s.resourceDPoPNonces == nil {
		s.resourceDPoPNonces = make(map[string]string)
	}
	if _, exists := s.resourceDPoPNonces[origin]; !exists && len(s.resourceDPoPNonces) >= maxResourceDPoPNonceCache {
		clear(s.resourceDPoPNonces)
	}
	s.resourceDPoPNonces[origin] = nonce
	s.mu.Unlock()
}

func verifyDPoPThumbprintMatch(signer crypto.Signer, expectedJKT, mismatchMsg string) (string, error) {
	jkt, err := pkgauth.JWKThumbprint(signer.Public())
	if err != nil || (expectedJKT != "" && jkt != expectedJKT) {
		return "", errors.New(mismatchMsg)
	}
	return jkt, nil
}

func (s *SessionTokenSource) resolveSessionDPoPSigner(creds *SessionCredentials) (crypto.Signer, string, error) {
	if creds == nil || !strings.EqualFold(strings.TrimSpace(creds.TokenType), "DPoP") {
		return nil, "", nil
	}
	if strings.TrimSpace(creds.DPoPPrivateKey) != "" {
		signer, err := DecodeDPoPPrivateKey(creds.DPoPPrivateKey)
		if err != nil {
			return nil, "", errors.New("auth: stored DPoP session has an unreadable private key; re-run 'chef-cli login'")
		}
		jkt, err := verifyDPoPThumbprintMatch(signer, creds.DPoPThumbprint, "auth: stored DPoP session private key does not match thumbprint; re-run 'chef-cli login'")
		if err != nil {
			return nil, "", err
		}
		return signer, jkt, nil
	}
	if s.explicitDPoPSigner != nil {
		jkt, err := verifyDPoPThumbprintMatch(s.explicitDPoPSigner, creds.DPoPThumbprint, "auth: configured DPoP private key does not match stored session thumbprint; re-run 'chef-cli login'")
		if err != nil {
			return nil, "", err
		}
		return s.explicitDPoPSigner, jkt, nil
	}
	if s.dpopKeyFile != "" {
		signer, err := LoadDPoPKeyFile(s.dpopKeyFile)
		if err != nil {
			return nil, "", fmt.Errorf("auth: stored DPoP session could not load %s (%w); re-run 'chef-cli login'", pkgauth.EnvAuthDPoPKeyFile, err)
		}
		jkt, err := verifyDPoPThumbprintMatch(signer, creds.DPoPThumbprint, fmt.Sprintf("auth: %s does not match stored session DPoP thumbprint; check %s or re-run 'chef-cli login'", pkgauth.EnvAuthDPoPKeyFile, pkgauth.EnvAuthDPoPKeyFile))
		if err != nil {
			return nil, "", err
		}
		return signer, jkt, nil
	}
	if creds.DPoPKeySource == DPoPKeySourceFile {
		return nil, "", fmt.Errorf("auth: stored DPoP session requires %s; set %s or re-run 'chef-cli login'", pkgauth.EnvAuthDPoPKeyFile, pkgauth.EnvAuthDPoPKeyFile)
	}
	return nil, "", errors.New("auth: stored DPoP session is missing its bound private key; re-run 'chef-cli login'")
}
