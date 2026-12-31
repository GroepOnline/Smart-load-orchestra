package auth

import (
	"crypto"
	"crypto/rand"
	"fmt"
	"io"
	"net/url"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/tokenlifecycle"
	pkgauth "github.com/GroepOnline/Smart-load-orchestra/pkg/auth"
)

const maxIntrospectKeyIDLen = 128

type validatedIntrospectClientAuth struct {
	method            string
	basicHdr          string
	secrets           []string
	assertionSigner   crypto.Signer
	assertionAudience string
	assertionTTL      time.Duration
	rng               io.Reader
}

func validateIntrospectPrivateKeyJWT(cfg IntrospectorConfig) (validatedIntrospectClientAuth, error) {
	if err := checkIntrospectPrivateKeyJWTPreconditions(cfg); err != nil {
		return validatedIntrospectClientAuth{}, err
	}
	signer, err := pkgauth.ResolveAssertionSigner(cfg.PrivateKey, cfg.PrivateKeyPEM)
	if err != nil {
		return validatedIntrospectClientAuth{}, err
	}
	ttl := cfg.AssertionTTL
	if ttl == 0 {
		ttl = pkgauth.DefaultClientAssertionLifetime
	}
	if ttl < 0 || ttl > pkgauth.MaxClientAssertionLifetime {
		return validatedIntrospectClientAuth{}, fmt.Errorf("auth: introspection assertion_ttl must be between 1ns and %s", pkgauth.MaxClientAssertionLifetime)
	}
	aud := strings.TrimSpace(cfg.AssertionAudience)
	if aud == "" {
		aud = cfg.URL
	}
	if strings.ContainsAny(aud, "\r\n\x00") {
		return validatedIntrospectClientAuth{}, fmt.Errorf("auth: introspection assertion_audience must not contain CR, LF, or NUL")
	}
	rng := cfg.Rand
	if rng == nil {
		rng = rand.Reader
	}
	return validatedIntrospectClientAuth{
		method:            IntrospectAuthMethodPrivateKeyJWT,
		secrets:           collectPEMRedactionSecrets(cfg.PrivateKeyPEM),
		assertionSigner:   signer,
		assertionAudience: aud,
		assertionTTL:      ttl,
		rng:               rng,
	}, nil
}

func checkIntrospectPrivateKeyJWTPreconditions(cfg IntrospectorConfig) error {
	if strings.TrimSpace(cfg.ClientID) == "" {
		return fmt.Errorf("auth: introspection private_key_jwt requires client_id")
	}
	if cfg.ClientSecret != "" {
		return fmt.Errorf("auth: introspection private_key_jwt cannot be combined with client_secret")
	}
	if len(cfg.Headers.Values("Authorization")) > 0 {
		return fmt.Errorf("auth: introspection Authorization header conflicts with client credentials")
	}
	if isLegacyIntrospectURL(cfg.URL) {
		return fmt.Errorf("auth: introspection private_key_jwt is not supported with legacy /v1/introspect endpoints")
	}
	return validateIntrospectKeyID(cfg.KeyID)
}

func collectPEMRedactionSecrets(pemBytes []byte) []string {
	if len(pemBytes) == 0 {
		return nil
	}
	rawPEM := string(pemBytes)
	secrets := []string{rawPEM}
	if trimmed := strings.TrimSpace(rawPEM); trimmed != "" && trimmed != rawPEM {
		secrets = append(secrets, trimmed)
	}
	return secrets
}

func validateIntrospectKeyID(kid string) error {
	if kid == "" || strings.TrimSpace(kid) != kid {
		return fmt.Errorf("auth: introspection private_key_jwt requires non-empty key_id without leading/trailing whitespace")
	}
	if len(kid) > maxIntrospectKeyIDLen {
		return fmt.Errorf("auth: introspection key_id must not exceed %d characters", maxIntrospectKeyIDLen)
	}
	if strings.ContainsAny(kid, "\r\n\x00") {
		return fmt.Errorf("auth: introspection key_id must not contain CR, LF, or NUL")
	}
	return nil
}

func isLegacyIntrospectURL(rawURL string) bool {
	u, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil {
		return false
	}
	return strings.HasSuffix(strings.TrimRight(u.Path, "/"), "/v1/introspect")
}

func hasPrivateKeyJWTFields(cfg IntrospectorConfig) bool {
	return cfg.PrivateKey != nil || len(cfg.PrivateKeyPEM) > 0 || cfg.KeyID != "" ||
		cfg.AssertionAudience != "" || cfg.AssertionTTL != 0
}

func (i *Introspector) applyPrivateKeyJWTForm(form url.Values) (string, error) {
	assertion, err := pkgauth.SignClientAssertion(
		i.assertionSigner,
		i.cfg.KeyID,
		i.cfg.ClientID,
		i.assertionAudience,
		i.cfg.Now(),
		i.assertionTTL,
		i.rng,
	)
	if err != nil {
		return "", fmt.Errorf("%w: %w", ErrIntrospectionUnavailable, i.redactErrorWithExtra(err))
	}
	form.Set("client_id", i.cfg.ClientID)
	form.Set("client_assertion_type", pkgauth.JWTBearerAssertionType)
	form.Set("client_assertion", assertion)
	return assertion, nil
}

func (i *Introspector) redactErrorWithExtra(err error, extra ...string) error {
	msg := err.Error()
	for _, secret := range i.redactSecrets {
		if secret != "" {
			msg = strings.ReplaceAll(msg, secret, "[redacted]")
		}
	}
	for _, secret := range extra {
		if secret != "" {
			msg = strings.ReplaceAll(msg, secret, "[redacted]")
			if escaped := url.QueryEscape(secret); escaped != "" && escaped != secret {
				msg = strings.ReplaceAll(msg, escaped, "[redacted]")
			}
		}
	}
	return &tokenlifecycle.RedactedError{Msg: msg, Cause: err}
}
