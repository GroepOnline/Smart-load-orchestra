package auth

import (
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/lestrrat-go/jwx/v4/jwt"
)

// checkAudience enforces that at least one token aud claim matches the primary
// audience or a configured compatibility audience.
func (v *Verifier) checkAudience(tok jwt.Token) ([]string, error) {
	aud, hasAud := tok.Audience()
	if !hasAud || len(aud) == 0 || !hasAllowedAudience(aud, v.allowedAudiences) {
		return nil, fmt.Errorf("%w: audience mismatch", ErrToken)
	}
	return aud, nil
}

// checkLifetime enforces the required exp/iat claims, a non-future iat and the
// configured maximum token TTL.
func (v *Verifier) checkLifetime(tok jwt.Token) (time.Time, time.Time, error) {
	exp, hasExp := tok.Expiration()
	iat, hasIat := tok.IssuedAt()
	if !hasExp || !hasIat {
		return time.Time{}, time.Time{}, fmt.Errorf("%w: exp and iat claims are required", ErrToken)
	}
	if iat.After(v.cfg.Now()) {
		return time.Time{}, time.Time{}, fmt.Errorf("%w: iat claim is in the future", ErrToken)
	}
	if ttl := exp.Sub(iat); ttl <= 0 || ttl > v.cfg.MaxTokenTTL {
		return time.Time{}, time.Time{}, fmt.Errorf("%w: %s exceeds %s", ErrTokenTTLExceeded, ttl, v.cfg.MaxTokenTTL)
	}
	return exp, iat, nil
}

// checkSubject enforces the required sub claim and the caller's expectation.
func (v *Verifier) checkSubject(tok jwt.Token, expectedSubject string) (string, error) {
	sub, hasSub := tok.Subject()
	if !hasSub || sub == "" {
		return "", fmt.Errorf("%w: sub claim is required", ErrToken)
	}
	if expectedSubject != "" && sub != expectedSubject {
		return "", fmt.Errorf("%w: path %q", ErrSubjectMismatch, expectedSubject)
	}
	return sub, nil
}

// checkRevocation enforces both subject-level lifecycle revocations and the
// optional bounded subject/jti denylist.
func (v *Verifier) checkRevocation(tok jwt.Token, sub string, iat time.Time) error {
	if v.revocations != nil && v.revocations.IsRevoked(sub, iat) {
		return fmt.Errorf("%w: subject revoked", ErrTokenInactive)
	}
	if v.cfg.Denylist != nil {
		jti, _ := tok.JwtID()
		if v.cfg.Denylist.IsRevoked(sub, jti) {
			return fmt.Errorf("%w", ErrTokenRevoked)
		}
	}
	return nil
}

// tokenScopes reads a space-delimited or JSON-array "scope" claim when present.
func tokenScopes(tok jwt.Token) []string {
	raw, ok := tok.Field("scope")
	if !ok {
		return nil
	}
	switch scope := raw.(type) {
	case string:
		return strings.Fields(scope)
	case []string:
		return slices.Clone(scope)
	case []any:
		out := make([]string, 0, len(scope))
		for _, item := range scope {
			if s, ok := item.(string); ok && s != "" {
				out = append(out, s)
			}
		}
		return out
	default:
		return nil
	}
}
