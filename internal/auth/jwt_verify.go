package auth

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth/dpopfast"
	"github.com/lestrrat-go/jwx/v4/jwa"
	"github.com/lestrrat-go/jwx/v4/jws"
	"github.com/lestrrat-go/jwx/v4/jwt"
)

// peekProtectedHeader extracts the JWS protected algorithm and key ID without
// trusting any token content. Multi-signature and headerless tokens are rejected.
func peekProtectedHeader(raw string) (jwa.SignatureAlgorithm, string, error) {
	if algName, kid, ok := dpopfast.PeekCompactHeader(raw); ok {
		if alg, found := jwa.LookupSignatureAlgorithm(algName); found {
			return alg, kid, nil
		}
	}
	return peekProtectedHeaderSlow(raw)
}

func peekProtectedHeaderSlow(raw string) (jwa.SignatureAlgorithm, string, error) {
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

// Verify cryptographically verifies raw, validates standard claims against the
// configured audience/issuer and injected clock, bounds exp-iat to the Class-C
// maximum, and — when expectedSubject is non-empty — enforces that the token
// subject equals it (plane-2 jwt.sub == path.sysId). All failures are typed
// auth errors; invalid, expired, symmetric or unsigned tokens are rejected.
func (v *Verifier) Verify(ctx context.Context, raw, expectedSubject string) (*Principal, error) {
	return v.verify(ctx, raw, expectedSubject, nil)
}

func (v *Verifier) parseToken(ctx context.Context, raw string) (jwt.Token, error) {
	alg, kid, err := peekProtectedHeader(raw)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrToken, err)
	}
	if alg.IsSymmetric() || !v.isAllowedAlg(alg.String()) {
		return nil, fmt.Errorf("%w: disallowed JWS algorithm %q", ErrToken, alg.String())
	}
	set, err := v.keySet(ctx)
	if err != nil {
		return nil, err
	}
	if kid != "" {
		if _, found := set.LookupKeyID(kid); !found {
			if refreshed, ferr := v.refresh(ctx, kid); ferr == nil {
				set = refreshed
			}
		}
	}
	tok, err := jwt.ParseString(raw,
		jwt.WithKeySet(set),
		jwt.WithValidate(true),
		jwt.WithClock(jwt.ClockFunc(v.cfg.Now)),
		jwt.WithIssuer(v.cfg.Issuer),
	)
	if err != nil {
		if _, ok := errors.AsType[jwt.TokenExpiredError](err); ok {
			return nil, fmt.Errorf("%w", ErrTokenExpired)
		}
		return nil, fmt.Errorf("%w: %w", ErrToken, err)
	}
	return tok, nil
}

func (v *Verifier) verify(ctx context.Context, raw, expectedSubject string, extraDenylist *RevocationDenylist) (*Principal, error) {
	tok, err := v.parseToken(ctx, raw)
	if err != nil {
		return nil, err
	}
	aud, err := v.checkAudience(tok)
	if err != nil {
		return nil, err
	}
	exp, err := v.checkLifetime(tok)
	if err != nil {
		return nil, err
	}
	sub, err := v.checkSubject(tok, expectedSubject)
	if err != nil {
		return nil, err
	}
	if isTokenRevokedInAny(sub, tok, v.cfg.Denylist, extraDenylist) {
		return nil, fmt.Errorf("%w", ErrTokenRevoked)
	}
	jkt, err := tokenConfirmationJKT(tok)
	if err != nil {
		return nil, err
	}
	act, err := tokenActorClaim(tok)
	if err != nil {
		return nil, err
	}
	return &Principal{
		Subject:         sub,
		Audience:        aud,
		Scopes:          tokenScopes(tok),
		ConfirmationJKT: jkt,
		Actor:           act,
		Method:          MethodLocalJWT,
		ExpiresAt:       exp,
	}, nil
}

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
func (v *Verifier) checkLifetime(tok jwt.Token) (time.Time, error) {
	exp, hasExp := tok.Expiration()
	iat, hasIat := tok.IssuedAt()
	if !hasExp || !hasIat {
		return time.Time{}, fmt.Errorf("%w: exp and iat claims are required", ErrToken)
	}
	if iat.After(v.cfg.Now()) {
		return time.Time{}, fmt.Errorf("%w: iat claim is in the future", ErrToken)
	}
	if ttl := exp.Sub(iat); ttl <= 0 || ttl > v.cfg.MaxTokenTTL {
		return time.Time{}, fmt.Errorf("%w: %s exceeds %s", ErrTokenTTLExceeded, ttl, v.cfg.MaxTokenTTL)
	}
	return exp, nil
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
