package auth

import (
	"context"
	"time"

	authgo "github.com/GroepOnline/chefgroep-auth/packages/auth-go"
)

// ActorClaim represents an RFC 8693 Section 4.1 delegated actor (`act`) chain.
type ActorClaim = authgo.ActorClaim

// Method identifies how a request's principal was established.
type Method string

const (
	// MethodNodeJWT marks a plane-2 JWT verified against the local JWKS.
	MethodNodeJWT Method = "node_jwt"
	// MethodLocalJWT marks a plane-1/3 JWT verified against the local JWKS.
	MethodLocalJWT Method = "local_jwt"
	// MethodIntrospection marks a token validated by the introspection endpoint.
	MethodIntrospection Method = "introspection"
)

// Principal is the verified identity attached to an authenticated request.
type Principal struct {
	// Subject is the token's verified sub claim.
	Subject string
	// Audience is the token's verified aud claim.
	Audience []string
	// Scopes is the token's granted scopes (empty for plane-2 node JWTs).
	Scopes []string
	// ConfirmationJKT is the RFC 7800/9449 cnf.jkt JWK thumbprint binding, when present.
	ConfirmationJKT string
	// Actor is the RFC 8693 Section 4.1 delegated actor chain, when present.
	Actor *ActorClaim
	// Method records which mechanism established this principal.
	Method Method
	// ExpiresAt is the token's expiry instant, when known.
	ExpiresAt time.Time
}

type principalKey struct{}

// WithPrincipal returns a context carrying the verified principal.
func WithPrincipal(ctx context.Context, p *Principal) context.Context {
	return context.WithValue(ctx, principalKey{}, p)
}

// PrincipalFromContext returns the principal attached by RequireAuthentication.
func PrincipalFromContext(ctx context.Context) (*Principal, bool) {
	p, ok := ctx.Value(principalKey{}).(*Principal)
	return p, ok
}
