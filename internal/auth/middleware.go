package auth

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/problem"
	"github.com/GroepOnline/Smart-load-orchestra/internal/observability"
)

// SubjectExtractor returns the non-empty subject a request must authenticate
// as. Returning an empty string or an error fails closed.
type SubjectExtractor func(r *http.Request) (string, error)

// PathValueSubject binds the expected subject to a {name} path parameter
// (plane-2 routes carry {sysId}). Missing or empty path values fail closed.
func PathValueSubject(name string) SubjectExtractor {
	return func(r *http.Request) (string, error) {
		if name == "" {
			return "", fmt.Errorf("%w: empty path parameter name", ErrSubjectMismatch)
		}
		value := r.PathValue(name)
		if value == "" {
			return "", fmt.Errorf("%w: missing path parameter %q", ErrSubjectMismatch, name)
		}
		return value, nil
	}
}

// Authenticator verifies one request's bearer token and returns its
// principal. Per-plane implementations (NodeAuthenticator for plane 2,
// IntrospectingAuthenticator for planes 1/3) decide which mechanism runs.
type Authenticator interface {
	Authenticate(ctx context.Context, r *http.Request, token string) (*Principal, error)
}

// AuthenticatorFunc adapts a function to Authenticator.
type AuthenticatorFunc func(ctx context.Context, r *http.Request, token string) (*Principal, error)

// Authenticate implements Authenticator.
func (f AuthenticatorFunc) Authenticate(ctx context.Context, r *http.Request, token string) (*Principal, error) {
	return f(ctx, r, token)
}

// NodeAuthenticator authenticates plane 2: a locally verified JWT whose
// subject must equal the request's bound subject (jwt.sub == path.sysId),
// optionally backed by RFC 7662 token introspection and a bounded short-TTL
// positive cache when CHEF_AUTH_INTROSPECT_URL is configured.
type NodeAuthenticator struct {
	// Verifier performs the local JWKS JWT verification.
	Verifier *Verifier
	// Subject extracts the path-bound subject, e.g. PathValueSubject("sysId").
	// Nil means no subject binding.
	Subject SubjectExtractor
	// Introspector, when non-nil, enforces live token revocation via RFC 7662.
	Introspector *Introspector
	// Cache, when non-nil, caches positive introspection results by SHA-256
	// token digest for routine requests.
	Cache *IntrospectionCache
	// BypassCache reports whether a request must skip the positive cache and
	// perform live introspection (e.g. credential, presign, and ticket routes).
	BypassCache func(*http.Request) bool
}

// NewNodeAuthenticator validates the authenticator configuration.
func NewNodeAuthenticator(verifier *Verifier, subject SubjectExtractor) (*NodeAuthenticator, error) {
	if verifier == nil {
		return nil, fmt.Errorf("auth: node verifier is required")
	}
	return &NodeAuthenticator{Verifier: verifier, Subject: subject}, nil
}

// NewNodeAuthenticatorWithIntrospection constructs a NodeAuthenticator that
// validates JWTs locally via JWKS and, when intro is non-nil, enforces token
// revocation using optional positive caching and route-level cache bypass.
func NewNodeAuthenticatorWithIntrospection(
	verifier *Verifier,
	subject SubjectExtractor,
	intro *Introspector,
	cache *IntrospectionCache,
	bypass func(*http.Request) bool,
) (*NodeAuthenticator, error) {
	a, err := NewNodeAuthenticator(verifier, subject)
	if err != nil {
		return nil, err
	}
	a.Introspector = intro
	a.Cache = cache
	a.BypassCache = bypass
	return a, nil
}

// Authenticate implements Authenticator.
func (a *NodeAuthenticator) Authenticate(ctx context.Context, r *http.Request, token string) (*Principal, error) {
	expected, err := a.expectedSubject(r)
	if err != nil {
		return nil, err
	}
	local, err := a.Verifier.Verify(ctx, token, expected)
	if err != nil {
		return nil, err
	}
	local.Method = MethodNodeJWT
	if a.Introspector == nil {
		return local, nil
	}
	return a.authenticateWithIntrospection(ctx, r, token, local)
}

func (a *NodeAuthenticator) expectedSubject(r *http.Request) (string, error) {
	if a.Subject == nil {
		return "", nil
	}
	subject, err := a.Subject(r)
	if err != nil {
		if errors.Is(err, ErrSubjectMismatch) {
			return "", err
		}
		return "", fmt.Errorf("%w: %w", ErrToken, err)
	}
	if subject == "" {
		return "", fmt.Errorf("%w: bound subject is empty", ErrSubjectMismatch)
	}
	return subject, nil
}

func (a *NodeAuthenticator) authenticateWithIntrospection(
	ctx context.Context,
	r *http.Request,
	token string,
	local *Principal,
) (*Principal, error) {
	bypass := r == nil || (a.BypassCache != nil && a.BypassCache(r))
	if !bypass {
		if cached, hit, err := a.cachedNodePrincipal(ctx, token, local.Subject); hit {
			return cached, err
		}
	}
	introPrincipal, err := a.Introspector.Introspect(ctx, token)
	switch {
	case err == nil:
		return a.finishIntrospectedPrincipal(token, local, introPrincipal, bypass)
	case errors.Is(err, ErrTokenInactive):
		a.Cache.Evict(token)
		return nil, err
	case errors.Is(err, ErrIntrospectionUnavailable):
		if r == nil || isMutating(r.Method) {
			return nil, err
		}
		return local, nil
	default:
		return nil, err
	}
}

func (a *NodeAuthenticator) cachedNodePrincipal(ctx context.Context, token, expectedSub string) (*Principal, bool, error) {
	cached, ok := a.Cache.Get(ctx, token)
	if !ok {
		return nil, false, nil
	}
	if cached.Subject != expectedSub {
		a.Cache.Evict(token)
		return nil, true, fmt.Errorf("%w: cached introspection subject mismatch", ErrSubjectMismatch)
	}
	return cached, true, nil
}

func (a *NodeAuthenticator) finishIntrospectedPrincipal(
	token string,
	local, introPrincipal *Principal,
	bypass bool,
) (*Principal, error) {
	if introPrincipal.Subject != local.Subject {
		return nil, fmt.Errorf("%w: introspection subject mismatch", ErrSubjectMismatch)
	}
	if !local.ExpiresAt.IsZero() && (introPrincipal.ExpiresAt.IsZero() || local.ExpiresAt.Before(introPrincipal.ExpiresAt)) {
		introPrincipal.ExpiresAt = local.ExpiresAt
	}
	if !bypass {
		a.Cache.Set(token, introPrincipal)
	}
	return introPrincipal, nil
}

// bearerToken extracts the RFC 6750 bearer credential from Authorization.
func bearerToken(r *http.Request) (string, error) {
	header := r.Header.Get("Authorization")
	if header == "" {
		return "", ErrMissingToken
	}
	scheme, token, found := strings.Cut(header, " ")
	if !found || !strings.EqualFold(scheme, "Bearer") || token == "" || strings.ContainsAny(token, " \t") {
		return "", ErrMalformedToken
	}
	return token, nil
}

// writeProblem renders a problem+json rejection without leaking wrapped
// internals; the detail field carries only the sentinel's safe message.
func writeProblem(w http.ResponseWriter, err error) {
	status := StatusCode(err)
	code := ProblemCode(err)
	detail := ""
	for _, sentinel := range []error{
		ErrMissingToken, ErrMalformedToken, ErrTokenExpired,
		ErrTokenTTLExceeded, ErrSubjectMismatch, ErrTokenInactive,
		ErrJWKSUnavailable, ErrIntrospectionUnavailable, ErrToken,
	} {
		if errors.Is(err, sentinel) {
			detail = sentinel.Error()
			break
		}
	}
	if status == http.StatusUnauthorized {
		w.Header().Set("WWW-Authenticate", "Bearer"+BearerChallenge(err))
	}
	problem.Write(w, problem.Problem{
		Title:  http.StatusText(status),
		Status: status,
		Detail: detail,
		Code:   code,
	})
}

// RequireAuthentication wraps next with plane-aware bearer authentication:
// it extracts the token, delegates verification to the mounted plane's
// Authenticator, attaches the resulting Principal to the request context,
// and answers unauthenticated or mismatched requests with problem+json
// (401 / 403 / 503).
func RequireAuthentication(a Authenticator, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		token, err := bearerToken(r)
		if err != nil {
			writeProblem(w, err)
			return
		}
		principal, err := a.Authenticate(r.Context(), r, token)
		if err != nil {
			writeProblem(w, err)
			return
		}
		ctx := WithPrincipal(r.Context(), principal)
		// Tag the request-scoped error tracker with the verified identity so
		// production events can be grouped per caller without exposing tokens.
		observability.SetUserContext(ctx, principal.Subject, string(principal.Method))
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}
