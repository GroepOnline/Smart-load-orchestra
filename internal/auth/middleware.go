package auth

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"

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
// subject must equal the request's bound subject (jwt.sub == path.sysId).
type NodeAuthenticator struct {
	// Verifier performs the local JWKS JWT verification.
	Verifier *Verifier
	// Subject extracts the path-bound subject, e.g. PathValueSubject("sysId").
	// Nil means no subject binding.
	Subject SubjectExtractor
}

// NewNodeAuthenticator validates the authenticator configuration.
func NewNodeAuthenticator(verifier *Verifier, subject SubjectExtractor) (*NodeAuthenticator, error) {
	if verifier == nil {
		return nil, fmt.Errorf("auth: node verifier is required")
	}
	return &NodeAuthenticator{Verifier: verifier, Subject: subject}, nil
}

// Authenticate implements Authenticator.
func (a *NodeAuthenticator) Authenticate(ctx context.Context, r *http.Request, token string) (*Principal, error) {
	expected := ""
	if a.Subject != nil {
		subject, err := a.Subject(r)
		if err != nil {
			if errors.Is(err, ErrSubjectMismatch) {
				return nil, err
			}
			return nil, fmt.Errorf("%w: %w", ErrToken, err)
		}
		if subject == "" {
			return nil, fmt.Errorf("%w: bound subject is empty", ErrSubjectMismatch)
		}
		expected = subject
	}
	p, err := a.Verifier.Verify(ctx, token, expected)
	if err != nil {
		return nil, err
	}
	p.Method = MethodNodeJWT
	return p, nil
}

// problem is the RFC 9457 body shared with the generated API contracts
// (Problem: type, title, status, detail?, instance?, code?).
type problem struct {
	Type   string  `json:"type"`
	Title  string  `json:"title"`
	Status int     `json:"status"`
	Detail *string `json:"detail,omitempty"`
	Code   *string `json:"code,omitempty"`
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
	body := problem{
		Type:   "about:blank",
		Title:  http.StatusText(status),
		Status: status,
		Code:   &code,
	}
	if detail != "" {
		body.Detail = &detail
	}
	w.Header().Set("Content-Type", "application/problem+json")
	if status == http.StatusUnauthorized {
		w.Header().Set("WWW-Authenticate", "Bearer"+BearerChallenge(err))
	}
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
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
