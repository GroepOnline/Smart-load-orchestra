package auth

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/problem"
)

const serviceSubjectPrefix = "service:"

// NormalizeNodeSubject canonicalizes a plane-2 node JWT subject.
// chefgroep-auth mints OAuth 2.1 private_key_jwt / client_credentials service
// tokens with sub "service:<client_id>" (e.g. "service:sys_<ULID>"), whereas
// Orchestra system records and path parameters use the canonical "sys_<ULID>".
//
// It strips a single "service:" prefix ONLY when the remainder is a valid
// system entity ID. Empty/whitespace subjects, bare "service:", and double
// "service:service:..." prefixes fail closed (returning "", false).
func NormalizeNodeSubject(sub string) (string, bool) {
	if strings.TrimSpace(sub) == "" {
		return "", false
	}
	rest, hasPrefix := strings.CutPrefix(sub, serviceSubjectPrefix)
	if !hasPrefix {
		return sub, true
	}
	if strings.TrimSpace(rest) == "" || strings.HasPrefix(rest, serviceSubjectPrefix) {
		return "", false
	}
	if domain.ValidateEntityID(domain.KindSystem, rest) == nil {
		return rest, true
	}
	return sub, true
}

// UserContextHook tags a request context (e.g. an error-tracking scope) with
// the verified principal's non-secret subject and authentication method.
type UserContextHook func(ctx context.Context, userID, authMethod string)

var userContextHook atomic.Pointer[UserContextHook]

// SetUserContextHook registers an optional process-wide callback invoked by
// RequireAuthentication after attaching a verified Principal to the request
// context. Passing nil disables tagging. It returns the previous hook.
func SetUserContextHook(fn UserContextHook) UserContextHook {
	var next *UserContextHook
	if fn != nil {
		hook := fn
		next = &hook
	}
	prev := userContextHook.Swap(next)
	if prev == nil {
		return nil
	}
	return *prev
}

// TagUserContext invokes the registered UserContextHook (if any) with the
// verified principal's non-secret subject and authentication method.
func TagUserContext(ctx context.Context, userID, authMethod string) {
	if hook := userContextHook.Load(); hook != nil && *hook != nil {
		(*hook)(ctx, userID, authMethod)
	}
}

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
	// DPoP optionally verifies RFC 9449 DPoP proofs when tokens carry cnf.jkt.
	DPoP *DPoPVerifier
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
		if r == nil {
			return nil, fmt.Errorf("%w: request is nil", ErrToken)
		}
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
	p, err := a.Verifier.Verify(ctx, token, "")
	if err != nil {
		return nil, err
	}
	normalizedSub, ok := NormalizeNodeSubject(p.Subject)
	if !ok {
		return nil, fmt.Errorf("%w: invalid node subject", ErrSubjectMismatch)
	}
	if expected != "" && normalizedSub != expected {
		return nil, fmt.Errorf("%w: path %q", ErrSubjectMismatch, expected)
	}
	p.Subject = normalizedSub
	p.Method = MethodNodeJWT
	if err := verifyRequestDPoP(r, token, p, a.DPoP); err != nil {
		return nil, err
	}
	return p, nil
}

const (
	authSchemeBearer = "Bearer"
	authSchemeDPoP   = "DPoP"
	// Canonical MIME header keys for direct http.Header map lookups without
	// per-request textproto.CanonicalMIMEHeaderKey allocations/scans.
	headerKeyAuthorization = "Authorization"
	headerKeyDPoP          = "Dpop"
)

type authCredential struct {
	scheme    string
	token     string
	dpopProof string
}

// extractAuthCredential parses RFC 6750 Bearer or RFC 9449 DPoP credentials
// from Authorization and validates the optional/required single DPoP header.
func extractAuthCredential(r *http.Request) (authCredential, error) {
	authValues := r.Header[headerKeyAuthorization]
	if len(authValues) == 0 || (len(authValues) == 1 && authValues[0] == "") {
		return authCredential{}, ErrMissingToken
	}
	if len(authValues) > 1 {
		return authCredential{}, ErrMalformedToken
	}
	scheme, token, found := strings.Cut(authValues[0], " ")
	if !found || token == "" || strings.ContainsAny(token, " \t") {
		return authCredential{}, ErrMalformedToken
	}
	dpopValues := r.Header[headerKeyDPoP]
	if len(dpopValues) > 1 {
		return authCredential{}, ErrDuplicateDPoPProof
	}
	switch {
	case strings.EqualFold(scheme, authSchemeBearer):
		return authCredential{scheme: authSchemeBearer, token: token}, nil
	case strings.EqualFold(scheme, authSchemeDPoP):
		if len(dpopValues) == 0 {
			return authCredential{}, ErrMissingDPoPProof
		}
		proof := strings.TrimSpace(dpopValues[0])
		if proof == "" {
			return authCredential{}, ErrMissingDPoPProof
		}
		if strings.ContainsAny(proof, " \t\r\n,") {
			return authCredential{}, ErrInvalidDPoPProof
		}
		return authCredential{scheme: authSchemeDPoP, token: token, dpopProof: proof}, nil
	default:
		return authCredential{}, ErrMalformedToken
	}
}

// verifyRequestDPoP enforces strict scheme parity between Authorization and
// Principal.ConfirmationJKT and validates the DPoP proof when present.
func verifyRequestDPoP(r *http.Request, token string, principal *Principal, verifier *DPoPVerifier) error {
	if r == nil {
		if principal != nil && principal.ConfirmationJKT != "" {
			return ErrDPoPRequired
		}
		return nil
	}
	if len(r.Header[headerKeyAuthorization]) == 0 {
		if principal != nil && principal.ConfirmationJKT != "" {
			return ErrDPoPRequired
		}
		return nil
	}
	cred, err := extractAuthCredential(r)
	if err != nil {
		return err
	}
	if err := enforceSchemeParity(cred.scheme, principal); err != nil {
		return err
	}
	if cred.scheme != authSchemeDPoP {
		return nil
	}
	if verifier == nil {
		return fmt.Errorf("%w: DPoP verifier is not configured", ErrInvalidDPoPProof)
	}
	return verifier.VerifyProof(r, cred.dpopProof, token, principal.ConfirmationJKT)
}

func enforceSchemeParity(scheme string, principal *Principal) error {
	bound := principal != nil && principal.ConfirmationJKT != ""
	if scheme == authSchemeBearer && bound {
		return ErrDPoPRequired
	}
	if scheme == authSchemeDPoP && !bound {
		return ErrDPoPUnboundToken
	}
	return nil
}

var safeProblemSentinels = []error{
	ErrMissingToken, ErrMalformedToken, ErrTokenExpired,
	ErrTokenTTLExceeded, ErrSubjectMismatch, ErrTokenInactive,
	ErrTokenRevoked, ErrMissingDPoPProof, ErrDuplicateDPoPProof,
	ErrInvalidDPoPProof, ErrDPoPProofReplayed, ErrDPoPReplayUnavailable,
	ErrDPoPReplayCapacityExceeded, ErrDPoPBindingMismatch,
	ErrDPoPRequired, ErrDPoPUnboundToken,
	ErrJWKSUnavailable, ErrIntrospectionUnavailable, ErrToken,
}

// writeProblem renders a problem+json rejection without leaking wrapped
// internals; the detail field carries only the sentinel's safe message.
func writeProblem(w http.ResponseWriter, err error) {
	status := StatusCode(err)
	code := ProblemCode(err)
	detail := ""
	for _, sentinel := range safeProblemSentinels {
		if errors.Is(err, sentinel) {
			detail = sentinel.Error()
			break
		}
	}
	if errors.Is(err, ErrDPoPReplayUnavailable) || errors.Is(err, ErrDPoPReplayCapacityExceeded) {
		w.Header().Set("Retry-After", "1")
	}
	if status == http.StatusUnauthorized {
		for _, challenge := range WWWAuthenticateChallenges(err) {
			w.Header().Add("WWW-Authenticate", challenge)
		}
	}
	problem.Write(w, problem.Problem{
		Title:  http.StatusText(status),
		Status: status,
		Detail: detail,
		Code:   code,
	})
}

// RequireAuthentication wraps next with plane-aware Bearer and DPoP
// authentication: it extracts the credential, delegates verification to the
// mounted plane's Authenticator, enforces scheme parity, attaches the resulting
// Principal to the request context, and answers unauthenticated or mismatched
// requests with problem+json (401 / 403 / 503).
func RequireAuthentication(a Authenticator, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cred, err := extractAuthCredential(r)
		if err != nil {
			writeProblem(w, err)
			return
		}
		principal, err := a.Authenticate(r.Context(), r, cred.token)
		if err != nil {
			writeProblem(w, err)
			return
		}
		if err := enforceSchemeParity(cred.scheme, principal); err != nil {
			writeProblem(w, err)
			return
		}
		ctx := WithPrincipal(r.Context(), principal)
		// Tag the request-scoped error tracker with the verified identity when
		// a server hook is registered, without exposing tokens.
		if hook := userContextHook.Load(); hook != nil && *hook != nil {
			(*hook)(ctx, principal.Subject, string(principal.Method))
		}
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}
