package auth

import (
	"errors"
	"net/http"
)

var (
	// ErrMissingToken indicates the request carried no bearer credentials.
	ErrMissingToken = errors.New("auth: missing bearer token")
	// ErrMalformedToken indicates the Authorization header is not a valid bearer credential.
	ErrMalformedToken = errors.New("auth: malformed bearer token")
	// ErrToken indicates a token failed verification or claim validation.
	ErrToken = errors.New("auth: token verification failed")
	// ErrTokenExpired indicates a token whose exp claim is in the past.
	ErrTokenExpired = errors.New("auth: token expired")
	// ErrTokenTTLExceeded indicates exp-iat exceeds the policy maximum.
	ErrTokenTTLExceeded = errors.New("auth: token TTL exceeds policy maximum")
	// ErrSubjectMismatch indicates the token subject does not match the subject bound to the request path.
	ErrSubjectMismatch = errors.New("auth: token subject does not match request subject")
	// ErrTokenInactive indicates the introspection endpoint reported the token as inactive.
	ErrTokenInactive = errors.New("auth: token inactive")
	// ErrJWKSUnavailable indicates the JWKS document could not be retrieved at all.
	ErrJWKSUnavailable = errors.New("auth: JWKS source unavailable")
	// ErrIntrospectionUnavailable indicates the configured introspection endpoint
	// is unreachable, timed out, or answered a non-2xx status. Mutating requests
	// fail closed with 503 when this surfaces.
	ErrIntrospectionUnavailable = errors.New("auth: introspection endpoint unavailable")
	// ErrUnknownSecretProvider indicates a SecretRef named a provider no backend handles.
	ErrUnknownSecretProvider = errors.New("auth: unknown secret provider")
	// ErrInvalidSecretRef indicates a SecretRef is missing mandatory fields.
	ErrInvalidSecretRef = errors.New("auth: invalid secret reference")
	// ErrSecretBindingDenied indicates the caller binding is not in allowed_bindings.
	ErrSecretBindingDenied = errors.New("auth: secret binding not allowed")
	// ErrSecretNotFound indicates the backend has no value for the external URI.
	ErrSecretNotFound = errors.New("auth: secret not found")
)

// StatusCode maps an authentication or secret-resolution error to the HTTP
// status the API must return. Unknown causes map to 401 (fail closed: the
// request is not authenticated).
func StatusCode(err error) int {
	switch {
	case errors.Is(err, ErrSubjectMismatch), errors.Is(err, ErrSecretBindingDenied):
		return http.StatusForbidden
	case errors.Is(err, ErrJWKSUnavailable), errors.Is(err, ErrIntrospectionUnavailable):
		return http.StatusServiceUnavailable
	default:
		return http.StatusUnauthorized
	}
}

// ProblemCode maps an error to the machine-readable code carried in the
// problem+json response body.
func ProblemCode(err error) string {
	for sentinel, code := range map[error]string{
		ErrMissingToken:             "missing_token",
		ErrMalformedToken:           "malformed_token",
		ErrTokenExpired:             "token_expired",
		ErrTokenTTLExceeded:         "token_ttl_exceeded",
		ErrSubjectMismatch:          "subject_mismatch",
		ErrTokenInactive:            "token_inactive",
		ErrJWKSUnavailable:          "jwks_unavailable",
		ErrIntrospectionUnavailable: "introspection_unavailable",
		ErrUnknownSecretProvider:    "unknown_secret_provider",
		ErrInvalidSecretRef:         "invalid_secret_ref",
		ErrSecretBindingDenied:      "secret_binding_denied",
		ErrSecretNotFound:           "secret_not_found",
	} {
		if errors.Is(err, sentinel) {
			return code
		}
	}
	return "unauthenticated"
}

// BearerChallenge builds the WWW-Authenticate parameter token for a 401 per
// RFC 6750: no error attribute for absent credentials, invalid_request for
// malformed syntax, invalid_token for failed verification.
func BearerChallenge(err error) string {
	switch {
	case errors.Is(err, ErrMissingToken):
		return ""
	case errors.Is(err, ErrMalformedToken):
		return ` error="invalid_request"`
	default:
		return ` error="invalid_token"`
	}
}
