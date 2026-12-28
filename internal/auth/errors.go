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
	// ErrTokenRevoked indicates the token subject or jti was revoked via push lifecycle webhook.
	ErrTokenRevoked = errors.New("auth: token revoked")
	// ErrMissingDPoPProof indicates an Authorization: DPoP request omitted the DPoP proof header.
	ErrMissingDPoPProof = errors.New("auth: missing DPoP proof")
	// ErrDuplicateDPoPProof indicates the request carried multiple DPoP headers.
	ErrDuplicateDPoPProof = errors.New("auth: duplicate DPoP header")
	// ErrInvalidDPoPProof indicates the DPoP proof failed syntax, signature, or claim verification.
	ErrInvalidDPoPProof = errors.New("auth: invalid DPoP proof")
	// ErrDPoPProofReplayed indicates the DPoP proof jti was already used within the replay window.
	ErrDPoPProofReplayed = errors.New("auth: DPoP proof replayed")
	// ErrDPoPReplayUnavailable indicates the distributed DPoP replay store is unreachable or timed out.
	ErrDPoPReplayUnavailable = errors.New("auth: DPoP replay store unavailable")
	// ErrDPoPReplayCapacityExceeded indicates a bounded local DPoP replay store is full with unexpired entries.
	ErrDPoPReplayCapacityExceeded = errors.New("auth: DPoP replay store capacity exceeded")
	// ErrDPoPBindingMismatch indicates the DPoP proof key thumbprint does not match the token cnf.jkt binding.
	ErrDPoPBindingMismatch = errors.New("auth: DPoP key binding mismatch")
	// ErrDPoPRequired indicates a cnf.jkt-bound token was presented without the DPoP scheme.
	ErrDPoPRequired = errors.New("auth: DPoP proof required for sender-constrained token")
	// ErrDPoPUnboundToken indicates an unbound token was presented under the DPoP scheme.
	ErrDPoPUnboundToken = errors.New("auth: token is not DPoP-bound")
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
	case errors.Is(err, ErrDPoPReplayCapacityExceeded):
		return http.StatusTooManyRequests
	case errors.Is(err, ErrJWKSUnavailable), errors.Is(err, ErrIntrospectionUnavailable), errors.Is(err, ErrDPoPReplayUnavailable):
		return http.StatusServiceUnavailable
	default:
		return http.StatusUnauthorized
	}
}

var problemCodeMappings = []struct {
	err  error
	code string
}{
	{ErrMissingToken, "missing_token"},
	{ErrMalformedToken, "malformed_token"},
	{ErrTokenExpired, "token_expired"},
	{ErrTokenTTLExceeded, "token_ttl_exceeded"},
	{ErrSubjectMismatch, "subject_mismatch"},
	{ErrTokenInactive, "token_inactive"},
	{ErrTokenRevoked, "token_revoked"},
	{ErrMissingDPoPProof, "missing_dpop_proof"},
	{ErrDuplicateDPoPProof, "duplicate_dpop_proof"},
	{ErrInvalidDPoPProof, "invalid_dpop_proof"},
	{ErrDPoPProofReplayed, "dpop_proof_replayed"},
	{ErrDPoPReplayUnavailable, "dpop_replay_unavailable"},
	{ErrDPoPReplayCapacityExceeded, "dpop_replay_capacity_exceeded"},
	{ErrDPoPBindingMismatch, "dpop_binding_mismatch"},
	{ErrDPoPRequired, "dpop_required"},
	{ErrDPoPUnboundToken, "dpop_unbound_token"},
	{ErrJWKSUnavailable, "jwks_unavailable"},
	{ErrIntrospectionUnavailable, "introspection_unavailable"},
	{ErrUnknownSecretProvider, "unknown_secret_provider"},
	{ErrInvalidSecretRef, "invalid_secret_ref"},
	{ErrSecretBindingDenied, "secret_binding_denied"},
	{ErrSecretNotFound, "secret_not_found"},
}

// ProblemCode maps an error to the machine-readable code carried in the
// problem+json response body.
func ProblemCode(err error) string {
	for _, entry := range problemCodeMappings {
		if errors.Is(err, entry.err) {
			return entry.code
		}
	}
	return "unauthenticated"
}

// DPoPAlgsParameter is the RFC 9449 §7.1 WWW-Authenticate algs parameter
// advertising supported DPoP proof signing algorithms.
const DPoPAlgsParameter = `algs="ES256 EdDSA"`

// BearerChallenge builds the WWW-Authenticate parameter token for a 401 per
// RFC 6750: no error attribute for absent credentials, invalid_request for
// malformed syntax or DPoP proof failures (RFC 6750 has no invalid_dpop_proof
// code), and invalid_token for failed token or binding verification.
func BearerChallenge(err error) string {
	switch {
	case errors.Is(err, ErrMissingToken):
		return ""
	case errors.Is(err, ErrMalformedToken),
		errors.Is(err, ErrMissingDPoPProof),
		errors.Is(err, ErrDuplicateDPoPProof),
		errors.Is(err, ErrInvalidDPoPProof),
		errors.Is(err, ErrDPoPProofReplayed):
		return ` error="invalid_request"`
	default:
		return ` error="invalid_token"`
	}
}

// DPoPChallenge builds the RFC 9449 §7.1 DPoP WWW-Authenticate challenge value.
func DPoPChallenge(err error) string {
	switch {
	case errors.Is(err, ErrMissingToken):
		return "DPoP " + DPoPAlgsParameter
	case errors.Is(err, ErrMalformedToken), errors.Is(err, ErrMissingDPoPProof), errors.Is(err, ErrDuplicateDPoPProof):
		return `DPoP ` + DPoPAlgsParameter + `, error="invalid_request"`
	case errors.Is(err, ErrInvalidDPoPProof), errors.Is(err, ErrDPoPProofReplayed):
		return `DPoP ` + DPoPAlgsParameter + `, error="invalid_dpop_proof"`
	default:
		return `DPoP ` + DPoPAlgsParameter + `, error="invalid_token"`
	}
}

// WWWAuthenticateChallenges returns the RFC 6750 / RFC 9449 WWW-Authenticate
// header values for an HTTP 401 response. DPoP-specific failures list the DPoP
// challenge first; missing or Bearer-level failures list Bearer first while
// always advertising DPoP algs="ES256 EdDSA".
func WWWAuthenticateChallenges(err error) []string {
	bearer := "Bearer" + BearerChallenge(err)
	dpop := DPoPChallenge(err)
	if isDPoPError(err) {
		return []string{dpop, bearer}
	}
	return []string{bearer, dpop}
}

func isDPoPError(err error) bool {
	return errors.Is(err, ErrMissingDPoPProof) ||
		errors.Is(err, ErrDuplicateDPoPProof) ||
		errors.Is(err, ErrInvalidDPoPProof) ||
		errors.Is(err, ErrDPoPProofReplayed) ||
		errors.Is(err, ErrDPoPBindingMismatch) ||
		errors.Is(err, ErrDPoPRequired) ||
		errors.Is(err, ErrDPoPUnboundToken)
}
