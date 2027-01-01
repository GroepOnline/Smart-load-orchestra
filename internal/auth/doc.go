// Package auth owns authentication adapters.
//
// Plane 2 (/v1/node/*) verifies locally issued JWTs against a remote JWKS
// document via Verifier: signature, audience, injected clock and the Class-C
// exp-iat bound, plus the jwt.sub == path.sysId binding through
// NodeAuthenticator. Planes 1 and 3 use IntrospectingAuthenticator: a
// configured introspection endpoint is authoritative, mutating requests fail
// closed (503) when it is unavailable, and read-only requests stay locally
// verifiable through the same Verifier. SecretRef resolution lives in
// Resolver with env, root-confined file, and custom provider backends;
// resolved material can only leave through the explicit Reveal methods.
// Every outbound call goes through an internal/httpclient client so the
// mandatory User-Agent is always set. All thresholds arrive through config
// structs — nothing is hardcoded.
//
// Subpackage boundaries:
//   - internal/auth/credstore: interactive OAuth session persistence (OS
//     keychain and opt-in 0600 file store), re-exported at the root facade.
//   - Planned extractions behind root facades: dpop, revocation, oauth, secrets.
package auth
