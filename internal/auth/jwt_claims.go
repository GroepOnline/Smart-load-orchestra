package auth

import (
	"fmt"
	"slices"
	"strings"
	"unicode"

	"github.com/lestrrat-go/jwx/v4/jwt"
)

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

// tokenConfirmationJKT extracts the RFC 7800/9449 cnf.jkt JWK thumbprint claim
// when present. Omitted cnf stays unbound; any present cnf that is not a
// single valid jkt member fails closed with ErrToken.
func tokenConfirmationJKT(tok jwt.Token) (string, error) {
	raw, ok := tok.Field("cnf")
	if !ok {
		return "", nil
	}
	return parseConfirmationClaim(raw)
}

// parseConfirmationClaim enforces fail-closed RFC 7800/8705/9449 confirmation
// claim parsing for a present cnf value. Only a JSON object containing a
// single non-empty, whitespace-free string "jkt" member is accepted; null,
// non-objects, empty objects, invalid jkt values, and unsupported confirmation
// methods (such as x5t#S256, jwk, jwe, kid, jku) fail closed with ErrToken.
func parseConfirmationClaim(raw any) (string, error) {
	cnf, ok := raw.(map[string]any)
	if !ok || cnf == nil {
		return "", fmt.Errorf("%w: malformed cnf claim", ErrToken)
	}
	if len(cnf) == 0 {
		return "", fmt.Errorf("%w: empty cnf claim", ErrToken)
	}
	rawJKT, hasJKT := cnf["jkt"]
	if !hasJKT || len(cnf) != 1 {
		return "", fmt.Errorf("%w: unsupported cnf confirmation method", ErrToken)
	}
	jkt, ok := rawJKT.(string)
	if !ok {
		return "", fmt.Errorf("%w: malformed cnf.jkt claim", ErrToken)
	}
	if jkt == "" || strings.IndexFunc(jkt, unicode.IsSpace) >= 0 {
		return "", fmt.Errorf("%w: invalid cnf.jkt claim", ErrToken)
	}
	return jkt, nil
}
