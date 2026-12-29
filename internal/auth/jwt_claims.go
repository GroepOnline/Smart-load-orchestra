package auth

import (
	"fmt"
	"slices"
	"strings"

	authgo "github.com/GroepOnline/chefgroep-auth/packages/auth-go"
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
// claim parsing via the shared auth-go contract.
func parseConfirmationClaim(raw any) (string, error) {
	jkt, err := authgo.ParseConfirmationClaim(raw)
	if err != nil {
		return "", fmt.Errorf("%w: %v", ErrToken, err)
	}
	return jkt, nil
}

// tokenActorClaim extracts the RFC 8693 Section 4.1 delegated actor (`act`)
// claim chain when present, failing closed on malformed chains or depth > 4.
func tokenActorClaim(tok jwt.Token) (*ActorClaim, error) {
	raw, ok := tok.Field("act")
	if !ok {
		return nil, nil
	}
	return parseActClaim(raw)
}

func parseActClaim(raw any) (*ActorClaim, error) {
	act, err := authgo.ParseActClaim(raw)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrToken, err)
	}
	return act, nil
}
