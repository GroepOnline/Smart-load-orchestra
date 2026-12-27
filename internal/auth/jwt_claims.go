package auth

import (
	"fmt"
	"slices"
	"strings"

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
// when present. Malformed cnf structures or non-string/empty jkt values fail
// closed with ErrToken.
func tokenConfirmationJKT(tok jwt.Token) (string, error) {
	raw, ok := tok.Field("cnf")
	if !ok || raw == nil {
		return "", nil
	}
	cnf, ok := raw.(map[string]any)
	if !ok {
		return "", fmt.Errorf("%w: malformed cnf claim", ErrToken)
	}
	rawJKT, hasJKT := cnf["jkt"]
	if !hasJKT || rawJKT == nil {
		return "", nil
	}
	jkt, ok := rawJKT.(string)
	if !ok {
		return "", fmt.Errorf("%w: malformed cnf.jkt claim", ErrToken)
	}
	trimmed := strings.TrimSpace(jkt)
	if trimmed == "" || strings.ContainsAny(trimmed, " \t\r\n") {
		return "", fmt.Errorf("%w: invalid cnf.jkt claim", ErrToken)
	}
	return trimmed, nil
}
