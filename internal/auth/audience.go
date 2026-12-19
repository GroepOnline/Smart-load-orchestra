package auth

import (
	"fmt"
	"slices"
	"strings"
)

// normalizeAllowedAudiences validates a primary audience and optional
// compatibility audiences, returning a deduplicated allow-list. Wildcards and
// empty compatibility entries are rejected fail-closed.
func normalizeAllowedAudiences(primary string, compat []string, required bool) ([]string, error) {
	trimmedPrimary := strings.TrimSpace(primary)
	if trimmedPrimary == "" {
		if required {
			return nil, fmt.Errorf("auth: audience is required")
		}
		if len(compat) > 0 {
			return nil, fmt.Errorf("auth: primary audience is required when compatibility audiences are configured")
		}
		return nil, nil
	}
	if strings.Contains(trimmedPrimary, "*") {
		return nil, fmt.Errorf("auth: wildcard audience %q is not permitted", trimmedPrimary)
	}
	allowed := make([]string, 0, 1+len(compat))
	seen := make(map[string]struct{}, 1+len(compat))
	allowed = append(allowed, trimmedPrimary)
	seen[trimmedPrimary] = struct{}{}
	for _, raw := range compat {
		entry := strings.TrimSpace(raw)
		if entry == "" {
			return nil, fmt.Errorf("auth: compatibility audience must not be empty")
		}
		if strings.Contains(entry, "*") {
			return nil, fmt.Errorf("auth: wildcard compatibility audience %q is not permitted", entry)
		}
		if _, dup := seen[entry]; dup {
			continue
		}
		seen[entry] = struct{}{}
		allowed = append(allowed, entry)
	}
	return allowed, nil
}

// hasAllowedAudience reports whether any value in tokenAud matches an exact
// entry in allowed.
func hasAllowedAudience(tokenAud, allowed []string) bool {
	for _, aud := range tokenAud {
		if slices.Contains(allowed, aud) {
			return true
		}
	}
	return false
}
