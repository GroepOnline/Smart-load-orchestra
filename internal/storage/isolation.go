package storage

import (
	"errors"
	"fmt"
	"strings"
)

// Scope identifies the trust class a cache object belongs to. The values
// mirror the fixed namespace_policy keys of the CacheStore entity
// (schemas/cache-store.schema.json): trusted scopes hold release-grade
// artifacts, untrusted scopes hold pull-request and fork artifacts.
type Scope string

var (
	// ScopeTrusted resolves keys under the trusted namespace prefix.
	ScopeTrusted Scope = "trusted"
	// ScopeUntrusted resolves keys under the untrusted namespace prefix.
	ScopeUntrusted Scope = "untrusted"
)

// NamespacePolicy carries the trusted and untrusted key prefixes from the
// CacheStore namespace_policy data object.
type NamespacePolicy struct {
	Trusted   string
	Untrusted string
}

// Guard resolves and authorizes cache object keys inside disjoint
// trusted/untrusted namespaces. Every key embeds the tenant id so cross-tenant
// access is impossible by construction.
type Guard struct {
	trusted   string
	untrusted string
}

// NewGuard validates the namespace policy and rejects overlapping prefixes so
// a key can never resolve into both scopes.
func NewGuard(policy NamespacePolicy) (*Guard, error) {
	trusted, err := normalizeNamespace("trusted", policy.Trusted)
	if err != nil {
		return nil, err
	}
	untrusted, err := normalizeNamespace("untrusted", policy.Untrusted)
	if err != nil {
		return nil, err
	}
	if namespacesOverlap(trusted, untrusted) {
		return nil, errors.New("trusted and untrusted cache namespaces overlap")
	}
	return &Guard{trusted: trusted, untrusted: untrusted}, nil
}

var tenantValidByte = buildTenantValidTable()

func buildTenantValidTable() [256]bool {
	var tbl [256]bool
	for c := byte('a'); c <= 'z'; c++ {
		tbl[c] = true
	}
	for c := byte('A'); c <= 'Z'; c++ {
		tbl[c] = true
	}
	for c := byte('0'); c <= '9'; c++ {
		tbl[c] = true
	}
	tbl['-'] = true
	tbl['_'] = true
	tbl['.'] = true
	return tbl
}

// Resolve maps (scope, tenant, key) to a fully qualified object key inside the
// scope namespace, rejecting traversal and oversized results.
func (g *Guard) Resolve(scope Scope, tenant, key string) (string, error) {
	prefix, err := g.prefix(scope)
	if err != nil {
		return "", err
	}
	if err := validateTenant(tenant); err != nil {
		return "", err
	}
	if err := ValidateObjectPath(key); err != nil {
		return "", fmt.Errorf("cache key: %w", err)
	}
	if len(prefix)+1+len(tenant)+1+len(key) > MaxObjectKeyBytes {
		return "", fmt.Errorf("resolved object key exceeds %d bytes", MaxObjectKeyBytes)
	}
	return prefix + "/" + tenant + "/" + key, nil
}

// Authorize verifies that a fully qualified object key lives inside the
// namespace of the given scope and tenant.
func (g *Guard) Authorize(scope Scope, tenant, objectKey string) error {
	prefix, err := g.prefix(scope)
	if err != nil {
		return err
	}
	if err := validateTenant(tenant); err != nil {
		return err
	}
	expectedLen := len(prefix) + 1 + len(tenant) + 1
	if len(objectKey) < expectedLen ||
		objectKey[:len(prefix)] != prefix ||
		objectKey[len(prefix)] != '/' ||
		objectKey[len(prefix)+1:expectedLen-1] != tenant ||
		objectKey[expectedLen-1] != '/' {
		return fmt.Errorf("object key is outside the %s cache namespace", scope)
	}
	if err := ValidateObjectPath(objectKey[expectedLen:]); err != nil {
		return fmt.Errorf("object key suffix: %w", err)
	}
	return nil
}

// Prefix returns the listing prefix for a scope and tenant.
func (g *Guard) Prefix(scope Scope, tenant string) (string, error) {
	prefix, err := g.prefix(scope)
	if err != nil {
		return "", err
	}
	if err := validateTenant(tenant); err != nil {
		return "", err
	}
	return prefix + "/" + tenant + "/", nil
}

func (g *Guard) prefix(scope Scope) (string, error) {
	switch scope {
	case ScopeTrusted:
		return g.trusted, nil
	case ScopeUntrusted:
		return g.untrusted, nil
	default:
		return "", fmt.Errorf("unknown cache scope %q", scope)
	}
}

func normalizeNamespace(name, raw string) (string, error) {
	trimmed := strings.Trim(strings.TrimSpace(raw), "/")
	if trimmed == "" {
		return "", fmt.Errorf("%s cache namespace prefix is empty", name)
	}
	if err := ValidateObjectPath(trimmed); err != nil {
		return "", fmt.Errorf("%s cache namespace prefix: %w", name, err)
	}
	return trimmed, nil
}

func hasSlashPrefix(s, p string) bool {
	return len(s) > len(p) && s[len(p)] == '/' && s[:len(p)] == p
}

func namespacesOverlap(a, b string) bool {
	return a == b || hasSlashPrefix(a, b) || hasSlashPrefix(b, a)
}

func validateTenant(tenant string) error {
	if tenant == "" {
		return errors.New("cache tenant is empty")
	}
	if tenant == "." || tenant == ".." {
		return fmt.Errorf("cache tenant %q is a traversal segment", tenant)
	}
	for i := range len(tenant) {
		if c := tenant[i]; !tenantValidByte[c] {
			return fmt.Errorf("cache tenant contains invalid byte 0x%02x", c)
		}
	}
	return nil
}

func isInvalidPathSegment(seg string) bool {
	return len(seg) == 0 || (seg[0] == '.' && (len(seg) == 1 || (len(seg) == 2 && seg[1] == '.')))
}

// ValidateObjectPath validates a slash-normalized relative object path for
// presigned artifact and cache keys, rejecting empty paths, oversized keys,
// control characters, empty segments, and "."/".." traversal segments.
func ValidateObjectPath(path string) error {
	if path == "" {
		return errors.New("object path is empty")
	}
	if len(path) > MaxObjectKeyBytes {
		return fmt.Errorf("object path exceeds %d bytes", MaxObjectKeyBytes)
	}
	segStart := 0
	for i := range len(path) {
		c := path[i]
		if c < 0x20 || c == 0x7f {
			return validateObjectPathError(path)
		}
		if c == '/' {
			if isInvalidPathSegment(path[segStart:i]) {
				return validateObjectPathError(path)
			}
			segStart = i + 1
		}
	}
	if isInvalidPathSegment(path[segStart:]) {
		return validateObjectPathError(path)
	}
	return nil
}

// validateObjectPathError preserves exact error precedence (NUL byte, then
// control character, then empty/traversal segment) on the cold error path.
func validateObjectPathError(path string) error {
	if strings.IndexByte(path, 0) >= 0 {
		return errors.New("object path contains a NUL byte")
	}
	for i := range len(path) {
		if c := path[i]; c < 0x20 || c == 0x7f {
			return fmt.Errorf("object path contains control character 0x%02x", c)
		}
	}
	for segment := range strings.SplitSeq(path, "/") {
		switch segment {
		case "":
			return errors.New("object path contains an empty segment")
		case ".", "..":
			return fmt.Errorf("object path contains traversal segment %q", segment)
		}
	}
	return nil
}
