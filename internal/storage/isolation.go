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
	if err := validateObjectPath(key); err != nil {
		return "", fmt.Errorf("cache key: %w", err)
	}
	resolved := prefix + "/" + tenant + "/" + key
	if len(resolved) > MaxObjectKeyBytes {
		return "", fmt.Errorf("resolved object key exceeds %d bytes", MaxObjectKeyBytes)
	}
	return resolved, nil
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
	expected := prefix + "/" + tenant + "/"
	if !strings.HasPrefix(objectKey, expected) {
		return fmt.Errorf("object key is outside the %s cache namespace", scope)
	}
	if err := validateObjectPath(strings.TrimPrefix(objectKey, expected)); err != nil {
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
	if err := validateObjectPath(trimmed); err != nil {
		return "", fmt.Errorf("%s cache namespace prefix: %w", name, err)
	}
	return trimmed, nil
}

func namespacesOverlap(a, b string) bool {
	return a == b || strings.HasPrefix(a, b+"/") || strings.HasPrefix(b, a+"/")
}

func validateTenant(tenant string) error {
	if tenant == "" {
		return errors.New("cache tenant is empty")
	}
	if tenant == "." || tenant == ".." {
		return fmt.Errorf("cache tenant %q is a traversal segment", tenant)
	}
	for i := range len(tenant) {
		c := tenant[i]
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9',
			c == '-', c == '_', c == '.':
		default:
			return fmt.Errorf("cache tenant contains invalid byte 0x%02x", c)
		}
	}
	return nil
}

// ValidateObjectPath validates a relative artifact or cache object path
// against storage key length, control-character, empty-segment, and path
// traversal rules.
func ValidateObjectPath(path string) error {
	return validateObjectPath(path)
}

func validateObjectPath(path string) error {
	if path == "" {
		return errors.New("object path is empty")
	}
	if len(path) > MaxObjectKeyBytes {
		return fmt.Errorf("object path exceeds %d bytes", MaxObjectKeyBytes)
	}
	if strings.IndexByte(path, 0) >= 0 {
		return errors.New("object path contains a NUL byte")
	}
	for i := range len(path) {
		if c := path[i]; c < 0x20 || c == 0x7f {
			return fmt.Errorf("object path contains control character 0x%02x", c)
		}
	}
	for _, segment := range strings.Split(path, "/") {
		switch segment {
		case "":
			return errors.New("object path contains an empty segment")
		case ".", "..":
			return fmt.Errorf("object path contains traversal segment %q", segment)
		}
	}
	return nil
}
