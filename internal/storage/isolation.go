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

// AttemptPrefix returns the attempt-scoped listing prefix
// (<prefix>/<tenant>/attempts/<attemptID>/) for a scope, tenant, and attempt.
func (g *Guard) AttemptPrefix(scope Scope, tenant, attemptID string) (string, error) {
	prefix, err := g.prefix(scope)
	if err != nil {
		return "", err
	}
	if err := validateTenant(tenant); err != nil {
		return "", err
	}
	if err := validateAttemptID(attemptID); err != nil {
		return "", err
	}
	resolved := prefix + "/" + tenant + "/attempts/" + attemptID + "/"
	if len(resolved) > MaxObjectKeyBytes {
		return "", fmt.Errorf("resolved attempt prefix exceeds %d bytes", MaxObjectKeyBytes)
	}
	return resolved, nil
}

// ResolveAttempt maps (scope, tenant, attemptID, key) to a fully qualified
// attempt-scoped object key (<prefix>/<tenant>/attempts/<attemptID>/<key>),
// rejecting traversal, empty identifiers, and oversized results.
func (g *Guard) ResolveAttempt(scope Scope, tenant, attemptID, key string) (string, error) {
	attemptPrefix, err := g.AttemptPrefix(scope, tenant, attemptID)
	if err != nil {
		return "", err
	}
	if err := validateObjectPath(key); err != nil {
		return "", fmt.Errorf("artifact key: %w", err)
	}
	resolved := attemptPrefix + key
	if len(resolved) > MaxObjectKeyBytes {
		return "", fmt.Errorf("resolved object key exceeds %d bytes", MaxObjectKeyBytes)
	}
	return resolved, nil
}

// AuthorizeAttempt verifies that a fully qualified object key lives inside
// the attempt-scoped namespace of the given scope, tenant, and attempt.
func (g *Guard) AuthorizeAttempt(scope Scope, tenant, attemptID, objectKey string) error {
	expected, err := g.AttemptPrefix(scope, tenant, attemptID)
	if err != nil {
		return err
	}
	if !strings.HasPrefix(objectKey, expected) {
		return fmt.Errorf("object key is outside the %s attempt namespace", scope)
	}
	if err := validateObjectPath(strings.TrimPrefix(objectKey, expected)); err != nil {
		return fmt.Errorf("object key suffix: %w", err)
	}
	return nil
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
	return validateIdentifier("cache tenant", tenant)
}

func validateAttemptID(attemptID string) error {
	return validateIdentifier("attempt id", attemptID)
}

func validateIdentifier(label, value string) error {
	if value == "" {
		return fmt.Errorf("%s is empty", label)
	}
	if value == "." || value == ".." {
		return fmt.Errorf("%s %q is a traversal segment", label, value)
	}
	for i := range len(value) {
		c := value[i]
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9',
			c == '-', c == '_', c == '.':
		default:
			return fmt.Errorf("%s contains invalid byte 0x%02x", label, c)
		}
	}
	return nil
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
