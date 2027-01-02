package cache

import (
	"crypto/sha1" //nolint:gosec // git blob SHA-1 matches GitHub object identity
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"

	"go.yaml.in/yaml/v3"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

// FileResolver resolves an immutable repository file and its git blob SHA-1.
type FileResolver func(path string) (content []byte, blobSHA string, err error)

// PendingEntry represents a parsed cache step before lockfile hash resolution.
type PendingEntry struct {
	KeyExpr           string
	RestoreKeyExprs   []string
	Paths             []string
	FailurePolicy     domain.CacheFailurePolicy
	OptionalLockfiles []string
	FallbackKeyPrefix string
}

// BuildUVEntry builds a pending cache entry for astral-sh/setup-uv enable-cache: true.
func BuildUVEntry(version string) *PendingEntry {
	return &PendingEntry{
		RestoreKeyExprs:   []string{"uv-" + version + "-", "uv-"},
		Paths:             []string{".venv"},
		OptionalLockfiles: []string{"uv.lock"},
		FallbackKeyPrefix: "uv-" + version,
	}
}

// BuildGoEntry builds a pending cache entry for actions/setup-go cache: true.
func BuildGoEntry(version, cacheDepPath string) *PendingEntry {
	lockfile := cacheDepPath
	if lockfile == "" {
		lockfile = "go.sum"
	}
	prefix := "go"
	if version != "" {
		prefix = "go-" + version
	}
	return &PendingEntry{
		RestoreKeyExprs:   []string{prefix + "-", "go-"},
		Paths:             []string{".go/pkg/mod"},
		OptionalLockfiles: []string{lockfile},
		FallbackKeyPrefix: prefix,
	}
}

// ParseUVToolchainInputs validates astral-sh/setup-uv `with` inputs and reports
// whether enable-cache is true and whether the input shape is valid.
func ParseUVToolchainInputs(with *yaml.Node) (bool, bool) {
	versionInputs := 0
	cacheSet := false
	cacheEnabled := false
	for i := 0; i+1 < len(with.Content); i += 2 {
		key, value := with.Content[i], with.Content[i+1]
		if key.Kind != yaml.ScalarNode || key.Tag != "!!str" {
			return false, false
		}
		switch key.Value {
		case "version":
			versionInputs++
		case "enable-cache":
			if value.Kind != yaml.ScalarNode || value.Tag != "!!bool" || (value.Value != "false" && value.Value != "true") {
				return false, false
			}
			cacheSet, cacheEnabled = true, value.Value == "true"
		default:
			return false, false
		}
	}
	return cacheEnabled, versionInputs == 1 && cacheSet
}

func parseBoolScalar(node *yaml.Node) (bool, bool) {
	if node == nil || node.Kind != yaml.ScalarNode || node.Tag != "!!bool" {
		return false, false
	}
	if node.Value != "false" && node.Value != "true" {
		return false, false
	}
	return node.Value == "true", true
}

// ParseGoToolchainInputs validates actions/setup-go `with` inputs, returning
// (cacheEnabled, cacheDepPath, valid).
func ParseGoToolchainInputs(with *yaml.Node, scalarVal func(*yaml.Node, string) string) (bool, string, bool) {
	versionInputs := 0
	cacheSet := false
	cacheEnabled := false
	cacheDepPath := ""
	for i := 0; i+1 < len(with.Content); i += 2 {
		key, value := with.Content[i], with.Content[i+1]
		if key.Kind != yaml.ScalarNode || key.Tag != "!!str" {
			return false, "", false
		}
		switch key.Value {
		case "go-version", "go-version-file":
			versionInputs++
		case "cache":
			enabled, ok := parseBoolScalar(value)
			if !ok {
				return false, "", false
			}
			cacheSet, cacheEnabled = true, enabled
		case "cache-dependency-path":
			dep := scalarVal(with, "cache-dependency-path")
			if dep == "" || domain.ValidateCachePath(dep) != nil {
				return false, "", false
			}
			cacheDepPath = dep
		default:
			return false, "", false
		}
	}
	if cacheDepPath != "" && !cacheEnabled {
		return false, "", false
	}
	return cacheEnabled, cacheDepPath, versionInputs == 1 && cacheSet
}

// ParseActionStep parses a pinned actions/cache@<40-hex-sha> step.
func ParseActionStep(index int, step *yaml.Node, uses string) (*PendingEntry, bool, error) {
	if !strings.HasPrefix(uses, "actions/cache@") {
		return nil, false, nil
	}
	sha := strings.TrimPrefix(uses, "actions/cache@")
	if !validSHA1Hex(sha) {
		return nil, true, fmt.Errorf("workflow cache step %d is not pinned to a full commit SHA", index)
	}
	withNode, ok := extractActionWith(step)
	if !ok || withNode == nil {
		return nil, true, fmt.Errorf("workflow cache step %d has unsupported modifiers or missing with inputs", index)
	}
	entry, err := parseWith(index, withNode)
	if err != nil {
		return nil, true, err
	}
	return entry, true, nil
}

func extractActionWith(step *yaml.Node) (*yaml.Node, bool) {
	if step == nil || step.Kind != yaml.MappingNode {
		return nil, false
	}
	var withNode *yaml.Node
	for i := 0; i+1 < len(step.Content); i += 2 {
		switch step.Content[i].Value {
		case "name", "uses", "id":
		case "with":
			withNode = step.Content[i+1]
		default:
			return nil, false
		}
	}
	if withNode == nil || withNode.Kind != yaml.MappingNode {
		return nil, false
	}
	return withNode, true
}

func parseWith(index int, withNode *yaml.Node) (*PendingEntry, error) {
	entry := &PendingEntry{}
	for i := 0; i+1 < len(withNode.Content); i += 2 {
		if err := applyWithInput(index, withNode.Content[i].Value, withNode.Content[i+1], entry); err != nil {
			return nil, err
		}
	}
	if err := validatePendingEntry(index, entry); err != nil {
		return nil, err
	}
	return entry, nil
}

func applyWithInput(index int, k string, v *yaml.Node, entry *PendingEntry) error {
	switch k {
	case "key":
		keyExpr, ok := parseNonEmptyKeyScalar(v)
		if !ok {
			return fmt.Errorf("workflow cache step %d key must be a non-empty string", index)
		}
		entry.KeyExpr = keyExpr
	case "restore-keys":
		parsed, err := parseRestoreKeys(v)
		if err != nil {
			return fmt.Errorf("workflow cache step %d restore-keys: %w", index, err)
		}
		entry.RestoreKeyExprs = parsed
	case "path":
		parsed, err := parsePaths(v)
		if err != nil {
			return fmt.Errorf("workflow cache step %d path: %w", index, err)
		}
		entry.Paths = parsed
	case "fail-on-cache-miss":
		failOnMiss, ok := parseBoolScalar(v)
		if !ok {
			return fmt.Errorf("workflow cache step %d fail-on-cache-miss must be a boolean", index)
		}
		if failOnMiss {
			entry.FailurePolicy = domain.CacheFailurePolicyFail
		} else {
			entry.FailurePolicy = domain.CacheFailurePolicyWarn
		}
	default:
		return fmt.Errorf("workflow cache step %d has unsupported input %q", index, k)
	}
	return nil
}

func parseNonEmptyKeyScalar(v *yaml.Node) (string, bool) {
	if v == nil || v.Kind != yaml.ScalarNode || v.Tag != "!!str" || strings.ContainsRune(v.Value, '\x00') {
		return "", false
	}
	trimmed := strings.TrimSpace(v.Value)
	if trimmed == "" {
		return "", false
	}
	return trimmed, true
}

func validatePendingEntry(index int, entry *PendingEntry) error {
	if entry.KeyExpr == "" {
		return fmt.Errorf("workflow cache step %d requires key", index)
	}
	if len(entry.Paths) == 0 {
		return fmt.Errorf("workflow cache step %d requires path", index)
	}
	if err := validateExprSyntax(entry.KeyExpr); err != nil {
		return fmt.Errorf("workflow cache step %d key: %w", index, err)
	}
	for _, rk := range entry.RestoreKeyExprs {
		if err := validateExprSyntax(rk); err != nil {
			return fmt.Errorf("workflow cache step %d restore-keys: %w", index, err)
		}
	}
	return nil
}

func parsePaths(node *yaml.Node) ([]string, error) {
	if node == nil || node.Kind != yaml.ScalarNode || node.Tag != "!!str" || strings.TrimSpace(node.Value) == "" || strings.Contains(node.Value, "${{") || strings.ContainsRune(node.Value, '\x00') {
		return nil, fmt.Errorf("must be an exact non-empty string without expressions")
	}
	var out []string
	seen := make(map[string]bool)
	for rawLine := range strings.SplitSeq(node.Value, "\n") {
		line := strings.TrimSpace(rawLine)
		if line == "" {
			continue
		}
		if strings.HasPrefix(line, "!") {
			return nil, fmt.Errorf("negated path %q is not supported", line)
		}
		if err := domain.ValidateCachePath(line); err != nil {
			return nil, fmt.Errorf("invalid cache path %q: %w", line, err)
		}
		if !seen[line] {
			seen[line] = true
			out = append(out, line)
		}
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("must declare at least one cache path")
	}
	return out, nil
}

func parseRestoreKeys(node *yaml.Node) ([]string, error) {
	if node == nil || node.Kind != yaml.ScalarNode || node.Tag != "!!str" || strings.ContainsRune(node.Value, '\x00') {
		return nil, fmt.Errorf("must be a string")
	}
	var out []string
	for rawLine := range strings.SplitSeq(node.Value, "\n") {
		line := strings.TrimSpace(rawLine)
		if line == "" {
			continue
		}
		out = append(out, line)
	}
	return out, nil
}

func validateExprSyntax(expr string) error {
	rest := expr
	for {
		start := strings.Index(rest, "${{")
		if start < 0 {
			return nil
		}
		after := rest[start+3:]
		before, after0, ok := strings.Cut(after, "}}")
		if !ok {
			return fmt.Errorf("unterminated expression in %q", expr)
		}
		inner := strings.TrimSpace(before)
		if inner != "runner.os" {
			if _, err := parseHashFilesArgs(inner); err != nil {
				return err
			}
		}
		rest = after0
	}
}

func parseHashFilesArgs(inner string) ([]string, error) {
	if !strings.HasPrefix(inner, "hashFiles(") || !strings.HasSuffix(inner, ")") {
		return nil, fmt.Errorf("unsupported cache key expression %q", inner)
	}
	rawArgs := strings.TrimSpace(inner[len("hashFiles(") : len(inner)-1])
	if rawArgs == "" {
		return nil, fmt.Errorf("hashFiles() requires at least one lockfile path")
	}
	var paths []string
	for part := range strings.SplitSeq(rawArgs, ",") {
		p := strings.TrimSpace(part)
		if len(p) < 2 || p[0] != '\'' || p[len(p)-1] != '\'' {
			return nil, fmt.Errorf("hashFiles argument %q must be a single-quoted path", p)
		}
		rel := strings.TrimPrefix(p[1:len(p)-1], "**/")
		if err := domain.ValidateCachePath(rel); err != nil {
			return nil, fmt.Errorf("hashFiles path %q: %w", rel, err)
		}
		paths = append(paths, rel)
	}
	return paths, nil
}

func evalExpr(expr string, resolver FileResolver, unverifiedErr error) (string, error) {
	var b strings.Builder
	rest := expr
	for {
		start := strings.Index(rest, "${{")
		if start < 0 {
			b.WriteString(rest)
			break
		}
		b.WriteString(rest[:start])
		after := rest[start+3:]
		before, after0, ok := strings.Cut(after, "}}")
		if !ok {
			return "", fmt.Errorf("unterminated cache key expression in %q", expr)
		}
		inner := strings.TrimSpace(before)
		if inner == "runner.os" {
			b.WriteString("Linux")
		} else {
			paths, err := parseHashFilesArgs(inner)
			if err != nil {
				return "", err
			}
			digest, err := computeHashFiles(paths, resolver, unverifiedErr)
			if err != nil {
				return "", err
			}
			b.WriteString(digest)
		}
		rest = after0
	}
	return b.String(), nil
}

func computeHashFiles(paths []string, resolver FileResolver, unverifiedErr error) (string, error) {
	if resolver == nil {
		return "", fmt.Errorf("%w: hashFiles requires immutable source-file resolution", unverifiedErr)
	}
	outer := sha256.New()
	for _, p := range paths {
		content, blobSHA, err := resolver(p)
		if err != nil {
			return "", fmt.Errorf("%w: resolve hashFiles path %s: %w", unverifiedErr, p, err)
		}
		if !validSHA1Hex(blobSHA) || gitBlobSHA1(content) != blobSHA {
			return "", fmt.Errorf("%w: hashFiles path %s content does not match its exact blob identity", unverifiedErr, p)
		}
		fileSum := sha256.Sum256(content)
		outer.Write(fileSum[:])
	}
	return hex.EncodeToString(outer.Sum(nil)), nil
}

// ResolveEntries evaluates all pending workflow cache entries into validated
// domain.ImpactCacheEntry values.
func ResolveEntries(pending []PendingEntry, resolver FileResolver, unverifiedErr error) ([]domain.ImpactCacheEntry, error) {
	if len(pending) == 0 {
		return nil, nil
	}
	out := make([]domain.ImpactCacheEntry, 0, len(pending))
	for _, p := range pending {
		var resolvedKey string
		if p.FallbackKeyPrefix != "" {
			resolvedKey = resolveToolchainKey(p.FallbackKeyPrefix, p.OptionalLockfiles, resolver, unverifiedErr)
		} else {
			var err error
			resolvedKey, err = evalExpr(p.KeyExpr, resolver, unverifiedErr)
			if err != nil {
				return nil, err
			}
		}
		if err := domain.ValidateCacheKey(resolvedKey); err != nil {
			return nil, fmt.Errorf("resolved workflow cache key %q: %w", resolvedKey, err)
		}
		var restoreKeys []string
		for _, rkExpr := range p.RestoreKeyExprs {
			rk, err := evalExpr(rkExpr, resolver, unverifiedErr)
			if err != nil {
				return nil, err
			}
			if err := domain.ValidateCacheKey(rk); err != nil {
				return nil, fmt.Errorf("resolved workflow cache restore key %q: %w", rk, err)
			}
			restoreKeys = append(restoreKeys, rk)
		}
		out = append(out, domain.ImpactCacheEntry{
			Key:           resolvedKey,
			RestoreKeys:   restoreKeys,
			Paths:         append([]string(nil), p.Paths...),
			FailurePolicy: p.FailurePolicy,
		})
	}
	return out, nil
}

func resolveToolchainKey(prefix string, lockfiles []string, resolver FileResolver, unverifiedErr error) string {
	if resolver != nil && len(lockfiles) > 0 {
		if digest, err := computeHashFiles(lockfiles, resolver, unverifiedErr); err == nil && digest != "" {
			return prefix + "-" + digest[:16]
		}
	}
	return prefix
}

func validSHA1Hex(s string) bool {
	if len(s) != 40 {
		return false
	}
	for i := range len(s) {
		c := s[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

func gitBlobSHA1(content []byte) string {
	h := sha1.New() //nolint:gosec // Git blob object identity uses SHA-1
	_, _ = fmt.Fprintf(h, "blob %d\x00", len(content))
	_, _ = h.Write(content)
	return hex.EncodeToString(h.Sum(nil))
}
