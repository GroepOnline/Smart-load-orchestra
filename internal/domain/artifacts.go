package domain

import (
	"fmt"
	"path"
	"strings"
)

// ArtifactFailurePolicy controls how the runner handles artifact collection or
// upload failures after the workload exits.
type ArtifactFailurePolicy string

const (
	ArtifactFailurePolicyWarn ArtifactFailurePolicy = "warn"
	ArtifactFailurePolicyFail ArtifactFailurePolicy = "fail"
)

// Valid reports whether p is an accepted artifact failure policy value
// (empty defaults to warn).
func (p ArtifactFailurePolicy) Valid() bool {
	return p == "" || p == ArtifactFailurePolicyWarn || p == ArtifactFailurePolicyFail
}

const maxArtifactPatternBytes = 1024

func validateJobImpactArtifacts(kind EntityKind, field string, impact *JobImpact) error {
	if !impact.ArtifactFailurePolicy.Valid() {
		return invalid(kind, field+".artifact_failure_policy", fmt.Sprintf("invalid value %q", impact.ArtifactFailurePolicy))
	}
	for i, pattern := range impact.ArtifactPaths {
		if err := validateArtifactPathPattern(pattern); err != nil {
			return invalid(kind, fmt.Sprintf("%s.artifact_paths[%d]", field, i), err.Error())
		}
	}
	return nil
}

// ValidateArtifactPathPattern validates a slash-separated relative artifact
// path or glob pattern, rejecting empty paths, leading slashes, backslashes,
// control characters, traversal segments, and malformed globs.
func ValidateArtifactPathPattern(pattern string) error {
	return validateArtifactPathPattern(pattern)
}

// ValidateArtifactInput validates one upstream-to-workspace artifact input
// binding using the canonical relative-path and traversal rules.
func ValidateArtifactInput(input ArtifactInput) error {
	if err := validateArtifactPathPattern(input.UpstreamPath); err != nil {
		return fmt.Errorf("upstream_path: %w", err)
	}
	if err := validateArtifactDestPath(input.DestPath); err != nil {
		return fmt.Errorf("dest_path: %w", err)
	}
	return nil
}

// CountMappedArtifactSteps returns the total number of declared Orchestra
// artifact handoff bindings (output ArtifactPaths plus upstream ArtifactInputs).
func CountMappedArtifactSteps(impact *JobImpact, deps []JobDependency) int64 {
	var total int64
	if impact != nil {
		total += int64(len(impact.ArtifactPaths))
	}
	for _, dep := range deps {
		total += int64(len(dep.ArtifactInputs))
	}
	return total
}

func validateArtifactDestPath(dest string) error {
	if err := validateArtifactPathPattern(dest); err != nil {
		return err
	}
	if strings.ContainsAny(dest, "*?[") {
		return fmt.Errorf("must not contain glob metacharacters")
	}
	return nil
}

func validateArtifactPathPattern(pattern string) error {
	if pattern == "" {
		return fmt.Errorf("must be non-empty")
	}
	if len(pattern) > maxArtifactPatternBytes {
		return fmt.Errorf("exceeds %d bytes", maxArtifactPatternBytes)
	}
	if strings.HasPrefix(pattern, "/") || strings.ContainsRune(pattern, '\\') {
		return fmt.Errorf("must be a slash-separated relative path without leading slash or backslashes")
	}
	for i := range len(pattern) {
		if c := pattern[i]; c < 0x20 || c == 0x7f {
			return fmt.Errorf("contains control character 0x%02x", c)
		}
	}
	for _, segment := range strings.Split(pattern, "/") {
		switch segment {
		case "":
			return fmt.Errorf("contains an empty path segment")
		case ".", "..":
			return fmt.Errorf("contains traversal segment %q", segment)
		}
		if _, err := path.Match(segment, "x"); err != nil {
			return fmt.Errorf("invalid glob segment %q: %v", segment, err)
		}
	}
	return nil
}
