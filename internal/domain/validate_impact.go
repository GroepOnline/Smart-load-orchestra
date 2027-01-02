package domain

import (
	"fmt"
	"math"
	"strings"
	"time"
)

// ValidateJobImpact validates impact as execution input across a service boundary.
func ValidateJobImpact(impact *JobImpact) error { return validateJobImpact(KindJob, "impact", impact) }

// ValidateJobImpactWithDependencies validates impact alongside upstream dependencies and optional trust tier.
func ValidateJobImpactWithDependencies(impact *JobImpact, deps []JobDependency, trustTier ...string) error {
	allowExplicitSecrets := len(trustTier) > 0 && IsTrustedTier(trustTier[0])
	return validateJobImpactWithDependencies(KindJob, "impact", impact, deps, allowExplicitSecrets)
}

func validateJobImpact(kind EntityKind, field string, impact *JobImpact) error {
	return validateJobImpactWithDependencies(kind, field, impact, nil, false)
}

func validateJobImpactWithDependencies(kind EntityKind, field string, impact *JobImpact, deps []JobDependency, allowExplicitSecrets bool) error {
	if impact == nil {
		return nil
	}
	if err := validateJobImpactScalars(kind, field, impact); err != nil {
		return err
	}
	if err := validateJobImpactDigests(kind, field, impact); err != nil {
		return err
	}
	mappedArtifactSteps := CountDeclaredArtifactHandoffs(impact, deps)
	if err := validateImpactSourceEvent(kind, field+".source_event", impact.SourceEvent, mappedArtifactSteps, allowExplicitSecrets); err != nil {
		return err
	}
	if err := validateToolchainRequirements(kind, field+".toolchain_requirements", impact.ToolchainRequirements); err != nil {
		return err
	}
	if err := validateSecondaryCheckouts(kind, field+".secondary_checkouts", impact.SecondaryCheckouts); err != nil {
		return err
	}
	if err := validateJobImpactArtifacts(kind, field, impact); err != nil {
		return err
	}
	if err := validateJobImpactCacheEntries(kind, field, impact.CacheEntries); err != nil {
		return err
	}
	return validateImpactDependencyClosure(kind, field+".dependency_closure", impact.DependencyClosure)
}

func validateJobImpactScalars(kind EntityKind, field string, impact *JobImpact) error {
	for _, item := range []struct {
		name  string
		value string
	}{
		{"workload_id", impact.WorkloadID},
		{"workload_version", impact.WorkloadVersion},
		{"repo", impact.Repo},
		{"command", impact.Command},
		{"platform", impact.Platform},
	} {
		if err := checkNonEmpty(kind, field+"."+item.name, item.value); err != nil {
			return err
		}
	}
	parts := strings.Split(impact.Repo, "/")
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
		return invalid(kind, field+".repo", "must use owner/repo")
	}
	if impact.RepositoryID < 0 || impact.RepositoryID > 9007199254740991 {
		return invalid(kind, field+".repository_id", "must be a positive JSON-safe integer when present")
	}
	if impact.FreshnessRef != "" && !ValidExecutionFreshnessRef(impact.FreshnessRef) {
		return invalid(kind, field+".freshness_ref", "must be a conservative exact refs/heads, refs/tags, refs/pull/<number>/merge or refs/heads/gh-readonly-queue git ref")
	}
	if err := checkNonNeg(kind, field+".scan_freshness_sec", impact.ScanFreshnessSec); err != nil {
		return err
	}
	if err := validateJobImpactOptionalBounds(kind, field, impact); err != nil {
		return err
	}
	if err := checkUTC(impact.ScannedAt); err != nil {
		return invalid(kind, field+".scanned_at", err.Error())
	}
	return nil
}

func validateJobImpactOptionalBounds(kind EntityKind, field string, impact *JobImpact) error {
	if impact.ExecutionTimeoutSec != nil {
		if *impact.ExecutionTimeoutSec <= 0 {
			return invalid(kind, field+".execution_timeout_sec", "must be positive")
		}
		if *impact.ExecutionTimeoutSec > math.MaxInt64/int64(time.Second) {
			return invalid(kind, field+".execution_timeout_sec", "exceeds the monotonic timer range")
		}
	}
	if impact.CheckoutFetchDepth != nil && *impact.CheckoutFetchDepth < 0 {
		return invalid(kind, field+".checkout_fetch_depth", "must be zero or positive")
	}
	return nil
}

func validateJobImpactDigests(kind EntityKind, field string, impact *JobImpact) error {
	if !validGitSHA(impact.HeadSHA) {
		return invalid(kind, field+".head_sha", "must be a lowercase 40-character hex SHA")
	}
	if impact.CurrentHeadSHA != "" && !validGitSHA(impact.CurrentHeadSHA) {
		return invalid(kind, field+".current_head_sha", "must be a lowercase 40-character hex SHA")
	}
	if !validGitSHA(impact.TreeSHA) {
		return invalid(kind, field+".tree_sha", "must be a lowercase 40-character hex SHA")
	}
	if !validSHA256Digest(impact.LockfileDigest) {
		return invalid(kind, field+".lockfile_digest", "must use sha256:<64 lowercase hex>")
	}
	if !validSHA256Digest(impact.PolicyDigest) {
		return invalid(kind, field+".policy_digest", "must use sha256:<64 lowercase hex>")
	}
	return nil
}

func validateSecondaryCheckouts(kind EntityKind, field string, checkouts []ImpactSecondaryCheckout) error {
	seenPaths := map[string]bool{}
	for index, checkout := range checkouts {
		itemField := fmt.Sprintf("%s[%d]", field, index)
		parts := strings.Split(checkout.Repository, "/")
		if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
			return invalid(kind, itemField+".repository", "must use owner/repo")
		}
		if checkout.RepositoryID <= 0 || checkout.RepositoryID > 9007199254740991 {
			return invalid(kind, itemField+".repository_id", "must be a positive JSON-safe integer")
		}
		if !validGitSHA(checkout.HeadSHA) {
			return invalid(kind, itemField+".head_sha", "must be a lowercase 40-character hex SHA")
		}
		if !validGitSHA(checkout.TreeSHA) {
			return invalid(kind, itemField+".tree_sha", "must be a lowercase 40-character hex SHA")
		}
		if !ValidSecondaryCheckoutPath(checkout.Path) {
			return invalid(kind, itemField+".path", "must be an exact safe checkout-relative path")
		}
		if checkout.FetchDepth < 0 {
			return invalid(kind, itemField+".fetch_depth", "must be zero or positive")
		}
		if seenPaths[checkout.Path] {
			return invalid(kind, itemField+".path", "duplicates another secondary checkout path")
		}
		seenPaths[checkout.Path] = true
	}
	return nil
}

func ValidSecondaryCheckoutPath(path string) bool {
	if path == "" || len(path) > 256 || strings.HasPrefix(path, "/") || strings.HasSuffix(path, "/") {
		return false
	}
	for segment := range strings.SplitSeq(path, "/") {
		if !validSecondaryCheckoutSegment(segment) {
			return false
		}
	}
	return true
}

func validSecondaryCheckoutSegment(segment string) bool {
	if segment == "" || segment == "." || segment == ".." || strings.EqualFold(segment, ".git") {
		return false
	}
	for _, char := range segment {
		if (char < 'A' || char > 'Z') && (char < 'a' || char > 'z') && (char < '0' || char > '9') && char != '_' && char != '-' && char != '.' {
			return false
		}
	}
	return true
}

func validateImpactDependencyClosure(kind EntityKind, field string, closure []ImpactDependency) error {
	if closure == nil {
		return invalid(kind, field, "must be present (array, possibly empty)")
	}
	seen := map[string]struct{}{}
	for i, dep := range closure {
		depField := fmt.Sprintf("%s[%d]", field, i)
		if err := checkNonEmpty(kind, depField+".name", dep.Name); err != nil {
			return err
		}
		if !validSHA256Digest(dep.Digest) {
			return invalid(kind, depField+".digest", "must use sha256:<64 lowercase hex>")
		}
		if _, ok := seen[dep.Name]; ok {
			return invalid(kind, depField+".name", "must be unique within dependency_closure")
		}
		seen[dep.Name] = struct{}{}
	}
	return nil
}

func validateTraceImpact(kind EntityKind, field string, impact *TraceImpact) error {
	if impact == nil {
		return nil
	}
	if !validSHA256Digest(impact.IdentitySHA256) {
		return invalid(kind, field+".identity_sha256", "must use sha256:<64 lowercase hex>")
	}
	if err := validateJobImpactWithDependencies(kind, field+".inputs", &impact.Inputs, nil, true); err != nil {
		return err
	}
	if !impact.ReuseDecision.Valid() {
		return invalid(kind, field+".reuse_decision", fmt.Sprintf("invalid value %q", impact.ReuseDecision))
	}
	if err := checkOptRef(kind, field+".reused_job_id", impact.ReusedJobID, KindJob); err != nil {
		return err
	}
	if impact.SupersededJobIDs == nil {
		return invalid(kind, field+".superseded_job_ids", "must be present (array, possibly empty)")
	}
	for i, id := range impact.SupersededJobIDs {
		if err := checkRef(kind, fmt.Sprintf("%s.superseded_job_ids[%d]", field, i), id, KindJob); err != nil {
			return err
		}
	}
	if err := checkNonEmpty(kind, field+".reason", impact.Reason); err != nil {
		return err
	}
	return validateTraceImpactConsistency(kind, field, impact)
}

func validateTraceImpactConsistency(kind EntityKind, field string, impact *TraceImpact) error {
	switch impact.ReuseDecision {
	case ImpactReuseDropQueued:
		if impact.ReusedJobID == nil || len(impact.SupersededJobIDs) != 0 {
			return invalid(kind, field, "drop_if_queued requires reused_job_id and no superseded_job_ids")
		}
	case ImpactReuseSupersede:
		if impact.ReusedJobID != nil || len(impact.SupersededJobIDs) == 0 {
			return invalid(kind, field, "supersede_queued requires superseded_job_ids and no reused_job_id")
		}
	case ImpactReuseNone:
		if impact.ReusedJobID != nil || len(impact.SupersededJobIDs) != 0 {
			return invalid(kind, field, "none requires no reused or superseded job ids")
		}
	}
	return nil
}

// ValidateCacheKey validates a remote keyed cache key or restore-key prefix.
func ValidateCacheKey(key string) error { return validateCacheString(key, 512, true, false) }

// ValidateCachePath validates a workspace-relative cache path.
func ValidateCachePath(p string) error { return validateCacheString(p, 1024, false, true) }

func validateCacheString(s string, maxBytes int, isKey, forbidGlob bool) error {
	if s == "" || len(s) > maxBytes {
		return fmt.Errorf("must be 1..%d bytes", maxBytes)
	}
	if strings.HasPrefix(s, "/") || strings.ContainsRune(s, '\\') || (isKey && strings.HasSuffix(s, "/")) || (!isKey && strings.HasPrefix(s, "~")) {
		return fmt.Errorf("must not use leading/trailing slashes, tilde, or backslashes")
	}
	if forbidGlob && strings.ContainsAny(s, "*?[]") {
		return fmt.Errorf("must not contain glob metacharacters")
	}
	return validateCacheContent(s, isKey)
}
func validateCacheContent(s string, isKey bool) error {
	for i := range len(s) {
		if c := s[i]; c == 0x7f || c < 0x20 || (isKey && c == 0x20) {
			return fmt.Errorf("contains disallowed control or whitespace character 0x%02x", c)
		}
	}
	for seg := range strings.SplitSeq(s, "/") {
		if seg == "" || seg == "." || seg == ".." {
			return fmt.Errorf("contains empty or traversal segment %q", seg)
		}
	}
	return nil
}

func validateJobImpactCacheEntries(kind EntityKind, field string, entries []ImpactCacheEntry) error {
	if len(entries) > 32 {
		return invalid(kind, field+".cache_entries", "exceeds 32 entries")
	}
	for i, e := range entries {
		p := fmt.Sprintf("%s.cache_entries[%d]", field, i)
		if err := ValidateCacheKey(e.Key); err != nil {
			return invalid(kind, p+".key", err.Error())
		}
		if len(e.RestoreKeys) > 16 {
			return invalid(kind, p+".restore_keys", "exceeds 16 entries")
		}
		for j, rk := range e.RestoreKeys {
			if err := ValidateCacheKey(rk); err != nil {
				return invalid(kind, fmt.Sprintf("%s.restore_keys[%d]", p, j), err.Error())
			}
		}
		if len(e.Paths) == 0 || len(e.Paths) > 64 {
			return invalid(kind, p+".paths", "must declare between 1 and 64 paths")
		}
		for j, cp := range e.Paths {
			if err := ValidateCachePath(cp); err != nil {
				return invalid(kind, fmt.Sprintf("%s.paths[%d]", p, j), err.Error())
			}
		}
		if !e.FailurePolicy.Valid() {
			return invalid(kind, p+".failure_policy", fmt.Sprintf("invalid value %q", e.FailurePolicy))
		}
	}
	return nil
}
