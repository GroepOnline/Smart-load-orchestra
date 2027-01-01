package domain

import (
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"slices"
	"strings"
	"time"
	"unicode"
)

const impactIdentityVersion = "1.0"

const (
	ImpactWorkflowClassificationMode          = "READ_ONLY_EXACT_WORKFLOW_CLASSIFICATION_NO_ADMISSION"
	ImpactWorkflowClassificationSchemaVersion = 1
)

type impactWorkflowCapabilitiesIdentity struct {
	WritePermissions            []string `json:"write_permissions"`
	PermissionResolution        string   `json:"permission_resolution"`
	PermissionScopeUnknown      bool     `json:"permission_scope_unknown"`
	Environment                 bool     `json:"environment"`
	SecretReferences            []string `json:"secret_references"`
	SecretsInherit              bool     `json:"secrets_inherit"`
	DeployOrHostControlLanguage bool     `json:"deploy_or_host_control_language"`
	SudoOrDockerLanguage        bool     `json:"sudo_or_docker_language"`
	ActionsArtifactDependency   bool     `json:"actions_artifact_dependency"`
	ActionsArtifactStepCount    int64    `json:"actions_artifact_step_count"`
	ProvenanceAttestation       bool     `json:"provenance_attestation"`
}

type impactSourceEventIdentity struct {
	EventType                   string                              `json:"event_type"`
	Ref                         string                              `json:"ref"`
	PullNumber                  int                                 `json:"pull_number,omitempty"`
	WorkflowPath                string                              `json:"workflow_path"`
	WorkflowJobID               string                              `json:"workflow_job_id"`
	WorkflowBlobSHA             string                              `json:"workflow_blob_sha"`
	TriggerEvents               []string                            `json:"trigger_events"`
	ExecutionSemantics          string                              `json:"execution_semantics"`
	SelectorState               string                              `json:"selector_state"`
	Selectors                   []ImpactWorkflowSelector            `json:"selectors"`
	TargetUntrustedEphemeral    bool                                `json:"target_untrusted_ephemeral"`
	Capabilities                *impactWorkflowCapabilitiesIdentity `json:"capabilities"`
	Concurrency                 *ImpactWorkflowConcurrency          `json:"concurrency,omitempty"`
	FindingCodes                []string                            `json:"finding_codes"`
	ClassificationMode          string                              `json:"classification_mode"`
	ClassificationSchemaVersion int64                               `json:"classification_schema_version"`
}

type impactIdentityCanonical struct {
	IdentityVersion       string                       `json:"identity_version"`
	WorkloadID            string                       `json:"workload_id"`
	WorkloadVersion       string                       `json:"workload_version"`
	Repo                  string                       `json:"repo"`
	RepositoryID          int64                        `json:"repository_id,omitempty"`
	SourceID              string                       `json:"source_id"`
	HeadSHA               string                       `json:"head_sha"`
	TreeSHA               string                       `json:"tree_sha"`
	Command               string                       `json:"command"`
	LockfileDigest        string                       `json:"lockfile_digest"`
	Platform              string                       `json:"platform"`
	TrustTier             string                       `json:"trust_tier"`
	PolicyDigest          string                       `json:"policy_digest"`
	ScanFreshnessSec      int64                        `json:"scan_freshness_sec"`
	ExecutionTimeoutSec   *int64                       `json:"execution_timeout_sec,omitempty"`
	CheckoutFetchDepth    *int64                       `json:"checkout_fetch_depth,omitempty"`
	SecondaryCheckouts    []ImpactSecondaryCheckout    `json:"secondary_checkouts,omitempty"`
	ToolchainRequirements []ImpactToolchainRequirement `json:"toolchain_requirements,omitempty"`
	DependencyClosure     []ImpactDependency           `json:"dependency_closure"`
	UnknownChanges        bool                         `json:"unknown_changes"`
	ArtifactPaths         []string                     `json:"artifact_paths,omitempty"`
	ArtifactFailurePolicy ArtifactFailurePolicy        `json:"artifact_failure_policy,omitempty"`
	SourceEvent           *impactSourceEventIdentity   `json:"source_event,omitempty"`
}

func canonicalImpactWorkflowCapabilities(capabilities *ImpactWorkflowCapabilities) *impactWorkflowCapabilitiesIdentity {
	if capabilities == nil {
		return nil
	}
	writes := append([]string(nil), capabilities.WritePermissions...)
	slices.Sort(writes)
	secrets := append([]string(nil), capabilities.SecretReferences...)
	slices.Sort(secrets)
	return &impactWorkflowCapabilitiesIdentity{
		WritePermissions:            writes,
		PermissionResolution:        capabilities.PermissionResolution,
		PermissionScopeUnknown:      capabilities.PermissionScopeUnknown,
		Environment:                 capabilities.Environment,
		SecretReferences:            secrets,
		SecretsInherit:              capabilities.SecretsInherit,
		DeployOrHostControlLanguage: capabilities.DeployOrHostControlLanguage,
		SudoOrDockerLanguage:        capabilities.SudoOrDockerLanguage,
		ActionsArtifactDependency:   capabilities.ActionsArtifactDependency,
		ActionsArtifactStepCount:    capabilities.ActionsArtifactStepCount,
		ProvenanceAttestation:       capabilities.ProvenanceAttestation,
	}
}

func canonicalImpactSelectors(selectors []ImpactWorkflowSelector) []ImpactWorkflowSelector {
	if selectors == nil {
		return nil
	}
	out := make([]ImpactWorkflowSelector, len(selectors))
	for i, selector := range selectors {
		out[i].Labels = append([]string(nil), selector.Labels...)
		slices.Sort(out[i].Labels)
		if selector.Group != nil {
			group := *selector.Group
			out[i].Group = &group
		}
	}
	slices.SortFunc(out, func(a, b ImpactWorkflowSelector) int {
		if (a.Group == nil) != (b.Group == nil) {
			if a.Group == nil {
				return -1
			}
			return 1
		}
		if a.Group != nil && b.Group != nil {
			if c := cmp.Compare(*a.Group, *b.Group); c != 0 {
				return c
			}
		}
		return compareJoinedNull(a.Labels, b.Labels)
	})
	return out
}

// compareJoinedNull compares two string slices as if joined by "\x00",
// matching cmp.Compare(strings.Join(a, "\x00"), strings.Join(b, "\x00"))
// with zero allocations.
func compareJoinedNull(a, b []string) int {
	ai, ao := 0, 0
	bi, bo := 0, 0
	for {
		ac, aok := nextJoinedNullByte(a, &ai, &ao)
		bc, bok := nextJoinedNullByte(b, &bi, &bo)
		if !aok || !bok {
			if aok == bok {
				return 0
			}
			if !aok {
				return -1
			}
			return 1
		}
		if ac != bc {
			if ac < bc {
				return -1
			}
			return 1
		}
	}
}

func nextJoinedNullByte(parts []string, idx, off *int) (byte, bool) {
	if *idx >= len(parts) {
		return 0, false
	}
	s := parts[*idx]
	if *off < len(s) {
		b := s[*off]
		*off++
		return b, true
	}
	*idx++
	*off = 0
	if *idx < len(parts) {
		return 0, true
	}
	return 0, false
}

func canonicalImpactWorkflowConcurrency(concurrency *ImpactWorkflowConcurrency) *ImpactWorkflowConcurrency {
	if concurrency == nil {
		return nil
	}
	return &ImpactWorkflowConcurrency{
		Group:            strings.ToLower(concurrency.Group),
		CancelInProgress: concurrency.CancelInProgress,
	}
}

func canonicalImpactSourceEvent(source *ImpactSourceEvent) *impactSourceEventIdentity {
	if source == nil {
		return nil
	}
	triggers := append([]string(nil), source.TriggerEvents...)
	slices.Sort(triggers)
	findings := append([]string(nil), source.FindingCodes...)
	slices.Sort(findings)
	return &impactSourceEventIdentity{
		EventType:                   source.EventType,
		Ref:                         source.Ref,
		PullNumber:                  source.PullNumber,
		WorkflowPath:                source.WorkflowPath,
		WorkflowJobID:               source.WorkflowJobID,
		WorkflowBlobSHA:             source.WorkflowBlobSHA,
		TriggerEvents:               triggers,
		ExecutionSemantics:          source.ExecutionSemantics,
		SelectorState:               source.SelectorState,
		Selectors:                   canonicalImpactSelectors(source.Selectors),
		TargetUntrustedEphemeral:    source.TargetUntrustedEphemeral,
		Capabilities:                canonicalImpactWorkflowCapabilities(source.Capabilities),
		Concurrency:                 canonicalImpactWorkflowConcurrency(source.Concurrency),
		FindingCodes:                findings,
		ClassificationMode:          source.ClassificationMode,
		ClassificationSchemaVersion: source.ClassificationSchemaVersion,
	}
}

// ImpactIdentitySHA256 is the canonical queued-work identity for impact-aware
// jobs. ScannedAt is intentionally excluded: it is evidence freshness, not an
// input that changes what the workload is. Checkout depth one is the legacy
// default and therefore canonicalizes to the pre-field representation; only
// non-default depth evidence changes workload identity.
func (j Job) ImpactIdentitySHA256() string {
	if j.Impact == nil {
		return ""
	}
	requirements := append([]ImpactToolchainRequirement(nil), j.Impact.ToolchainRequirements...)
	for index := range requirements {
		requirements[index].Components = append([]string(nil), requirements[index].Components...)
		slices.Sort(requirements[index].Components)
	}
	slices.SortFunc(requirements, func(a, b ImpactToolchainRequirement) int {
		return cmp.Or(cmp.Compare(a.Toolchain, b.Toolchain), cmp.Compare(a.VersionSpec, b.VersionSpec))
	})
	// Secondary checkout order is execution semantics: materialization happens in
	// workflow order inside one shared workspace, so it must remain part of the
	// canonical identity instead of being normalized away.
	secondaryCheckouts := append([]ImpactSecondaryCheckout(nil), j.Impact.SecondaryCheckouts...)
	var checkoutFetchDepth *int64
	if j.Impact.CheckoutFetchDepth != nil && *j.Impact.CheckoutFetchDepth != 1 {
		depth := *j.Impact.CheckoutFetchDepth
		checkoutFetchDepth = &depth
	}
	closure := append([]ImpactDependency(nil), j.Impact.DependencyClosure...)
	slices.SortFunc(closure, func(a, b ImpactDependency) int {
		return cmp.Or(cmp.Compare(a.Name, b.Name), cmp.Compare(a.Digest, b.Digest))
	})
	var artifactPaths []string
	if len(j.Impact.ArtifactPaths) > 0 {
		artifactPaths = append([]string(nil), j.Impact.ArtifactPaths...)
		slices.Sort(artifactPaths)
	}
	var artifactFailurePolicy ArtifactFailurePolicy
	if j.Impact.ArtifactFailurePolicy == ArtifactFailurePolicyFail {
		artifactFailurePolicy = ArtifactFailurePolicyFail
	}
	canonical := impactIdentityCanonical{
		IdentityVersion:       impactIdentityVersion,
		WorkloadID:            j.Impact.WorkloadID,
		WorkloadVersion:       j.Impact.WorkloadVersion,
		Repo:                  j.Impact.Repo,
		RepositoryID:          j.Impact.RepositoryID,
		SourceID:              j.SourceID,
		HeadSHA:               j.Impact.HeadSHA,
		TreeSHA:               j.Impact.TreeSHA,
		Command:               j.Impact.Command,
		LockfileDigest:        j.Impact.LockfileDigest,
		Platform:              j.Impact.Platform,
		TrustTier:             j.TrustTier,
		PolicyDigest:          j.Impact.PolicyDigest,
		ScanFreshnessSec:      j.Impact.ScanFreshnessSec,
		ExecutionTimeoutSec:   j.Impact.ExecutionTimeoutSec,
		CheckoutFetchDepth:    checkoutFetchDepth,
		SecondaryCheckouts:    secondaryCheckouts,
		ToolchainRequirements: requirements,
		DependencyClosure:     closure,
		UnknownChanges:        j.Impact.UnknownChanges,
		ArtifactPaths:         artifactPaths,
		ArtifactFailurePolicy: artifactFailurePolicy,
		SourceEvent:           canonicalImpactSourceEvent(j.Impact.SourceEvent),
	}
	raw, err := json.Marshal(canonical)
	if err != nil {
		return ""
	}
	sum := sha256.Sum256(raw)
	var out [7 + 64]byte
	copy(out[:7], "sha256:")
	hex.Encode(out[7:], sum[:])
	return string(out[:])
}

// ValidFreshnessRef reports whether ref is a conservative exact git branch or
// tag ref suitable for pre-execution freshness checks. It intentionally allows
// only refs/heads/* and refs/tags/* so webhook provenance cannot widen into
// notes, replace objects, pull-request pseudo refs or remote-specific refs.
func ValidFreshnessRef(ref string) bool {
	return validFreshnessRefShape(ref) && validFreshnessRefChars(ref) && validFreshnessRefComponents(ref)
}

// ValidPullMergeRef reports whether ref is exactly the GitHub pull_request
// merge ref shape refs/pull/<positive-number>/merge. This pseudo-ref is not a
// branch or tag and is accepted only as execution freshness evidence for a
// pull_request impact whose merge commit parentage was authenticated during
// admission.
func ValidPullMergeRef(ref string) bool {
	if len(ref) > 256 {
		return false
	}
	rest, ok := strings.CutPrefix(ref, "refs/pull/")
	if !ok {
		return false
	}
	number, ok := strings.CutSuffix(rest, "/merge")
	if !ok {
		return false
	}
	return validPositiveDecimalToken(number, 19)
}

// ValidMergeGroupRef reports whether ref is exactly a conservative GitHub
// merge-queue ref shape refs/heads/gh-readonly-queue/<base>/pr-<number>-<40-hex>.
// The final suffix is validated as exact lowercase hexadecimal provenance, but
// its meaning is deliberately not inferred: it is a queue-generated ref suffix,
// not necessarily the merge-group head SHA.
func ValidMergeGroupRef(ref string) bool {
	if !validMergeGroupRefShape(ref) {
		return false
	}
	_, pullComponent, ok := strings.CutLast(ref, "/")
	if !ok {
		return false
	}
	return validMergeGroupPullComponent(pullComponent)
}

func validMergeGroupRefShape(ref string) bool {
	const prefix = "refs/heads/gh-readonly-queue/"
	return len(ref) != 0 && len(ref) <= 256 &&
		strings.HasPrefix(ref, prefix) &&
		!strings.HasSuffix(ref, "/") &&
		!strings.HasSuffix(ref, ".") &&
		!hasLockSuffix(ref) &&
		validFreshnessRefChars(ref) &&
		validFreshnessRefComponents(ref)
}

func validMergeGroupPullComponent(component string) bool {
	rest, ok := strings.CutPrefix(component, "pr-")
	if !ok {
		return false
	}
	num, sha, ok := strings.Cut(rest, "-")
	if !ok || strings.IndexByte(sha, '-') >= 0 {
		return false
	}
	return validPositiveDecimalToken(num, 19) && validLowerHexToken(sha, 40, 40)
}

func hasLockSuffix(s string) bool {
	n := len(s)
	if n < 5 {
		return false
	}
	return s[n-5] == '.' &&
		(s[n-4]|0x20) == 'l' &&
		(s[n-3]|0x20) == 'o' &&
		(s[n-2]|0x20) == 'c' &&
		(s[n-1]|0x20) == 'k'
}

func validPositiveDecimalToken(token string, maxLength int) bool {
	if token == "" || len(token) > maxLength || token[0] == '0' {
		return false
	}
	for i := range len(token) {
		c := token[i]
		if c < '0' || c > '9' {
			return false
		}
	}
	return true
}

func validLowerHexToken(token string, minLength, maxLength int) bool {
	if len(token) < minLength || len(token) > maxLength {
		return false
	}
	for i := range len(token) {
		c := token[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

// ValidExecutionFreshnessRef reports whether ref can be rechecked immediately
// before execution. Ordinary source events use branch/tag refs; exact
// pull_request and merge_group semantics use their bounded GitHub pseudo or
// queue refs after admission has authenticated their immutable commit ancestry.
func ValidExecutionFreshnessRef(ref string) bool {
	return ValidFreshnessRef(ref) || ValidPullMergeRef(ref) || ValidMergeGroupRef(ref)
}

func validFreshnessRefShape(ref string) bool {
	if len(ref) == 0 || len(ref) > 256 {
		return false
	}
	if !strings.HasPrefix(ref, "refs/heads/") && !strings.HasPrefix(ref, "refs/tags/") {
		return false
	}
	if strings.HasSuffix(ref, "/") || strings.HasSuffix(ref, ".") || hasLockSuffix(ref) {
		return false
	}
	return true
}

func validFreshnessRefChars(ref string) bool {
	if strings.ContainsAny(ref, "~^:?*[\\") || strings.Contains(ref, "..") || strings.Contains(ref, "//") || strings.Contains(ref, "@{") {
		return false
	}
	for _, r := range ref {
		if unicode.IsControl(r) || unicode.IsSpace(r) {
			return false
		}
	}
	return true
}

func validFreshnessRefComponents(ref string) bool {
	for component := range strings.SplitSeq(ref, "/") {
		if component == "" || component == "." || component == ".." || component[0] == '.' || hasLockSuffix(component) {
			return false
		}
	}
	return true
}

// ScanFreshAt reports whether the scan evidence may authorize reuse at now.
// Note: ScanFreshnessSec and ScannedAt are producer-asserted values, not
// control-plane verified facts. The control plane enforces only the pair
// against each other (age < scan_freshness_sec); it deliberately does not
// bound the magnitude, because freshness policy is Class-C data owned by
// the admission policy, not by this type. Callers must treat a huge
// scan_freshness_sec as trusted-producer input, not as verified freshness.
func (i JobImpact) ScanFreshAt(now time.Time) bool {
	age := now.Unix() - i.ScannedAt.Unix()
	return age >= 0 && age < i.ScanFreshnessSec
}

// ValidSHA256Digest reports whether v is the exact canonical sha256 digest
// representation used in evidence contracts.
func ValidSHA256Digest(v string) bool { return validSHA256Digest(v) }

func validSHA256Digest(v string) bool {
	if !strings.HasPrefix(v, "sha256:") {
		return false
	}
	return validLowerHexToken(v[len("sha256:"):], 64, 64)
}

func validGitSHA(v string) bool {
	return validLowerHexToken(v, 40, 40)
}
