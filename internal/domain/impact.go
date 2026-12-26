package domain

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"sort"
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
	sort.Strings(writes)
	secrets := append([]string(nil), capabilities.SecretReferences...)
	sort.Strings(secrets)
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
		sort.Strings(out[i].Labels)
		if selector.Group != nil {
			group := *selector.Group
			out[i].Group = &group
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if (out[i].Group == nil) != (out[j].Group == nil) {
			return out[i].Group == nil
		}
		if out[i].Group != nil && out[j].Group != nil && *out[i].Group != *out[j].Group {
			return *out[i].Group < *out[j].Group
		}
		return strings.Join(out[i].Labels, "\x00") < strings.Join(out[j].Labels, "\x00")
	})
	return out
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
	sort.Strings(triggers)
	findings := append([]string(nil), source.FindingCodes...)
	sort.Strings(findings)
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
		sort.Strings(requirements[index].Components)
	}
	sort.Slice(requirements, func(i, k int) bool {
		if requirements[i].Toolchain == requirements[k].Toolchain {
			return requirements[i].VersionSpec < requirements[k].VersionSpec
		}
		return requirements[i].Toolchain < requirements[k].Toolchain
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
	sort.Slice(closure, func(i, k int) bool {
		if closure[i].Name == closure[k].Name {
			return closure[i].Digest < closure[k].Digest
		}
		return closure[i].Name < closure[k].Name
	})
	var artifactPaths []string
	if len(j.Impact.ArtifactPaths) > 0 {
		artifactPaths = append([]string(nil), j.Impact.ArtifactPaths...)
		sort.Strings(artifactPaths)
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
	return "sha256:" + hex.EncodeToString(sum[:])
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
	parts := strings.Split(ref, "/")
	if len(parts) != 4 || parts[0] != "refs" || parts[1] != "pull" || parts[3] != "merge" || len(ref) > 256 {
		return false
	}
	number := parts[2]
	if number == "" || len(number) > 19 || number[0] == '0' {
		return false
	}
	for _, r := range number {
		if r < '0' || r > '9' {
			return false
		}
	}
	return true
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
	parts := strings.Split(ref, "/")
	return validMergeGroupPullComponent(parts[len(parts)-1])
}

func validMergeGroupRefShape(ref string) bool {
	const prefix = "refs/heads/gh-readonly-queue/"
	return validFreshnessRefChars(ref) &&
		validFreshnessRefComponents(ref) &&
		len(ref) != 0 && len(ref) <= 256 &&
		strings.HasPrefix(ref, prefix) &&
		!strings.HasSuffix(ref, "/") &&
		!strings.HasSuffix(ref, ".") &&
		!strings.HasSuffix(strings.ToLower(ref), ".lock")
}

func validMergeGroupPullComponent(component string) bool {
	fields := strings.Split(strings.TrimPrefix(component, "pr-"), "-")
	if !strings.HasPrefix(component, "pr-") || len(fields) != 2 {
		return false
	}
	return validPositiveDecimalToken(fields[0], 19) && validLowerHexToken(fields[1], 40, 40)
}

func validPositiveDecimalToken(token string, maxLength int) bool {
	if token == "" || len(token) > maxLength || token[0] == '0' {
		return false
	}
	for _, r := range token {
		if r < '0' || r > '9' {
			return false
		}
	}
	return true
}

func validLowerHexToken(token string, minLength, maxLength int) bool {
	if len(token) < minLength || len(token) > maxLength {
		return false
	}
	for _, r := range token {
		if (r < '0' || r > '9') && (r < 'a' || r > 'f') {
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
	if strings.HasSuffix(ref, "/") || strings.HasSuffix(ref, ".") || strings.HasSuffix(strings.ToLower(ref), ".lock") {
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
	for _, component := range strings.Split(ref, "/") {
		lower := strings.ToLower(component)
		if component == "" || component == "." || component == ".." || strings.HasPrefix(component, ".") || strings.HasSuffix(lower, ".lock") {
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
	if !strings.HasPrefix(v, "sha256:") || len(v) != len("sha256:")+64 {
		return false
	}
	_, err := hex.DecodeString(strings.TrimPrefix(v, "sha256:"))
	return err == nil && v == strings.ToLower(v)
}

func validGitSHA(v string) bool {
	if len(v) != 40 {
		return false
	}
	_, err := hex.DecodeString(v)
	return err == nil && v == strings.ToLower(v)
}
