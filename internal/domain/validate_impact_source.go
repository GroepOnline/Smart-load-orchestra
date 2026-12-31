package domain

import (
	"fmt"
	"slices"
	"strings"
	"unicode"
)

// IsTrustedTier reports whether trustTier grants trusted workload privileges
// such as explicit runtime secret brokering. Any other value fails closed.
func IsTrustedTier(trustTier string) bool {
	return strings.TrimSpace(trustTier) == "trusted"
}

func validateImpactSourceEvent(kind EntityKind, field string, source *ImpactSourceEvent, mappedArtifactSteps int64, allowExplicitSecrets bool) error {
	if source == nil {
		return nil
	}
	if source.TargetUntrustedEphemeral {
		allowExplicitSecrets = false
	}
	if err := validateImpactSourceEventShape(kind, field, source); err != nil {
		return err
	}
	if err := validateImpactSourceEventSemantics(kind, field, source, mappedArtifactSteps, allowExplicitSecrets); err != nil {
		return err
	}
	return validateImpactSourceEventClassification(kind, field, source)
}

func validateImpactSourceEventShape(kind EntityKind, field string, source *ImpactSourceEvent) error {
	for _, item := range []struct {
		name  string
		value string
		max   int
	}{
		{"event_type", source.EventType, 32},
		{"ref", source.Ref, 256},
		{"workflow_path", source.WorkflowPath, 256},
		{"workflow_job_id", source.WorkflowJobID, 128},
		{"execution_semantics", source.ExecutionSemantics, 64},
		{"selector_state", source.SelectorState, 64},
		{"classification_mode", source.ClassificationMode, 128},
	} {
		if !validExactImpactString(item.value, item.max) {
			return invalid(kind, field+"."+item.name, "must be exact non-empty bounded contract text")
		}
	}
	if !validImpactWorkflowPath(source.WorkflowPath) {
		return invalid(kind, field+".workflow_path", "must be an exact .github/workflows YAML path")
	}
	if !validGitSHA(source.WorkflowBlobSHA) {
		return invalid(kind, field+".workflow_blob_sha", "must be a lowercase 40-character hex SHA")
	}
	if len(source.TriggerEvents) == 0 {
		return invalid(kind, field+".trigger_events", "must be present and non-empty")
	}
	seenTriggers := map[string]bool{}
	for i, event := range source.TriggerEvents {
		if !validExactImpactString(event, 64) || seenTriggers[event] {
			return invalid(kind, fmt.Sprintf("%s.trigger_events[%d]", field, i), "must be exact, bounded and unique")
		}
		seenTriggers[event] = true
	}
	if source.FindingCodes == nil {
		return invalid(kind, field+".finding_codes", "must be present (array, possibly empty)")
	}
	for i, code := range source.FindingCodes {
		if !validExactImpactString(code, 128) {
			return invalid(kind, fmt.Sprintf("%s.finding_codes[%d]", field, i), "must be exact bounded contract text")
		}
	}
	if err := validateImpactWorkflowSelectors(kind, field+".selectors", source.Selectors); err != nil {
		return err
	}
	if err := validateImpactWorkflowConcurrency(kind, field+".concurrency", source.Concurrency); err != nil {
		return err
	}
	return validateImpactCapabilitiesShape(kind, field+".capabilities", source.Capabilities)
}

func validateImpactWorkflowConcurrency(kind EntityKind, field string, concurrency *ImpactWorkflowConcurrency) error {
	if concurrency == nil {
		return nil
	}
	if !validWorkflowConcurrencyGroup(concurrency.Group) {
		return invalid(kind, field+".group", "must be exact printable ASCII bounded concurrency group text")
	}
	return nil
}

func validWorkflowConcurrencyGroup(value string) bool {
	if value == "" || len(value) > 256 || strings.TrimSpace(value) != value {
		return false
	}
	for _, r := range value {
		if r < 0x20 || r > 0x7e {
			return false
		}
	}
	return true
}

func validateImpactWorkflowSelectors(kind EntityKind, field string, selectors []ImpactWorkflowSelector) error {
	if selectors == nil {
		return invalid(kind, field, "must be present (array, exactly one static selector)")
	}
	if len(selectors) != 1 {
		return invalid(kind, field, "must contain exactly one static selector for direct local admission")
	}
	selector := selectors[0]
	if selector.Group != nil && !validExactImpactString(*selector.Group, 128) {
		return invalid(kind, field+"[0].group", "must be exact bounded contract text or null")
	}
	if len(selector.Labels) == 0 {
		return invalid(kind, field+"[0].labels", "must be present and non-empty")
	}
	return validateImpactStringSet(kind, field+"[0].labels", selector.Labels)
}

func impactSourceEventRequiredSemantics(kind EntityKind, field string, source *ImpactSourceEvent) (string, error) {
	switch source.EventType {
	case "push":
		return "EXACT_SOURCE_EVENT", validateImpactPushSourceEvent(kind, field, source)
	case "pull_request":
		return "CANDIDATE_MERGE_EVENT", validateImpactPullRequestSourceEvent(kind, field, source)
	case "merge_group":
		return "EXACT_SOURCE_EVENT", validateImpactMergeGroupSourceEvent(kind, field, source)
	default:
		return "", invalid(kind, field+".event_type", "must be push, pull_request or merge_group")
	}
}

func validateImpactPushSourceEvent(kind EntityKind, field string, source *ImpactSourceEvent) error {
	if source.PullNumber != 0 {
		return invalid(kind, field+".pull_number", "must be absent or zero for push")
	}
	if !ValidFreshnessRef(source.Ref) {
		return invalid(kind, field+".ref", "must be a conservative exact refs/heads or refs/tags git ref for push")
	}
	return nil
}

func validateImpactPullRequestSourceEvent(kind EntityKind, field string, source *ImpactSourceEvent) error {
	if source.PullNumber < 1 {
		return invalid(kind, field+".pull_number", "must be positive for pull_request")
	}
	if strings.HasPrefix(source.Ref, "refs/") || !ValidFreshnessRef("refs/heads/"+source.Ref) {
		return invalid(kind, field+".ref", "must be exact branch-name provenance for pull_request")
	}
	return nil
}

func validateImpactMergeGroupSourceEvent(kind EntityKind, field string, source *ImpactSourceEvent) error {
	if source.PullNumber != 0 {
		return invalid(kind, field+".pull_number", "must be absent or zero for merge_group")
	}
	if !ValidMergeGroupRef(source.Ref) {
		return invalid(kind, field+".ref", "must be an exact GitHub merge-queue ref for merge_group")
	}
	return nil
}

func validateImpactSourceEventSemantics(kind EntityKind, field string, source *ImpactSourceEvent, mappedArtifactSteps int64, allowExplicitSecrets bool) error {
	requiredSemantics, err := impactSourceEventRequiredSemantics(kind, field, source)
	if err != nil {
		return err
	}
	if !impactSourceEventTriggerPresent(source.TriggerEvents, source.EventType) {
		return invalid(kind, field+".trigger_events", "must contain the concrete source event")
	}
	if source.ExecutionSemantics != requiredSemantics {
		return invalid(kind, field+".execution_semantics", "does not match the concrete source-event execution semantics")
	}
	if source.SelectorState != "STATIC" {
		return invalid(kind, field+".selector_state", "must be STATIC for direct local admission")
	}
	artifactsMapped := impactArtifactStepsMapped(source.Capabilities, mappedArtifactSteps)
	for _, code := range source.FindingCodes {
		if code == "GITHUB_HOSTED" || code == "MISSING_SCALE_SET_GROUP" {
			continue
		}
		if code == "ACTIONS_ARTIFACT_DEPENDENCY" && artifactsMapped {
			continue
		}
		return invalid(kind, field+".finding_codes", "must contain only informational original-lane markers for artifact/cache-free local admission")
	}
	return validateImpactCapabilitiesClean(kind, field+".capabilities", source.Capabilities, mappedArtifactSteps, allowExplicitSecrets)
}

func impactArtifactStepsMapped(capabilities *ImpactWorkflowCapabilities, mappedArtifactSteps int64) bool {
	if capabilities == nil || !capabilities.ActionsArtifactDependency || capabilities.ActionsArtifactStepCount <= 0 {
		return false
	}
	return mappedArtifactSteps >= capabilities.ActionsArtifactStepCount
}

func validateImpactCapabilitiesShape(kind EntityKind, field string, capabilities *ImpactWorkflowCapabilities) error {
	if capabilities == nil {
		return invalid(kind, field, "must be present for exact workflow capability classification")
	}
	if capabilities.WritePermissions == nil {
		return invalid(kind, field+".write_permissions", "must be present (array, possibly empty)")
	}
	if err := validateImpactStringSet(kind, field+".write_permissions", capabilities.WritePermissions); err != nil {
		return err
	}
	switch capabilities.PermissionResolution {
	case "JOB_EXPLICIT", "WORKFLOW_EXPLICIT", "UNKNOWN_REPOSITORY_DEFAULT", "INVALID_EXPLICIT_PERMISSIONS":
	default:
		return invalid(kind, field+".permission_resolution", "must be exact ci-runners permission resolution evidence")
	}
	if capabilities.PermissionScopeUnknown != (capabilities.PermissionResolution == "UNKNOWN_REPOSITORY_DEFAULT" || capabilities.PermissionResolution == "INVALID_EXPLICIT_PERMISSIONS") {
		return invalid(kind, field+".permission_scope_unknown", "must exactly match permission_resolution")
	}
	if capabilities.SecretReferences == nil {
		return invalid(kind, field+".secret_references", "must be present (array, possibly empty)")
	}
	if err := validateImpactStringSet(kind, field+".secret_references", capabilities.SecretReferences); err != nil {
		return err
	}
	if capabilities.ActionsArtifactStepCount < 0 || capabilities.ActionsArtifactStepCount > 1024 {
		return invalid(kind, field+".actions_artifact_step_count", "must be between 0 and 1024")
	}
	if capabilities.ActionsArtifactDependency != (capabilities.ActionsArtifactStepCount != 0) {
		return invalid(kind, field+".actions_artifact_dependency", "must exactly match whether artifact step count is non-zero")
	}
	return nil
}

func validateImpactStringSet(kind EntityKind, field string, values []string) error {
	seen := map[string]bool{}
	for i, value := range values {
		if !validExactImpactString(value, 128) || seen[value] {
			return invalid(kind, fmt.Sprintf("%s[%d]", field, i), "must be exact, bounded and unique")
		}
		seen[value] = true
	}
	return nil
}

func validateImpactCapabilitiesClean(kind EntityKind, field string, capabilities *ImpactWorkflowCapabilities, mappedArtifactSteps int64, allowExplicitSecrets bool) error {
	if len(capabilities.WritePermissions) != 0 {
		return invalid(kind, field+".write_permissions", "must be empty for artifact/cache-free local admission")
	}
	if capabilities.PermissionScopeUnknown {
		return invalid(kind, field+".permission_scope_unknown", "must be false because unknown repository default token scope is not read-only proof")
	}
	if capabilities.Environment {
		return invalid(kind, field+".environment", "must be false for artifact/cache-free local admission")
	}
	if capabilities.SecretsInherit {
		return invalid(kind, field+".secrets_inherit", "must be false; inherited secrets are forbidden")
	}
	if len(capabilities.SecretReferences) != 0 && !allowExplicitSecrets {
		return invalid(kind, field+".secret_references", "must be empty unless job trust tier and execution profile permit runtime secrets")
	}
	if capabilities.DeployOrHostControlLanguage || capabilities.SudoOrDockerLanguage {
		return invalid(kind, field+".deploy_or_host_control_language", "must not contain deploy, host-control, sudo or docker language for artifact/cache-free local admission")
	}
	if (capabilities.ActionsArtifactDependency || capabilities.ActionsArtifactStepCount != 0) && !impactArtifactStepsMapped(capabilities, mappedArtifactSteps) {
		return invalid(kind, field+".actions_artifact_dependency", "must be false with zero artifact steps unless every artifact step maps to declared artifact_paths or artifact_inputs")
	}
	if capabilities.ProvenanceAttestation {
		return invalid(kind, field+".provenance_attestation", "must be false for artifact/cache-free local admission")
	}
	return nil
}

func validateImpactSourceEventClassification(kind EntityKind, field string, source *ImpactSourceEvent) error {
	if source.ClassificationMode != ImpactWorkflowClassificationMode {
		return invalid(kind, field+".classification_mode", "must be READ_ONLY_EXACT_WORKFLOW_CLASSIFICATION_NO_ADMISSION")
	}
	if source.ClassificationSchemaVersion != ImpactWorkflowClassificationSchemaVersion {
		return invalid(kind, field+".classification_schema_version", "must be 1")
	}
	if err := checkUTC(source.ClassificationObservedAt); err != nil {
		return invalid(kind, field+".classification_observed_at", err.Error())
	}
	return nil
}

func validExactImpactString(value string, maxLength int) bool {
	if value == "" || len(value) > maxLength || strings.TrimSpace(value) != value {
		return false
	}
	for _, r := range value {
		if unicode.IsControl(r) || unicode.IsSpace(r) {
			return false
		}
	}
	return true
}

// ValidImpactWorkflowPath reports whether path is the canonical relative
// GitHub Actions workflow path accepted in impact/source-event evidence.
func ValidImpactWorkflowPath(path string) bool {
	return validImpactWorkflowPath(path)
}

func validImpactWorkflowPath(path string) bool {
	if !strings.HasPrefix(path, ".github/workflows/") {
		return false
	}
	name := strings.TrimPrefix(path, ".github/workflows/")
	if name == "" || strings.Contains(name, "/") {
		return false
	}
	return strings.HasSuffix(name, ".yml") || strings.HasSuffix(name, ".yaml")
}

func impactSourceEventTriggerPresent(events []string, sourceEvent string) bool {
	return slices.Contains(events, sourceEvent)
}
