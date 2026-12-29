package workflow

import (
	"errors"
	"fmt"
	"github.com/GroepOnline/Smart-load-orchestra/internal/bridge/policy"
	"strings"
	"time"
	"unicode"
)

func ValidateWorkflowClassificationReport(report *WorkflowClassificationReport, event policy.DirectTriggerEvent) error {
	if report == nil {
		return errors.New("workflow classification report is missing")
	}
	if err := validateClassificationEnvelope(report, event); err != nil {
		return err
	}
	if err := validateClassificationControls(report); err != nil {
		return err
	}
	if err := validateClassificationWorkflows(report.Workflows); err != nil {
		return err
	}
	return validateClassificationJobs(report.Jobs)
}

func validateClassificationEnvelope(report *WorkflowClassificationReport, event policy.DirectTriggerEvent) error {
	if report.SchemaVersion != CIRunnersClassificationSchemaVersion {
		return fmt.Errorf("classification schema_version must be %d", CIRunnersClassificationSchemaVersion)
	}
	if report.Mode != CIRunnersClassificationMode {
		return errors.New("classification mode must be READ_ONLY_EXACT_WORKFLOW_CLASSIFICATION_NO_ADMISSION")
	}
	if _, err := time.Parse(time.RFC3339Nano, report.ObservedAt); err != nil {
		return errors.New("classification observed_at must be RFC3339")
	}
	if !strings.EqualFold(report.Repository, event.Repo) {
		return errors.New("classification repository does not match the source event")
	}
	if report.HeadSHA != event.ExecutionHeadSHA() || report.TreeSHA != event.ExecutionTreeSHA() {
		return errors.New("classification exact execution head/tree does not match the authenticated source readback")
	}
	if report.AdmissionReady {
		return errors.New("classification admission_ready must remain false")
	}
	if report.FreshnessCheck != "REQUIRED_BEFORE_EXECUTION" {
		return errors.New("classification freshness control marker is missing or changed")
	}
	return nil
}

func validateClassificationControls(report *WorkflowClassificationReport) error {
	controls := map[string]bool{}
	for _, control := range report.RequiredControls {
		controls[control] = true
	}
	for _, required := range RequiredClassificationControls {
		if !controls[required] {
			return errors.New("classification required_controls are incomplete")
		}
	}
	return nil
}

func validateClassificationWorkflows(workflows []WorkflowClassificationWorkflow) error {
	seenWorkflows := map[string]bool{}
	for _, workflow := range workflows {
		if seenWorkflows[workflow.Workflow] {
			return fmt.Errorf("classification contains duplicate workflow %s", workflow.Workflow)
		}
		seenWorkflows[workflow.Workflow] = true
		if !policy.ExactNonEmptyContractString(workflow.Workflow) || !policy.ExactNonEmptyContractString(workflow.ExecutionSemantics) {
			return errors.New("classification workflow identity and execution semantics must be exact non-empty")
		}
		if !validSHA1Hex(workflow.BlobSHA) {
			return errors.New("classification workflow blob_sha must be an exact lowercase SHA-1")
		}
		if len(workflow.TriggerEvents) == 0 {
			return errors.New("classification workflow trigger_events must be explicit")
		}
		seenEvents := map[string]bool{}
		for _, event := range workflow.TriggerEvents {
			if !policy.ExactNonEmptyContractString(event) || seenEvents[event] {
				return errors.New("classification workflow trigger_events must be exact and unique")
			}
			seenEvents[event] = true
			semantics, ok := workflow.EventSemantics[event]
			if !ok || semantics != ClassificationEventSemantics(event) {
				return errors.New("classification workflow event semantics are missing, inconsistent or unknown")
			}
		}
		if len(workflow.EventSemantics) != len(workflow.TriggerEvents) {
			return errors.New("classification workflow event_semantics must cover exactly the trigger events")
		}
		if workflow.ExecutionSemantics != ClassificationExecutionSemantics(workflow.TriggerEvents) {
			return errors.New("classification workflow execution semantics are inconsistent")
		}
	}
	return nil
}

func ClassificationEventSemantics(event string) string {
	switch event {
	case "pull_request_target":
		return "TRUSTED_BASE_EVENT"
	case "pull_request":
		return "CANDIDATE_MERGE_EVENT"
	case "push", "merge_group":
		return "EXACT_SOURCE_EVENT"
	case "workflow_dispatch":
		return "OPERATOR_DISPATCH_EVENT"
	case "workflow_call":
		return "REUSABLE_CALL_EVENT"
	case "schedule":
		return "SCHEDULED_DEFAULT_BRANCH_EVENT"
	default:
		return "REPOSITORY_EVENT_REF_UNKNOWN"
	}
}

func ClassificationExecutionSemantics(events []string) string {
	if len(events) == 0 {
		return "UNKNOWN_EVENT_SEMANTICS"
	}
	semantics := ClassificationEventSemantics(events[0])
	for _, event := range events[1:] {
		if ClassificationEventSemantics(event) != semantics {
			return "MIXED_EVENT_SEMANTICS"
		}
	}
	return semantics
}

func validSHA1Hex(value string) bool {
	if len(value) != 40 || strings.TrimSpace(value) != value {
		return false
	}
	for _, r := range value {
		if (r < '0' || r > '9') && (r < 'a' || r > 'f') {
			return false
		}
	}
	return true
}

func validateClassificationJobs(jobs []WorkflowClassificationJob) error {
	seenJobs := map[string]bool{}
	for _, job := range jobs {
		key := job.Workflow + "\x00" + job.Job
		if seenJobs[key] {
			return fmt.Errorf("classification contains duplicate job %s %s", job.Workflow, job.Job)
		}
		seenJobs[key] = true
		if !policy.ExactNonEmptyContractString(job.Workflow) || !policy.ExactNonEmptyContractString(job.Job) || !policy.ExactNonEmptyContractString(job.Shape) || !policy.ExactNonEmptyContractString(job.SelectorState) {
			return errors.New("classification job identity and shape fields must be exact non-empty")
		}
		if err := validateClassificationSelectors(job); err != nil {
			return err
		}
		for _, code := range job.FindingCodes {
			if !policy.ExactNonEmptyContractString(code) {
				return errors.New("classification finding codes must be exact non-empty")
			}
		}
		if err := validateClassificationCapabilities(job.Shape, job.Capabilities); err != nil {
			return err
		}
	}
	return nil
}

func exactSelectorContractString(value string) bool {
	if !policy.ExactNonEmptyContractString(value) {
		return false
	}
	for _, r := range value {
		if unicode.IsControl(r) || unicode.IsSpace(r) {
			return false
		}
	}
	return true
}

func validateClassificationSelectors(job WorkflowClassificationJob) error {
	if job.Selectors == nil {
		return errors.New("classification job selectors must be present")
	}
	for i, selector := range job.Selectors {
		if selector.Group != nil && !exactSelectorContractString(*selector.Group) {
			return fmt.Errorf("classification selector %d group must be exact non-empty or null", i)
		}
		if selector.Labels == nil {
			return fmt.Errorf("classification selector %d labels must be present", i)
		}
		seenLabels := map[string]bool{}
		for _, label := range selector.Labels {
			if !exactSelectorContractString(label) || seenLabels[label] {
				return fmt.Errorf("classification selector %d labels must be exact, whitespace-free and unique", i)
			}
			seenLabels[label] = true
		}
	}
	if job.Shape == "JOB" && job.SelectorState == "STATIC" {
		if len(job.Selectors) != 1 || len(job.Selectors[0].Labels) == 0 {
			return errors.New("classification static job must have exactly one non-empty selector")
		}
	}
	return nil
}

func validateClassificationCapabilities(shape string, capabilities *WorkflowClassificationCapabilities) error {
	if capabilities == nil {
		if shape == "INVALID_JOB" {
			return nil
		}
		return errors.New("classification valid job capabilities must be present")
	}
	if capabilities.WritePermissions == nil || capabilities.SecretReferences == nil {
		return errors.New("classification capabilities arrays must be present")
	}
	switch capabilities.PermissionResolution {
	case "JOB_EXPLICIT", "WORKFLOW_EXPLICIT", "UNKNOWN_REPOSITORY_DEFAULT", "INVALID_EXPLICIT_PERMISSIONS":
	default:
		return errors.New("classification permission_resolution must be exact ci-runners evidence")
	}
	if capabilities.PermissionScopeUnknown != (capabilities.PermissionResolution == "UNKNOWN_REPOSITORY_DEFAULT" || capabilities.PermissionResolution == "INVALID_EXPLICIT_PERMISSIONS") {
		return errors.New("classification permission_scope_unknown does not exactly match permission_resolution")
	}
	if err := validateExactStringSet("capability write_permissions", capabilities.WritePermissions); err != nil {
		return err
	}
	if err := validateExactStringSet("capability secret_references", capabilities.SecretReferences); err != nil {
		return err
	}
	if capabilities.ActionsArtifactStepCount < 0 || capabilities.ActionsArtifactStepCount > 1024 {
		return errors.New("classification artifact step count must be bounded and non-negative")
	}
	if capabilities.ActionsArtifactDependency != (capabilities.ActionsArtifactStepCount != 0) {
		return errors.New("classification artifact dependency and step count are inconsistent")
	}
	return nil
}

func validateExactStringSet(field string, values []string) error {
	seen := map[string]bool{}
	for _, value := range values {
		if !policy.ExactNonEmptyContractString(value) || seen[value] {
			return fmt.Errorf("classification %s must be exact and unique", field)
		}
		seen[value] = true
	}
	return nil
}

func workflowTriggerEventPresent(workflow *WorkflowClassificationWorkflow, sourceEvent string) bool {
	for _, event := range workflow.TriggerEvents {
		if event == sourceEvent {
			return true
		}
	}
	return false
}

func DirectJobClassificationDecision(report *WorkflowClassificationReport, trigger *policy.DirectTrigger, sourceEvent string) (*WorkflowClassificationJob, *WorkflowClassificationWorkflow, string) {
	return DirectJobClassificationDecisionWithMappedArtifacts(report, trigger, sourceEvent, 0)
}

func DirectJobClassificationDecisionWithMappedArtifacts(report *WorkflowClassificationReport, trigger *policy.DirectTrigger, sourceEvent string, mappedArtifactSteps int64) (*WorkflowClassificationJob, *WorkflowClassificationWorkflow, string) {
	job, reason := classifiedJobForTrigger(report, trigger)
	if reason != "" {
		return job, nil, reason
	}
	workflow, reason := classifiedWorkflowForTrigger(report, trigger)
	if reason != "" {
		return job, workflow, reason
	}
	if reason := classifiedWorkflowEventDecision(workflow, sourceEvent); reason != "" {
		return job, workflow, reason
	}
	job, reason = classifiedJobCapabilityDecision(job, mappedArtifactSteps)
	return job, workflow, reason
}

func classificationArtifactStepsMapped(capabilities *WorkflowClassificationCapabilities, mappedArtifactSteps int64) bool {
	if !capabilities.ActionsArtifactDependency && capabilities.ActionsArtifactStepCount == 0 {
		return true
	}
	return capabilities.ActionsArtifactDependency &&
		capabilities.ActionsArtifactStepCount > 0 &&
		mappedArtifactSteps >= capabilities.ActionsArtifactStepCount
}

func classificationCapabilitiesClean(capabilities *WorkflowClassificationCapabilities, mappedArtifactSteps int64) bool {
	return len(capabilities.WritePermissions) == 0 &&
		!capabilities.PermissionScopeUnknown &&
		!capabilities.Environment &&
		len(capabilities.SecretReferences) == 0 &&
		!capabilities.SecretsInherit &&
		!capabilities.DeployOrHostControlLanguage &&
		!capabilities.SudoOrDockerLanguage &&
		classificationArtifactStepsMapped(capabilities, mappedArtifactSteps) &&
		!capabilities.ProvenanceAttestation
}

func classifiedJobForTrigger(report *WorkflowClassificationReport, trigger *policy.DirectTrigger) (*WorkflowClassificationJob, string) {
	matches := make([]*WorkflowClassificationJob, 0, 1)
	for i := range report.Jobs {
		job := &report.Jobs[i]
		if job.Workflow == trigger.WorkflowPath && job.Job == trigger.JobID {
			matches = append(matches, job)
		}
	}
	if len(matches) == 0 {
		return nil, "workflow_classification_job_missing"
	}
	if len(matches) != 1 {
		return nil, "workflow_classification_job_ambiguous"
	}
	return matches[0], ""
}

func classifiedWorkflowForTrigger(report *WorkflowClassificationReport, trigger *policy.DirectTrigger) (*WorkflowClassificationWorkflow, string) {
	matches := make([]*WorkflowClassificationWorkflow, 0, 1)
	for i := range report.Workflows {
		workflow := &report.Workflows[i]
		if workflow.Workflow == trigger.WorkflowPath {
			matches = append(matches, workflow)
		}
	}
	if len(matches) == 0 {
		return nil, "workflow_classification_workflow_missing"
	}
	if len(matches) != 1 {
		return nil, "workflow_classification_workflow_ambiguous"
	}
	return matches[0], ""
}

func classifiedWorkflowEventDecision(workflow *WorkflowClassificationWorkflow, sourceEvent string) string {
	if !workflowTriggerEventPresent(workflow, sourceEvent) {
		return "workflow_trigger_event_missing"
	}
	requiredSemantics := "UNKNOWN_EVENT_SEMANTICS"
	switch sourceEvent {
	case "push", "merge_group":
		requiredSemantics = "EXACT_SOURCE_EVENT"
	case "pull_request":
		requiredSemantics = "CANDIDATE_MERGE_EVENT"
	}
	if workflow.EventSemantics[sourceEvent] != requiredSemantics {
		return "workflow_event_semantics_blocked"
	}
	return ""
}

func informationalOriginalLaneFinding(code string) bool {
	return code == "GITHUB_HOSTED" || code == "MISSING_SCALE_SET_GROUP"
}

func classifiedJobCapabilityDecision(job *WorkflowClassificationJob, mappedArtifactSteps int64) (*WorkflowClassificationJob, string) {
	if job.Shape != "JOB" {
		return job, "workflow_classification_shape_blocked"
	}
	if job.SelectorState != "STATIC" {
		return job, "workflow_classification_selector_unknown"
	}
	// The original YAML lane is evidence, not the Smart execution lane. A
	// hosted or imperfectly lane-pinned job can therefore be a valid migration
	// candidate when its lane-independent capability profile is complete and
	// clean. GITHUB_HOSTED and MISSING_SCALE_SET_GROUP describe that original
	// lane rather than a runtime capability; both are preserved in the canonical
	// manifest. ACTIONS_ARTIFACT_DEPENDENCY is admitted only when every
	// artifact step maps to declared Orchestra ArtifactPaths / ArtifactInputs.
	// Every other finding remains fail-closed.
	if job.Capabilities == nil {
		return job, "workflow_capability_coverage_missing"
	}
	if !classificationCapabilitiesClean(job.Capabilities, mappedArtifactSteps) {
		return job, "workflow_capability_blocked"
	}
	artifactMapped := job.Capabilities.ActionsArtifactDependency &&
		job.Capabilities.ActionsArtifactStepCount > 0 &&
		mappedArtifactSteps >= job.Capabilities.ActionsArtifactStepCount
	for _, code := range job.FindingCodes {
		if informationalOriginalLaneFinding(code) {
			continue
		}
		if code == "ACTIONS_ARTIFACT_DEPENDENCY" && artifactMapped {
			continue
		}
		return job, "workflow_capability_blocked"
	}
	return job, ""
}
