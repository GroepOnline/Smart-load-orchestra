package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"unicode"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

const (
	ciRunnersClassificationMode          = domain.ImpactWorkflowClassificationMode
	ciRunnersClassificationSchemaVersion = 1
	maxClassificationReportBytes         = 8 << 20
	maxClassificationStderrBytes         = 8 << 10
)

var requiredClassificationControls = []string{
	"compare the classified head with the current branch/pull-request head immediately before execution",
	"dedupe execution by repository, source type, ref or pull number and exact head SHA in Smart-load-orchestra",
	"execute only within the admitted trust/capability class of the selected route",
	"treat UNKNOWN or incomplete classification as red/unknown, never as permission to execute",
	"publish evidence only as distinct local/* check-runs for the exact head/tree, never as replacement required checks",
	"resolve GitHub event-specific workflow selection before execution; pull_request_target uses trusted-base workflow semantics and is never ordinary candidate execution",
}

type workflowClassifier interface {
	ClassifyWorkflow(ctx context.Context, repo, headSHA, treeSHA string) (*workflowClassificationReport, error)
}

type workflowClassificationReport struct {
	SchemaVersion    int                              `json:"schema_version"`
	Mode             string                           `json:"mode"`
	ObservedAt       string                           `json:"observed_at"`
	Repository       string                           `json:"repository"`
	HeadSHA          string                           `json:"head_sha"`
	TreeSHA          string                           `json:"tree_sha"`
	Status           string                           `json:"status"`
	AdmissionReady   bool                             `json:"admission_ready"`
	FreshnessCheck   string                           `json:"freshness_check"`
	RequiredControls []string                         `json:"required_controls"`
	Workflows        []workflowClassificationWorkflow `json:"workflows"`
	Jobs             []workflowClassificationJob      `json:"jobs"`
}

type workflowClassificationTriggerFilterDetail struct {
	Configured bool     `json:"configured"`
	Valid      bool     `json:"valid"`
	Values     []string `json:"values"`
}

type workflowClassificationTriggerFilter struct {
	Malformed      bool                                      `json:"malformed"`
	OtherKeys      []string                                  `json:"other_keys"`
	Types          workflowClassificationTriggerFilterDetail `json:"types"`
	Branches       workflowClassificationTriggerFilterDetail `json:"branches"`
	BranchesIgnore workflowClassificationTriggerFilterDetail `json:"branches_ignore"`
	Tags           workflowClassificationTriggerFilterDetail `json:"tags"`
	TagsIgnore     workflowClassificationTriggerFilterDetail `json:"tags_ignore"`
	Paths          workflowClassificationTriggerFilterDetail `json:"paths"`
	PathsIgnore    workflowClassificationTriggerFilterDetail `json:"paths_ignore"`
}

type workflowClassificationWorkflow struct {
	Workflow           string                                         `json:"workflow"`
	TriggerEvents      []string                                       `json:"trigger_events"`
	ExecutionSemantics string                                         `json:"execution_semantics"`
	EventSemantics     map[string]string                              `json:"event_semantics"`
	TriggerFilters     map[string]workflowClassificationTriggerFilter `json:"trigger_filters"`
	BlobSHA            string                                         `json:"blob_sha"`
}

type workflowClassificationCapabilities struct {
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

type workflowClassificationSelector struct {
	Group  *string  `json:"group"`
	Labels []string `json:"labels"`
}

func (s *workflowClassificationSelector) UnmarshalJSON(data []byte) error {
	var raw struct {
		Group  json.RawMessage `json:"group"`
		Labels []string        `json:"labels"`
	}
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	if raw.Group == nil {
		return errors.New("classification selector group must be present")
	}
	if string(raw.Group) == "null" {
		s.Group = nil
	} else {
		var group string
		if err := json.Unmarshal(raw.Group, &group); err != nil {
			return fmt.Errorf("classification selector group must be string or null: %w", err)
		}
		s.Group = &group
	}
	s.Labels = raw.Labels
	return nil
}

type workflowClassificationJob struct {
	Workflow                 string                              `json:"workflow"`
	Job                      string                              `json:"job"`
	Shape                    string                              `json:"shape"`
	SelectorState            string                              `json:"selector_state"`
	Selectors                []workflowClassificationSelector    `json:"selectors"`
	TargetUntrustedEphemeral bool                                `json:"target_untrusted_ephemeral"`
	Capabilities             *workflowClassificationCapabilities `json:"capabilities"`
	FindingCodes             []string                            `json:"finding_codes"`
}

type commandWorkflowClassifier struct {
	command string
	token   string
}

func validateExactExecutableCommandPath(kind, path string) error {
	if path == "" || strings.TrimSpace(path) != path || !filepath.IsAbs(path) {
		return fmt.Errorf("%s must be an exact absolute path", kind)
	}
	for _, r := range path {
		if unicode.IsControl(r) {
			return fmt.Errorf("%s must not contain control characters", kind)
		}
	}
	info, err := os.Stat(path)
	if err != nil {
		return fmt.Errorf("%s is not readable: %w", kind, err)
	}
	if info.IsDir() || info.Mode().Perm()&0o111 == 0 {
		return fmt.Errorf("%s must be an executable file", kind)
	}
	return nil
}

func validateClassifierCommandPath(path string) error {
	return validateExactExecutableCommandPath("classifier command", path)
}

func newCommandWorkflowClassifier(command, token string) (*commandWorkflowClassifier, error) {
	if err := validateClassifierCommandPath(command); err != nil {
		return nil, err
	}
	return &commandWorkflowClassifier{command: command, token: token}, nil
}

type boundedWriter struct {
	limit    int
	buf      bytes.Buffer
	overflow bool
}

func (w *boundedWriter) Write(p []byte) (int, error) {
	if w.buf.Len()+len(p) > w.limit {
		w.overflow = true
		return 0, fmt.Errorf("bounded output exceeds %d bytes", w.limit)
	}
	return w.buf.Write(p)
}

func (c *commandWorkflowClassifier) ClassifyWorkflow(ctx context.Context, repo, headSHA, treeSHA string) (*workflowClassificationReport, error) {
	cmd := exec.CommandContext(ctx, c.command, "--repository", repo, "--head-sha", headSHA, "--tree-sha", treeSHA)
	env := append([]string(nil), credentialScrubbedEnv(os.Environ())...)
	if c.token != "" {
		env = append(env, "GH_TOKEN="+c.token)
	}
	cmd.Env = env
	stdout := &boundedWriter{limit: maxClassificationReportBytes}
	stderr := &boundedWriter{limit: maxClassificationStderrBytes}
	cmd.Stdout = stdout
	cmd.Stderr = stderr
	runErr := cmd.Run()
	stderrText := redact(strings.TrimSpace(stderr.buf.String()), c.token)
	if stdout.overflow {
		return nil, errors.New("workflow classifier stdout exceeded the bounded report size")
	}
	if stderr.overflow {
		return nil, errors.New("workflow classifier stderr exceeded the bounded diagnostic size")
	}
	report, parseErr := parseWorkflowClassificationReport(stdout.buf.Bytes())
	if parseErr == nil {
		if runErr != nil && report.Status == "OBSERVED" {
			if stderrText != "" {
				return nil, fmt.Errorf("workflow classifier reported OBSERVED but failed: %w: %s", runErr, stderrText)
			}
			return nil, fmt.Errorf("workflow classifier reported OBSERVED but failed: %w", runErr)
		}
		return report, nil
	}
	if runErr != nil {
		if stderrText != "" {
			return nil, fmt.Errorf("workflow classifier failed: %w: %s", runErr, stderrText)
		}
		return nil, fmt.Errorf("workflow classifier failed: %w", runErr)
	}
	return nil, fmt.Errorf("parse workflow classifier output: %w", parseErr)
}

func parseWorkflowClassificationReport(data []byte) (*workflowClassificationReport, error) {
	if len(data) == 0 || len(data) > maxClassificationReportBytes {
		return nil, errors.New("classification report is empty or exceeds the bounded input size")
	}
	var report workflowClassificationReport
	dec := json.NewDecoder(bytes.NewReader(data))
	if err := dec.Decode(&report); err != nil {
		return nil, err
	}
	var trailing struct{}
	if err := dec.Decode(&trailing); err != io.EOF {
		if err == nil {
			return nil, errors.New("classification report has trailing data")
		}
		return nil, err
	}
	return &report, nil
}

func workflowTriggerEventPresent(workflow *workflowClassificationWorkflow, sourceEvent string) bool {
	for _, event := range workflow.TriggerEvents {
		if event == sourceEvent {
			return true
		}
	}
	return false
}

func directJobClassificationDecision(report *workflowClassificationReport, trigger *directTrigger, sourceEvent string) (*workflowClassificationJob, *workflowClassificationWorkflow, string) {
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
	job, reason = classifiedJobCapabilityDecision(job)
	return job, workflow, reason
}

func classificationCapabilitiesClean(capabilities *workflowClassificationCapabilities) bool {
	return len(capabilities.WritePermissions) == 0 &&
		!capabilities.PermissionScopeUnknown &&
		!capabilities.Environment &&
		len(capabilities.SecretReferences) == 0 &&
		!capabilities.SecretsInherit &&
		!capabilities.DeployOrHostControlLanguage &&
		!capabilities.SudoOrDockerLanguage &&
		!capabilities.ActionsArtifactDependency &&
		capabilities.ActionsArtifactStepCount == 0 &&
		!capabilities.ProvenanceAttestation
}

func classifiedJobForTrigger(report *workflowClassificationReport, trigger *directTrigger) (*workflowClassificationJob, string) {
	matches := make([]*workflowClassificationJob, 0, 1)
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

func classifiedWorkflowForTrigger(report *workflowClassificationReport, trigger *directTrigger) (*workflowClassificationWorkflow, string) {
	matches := make([]*workflowClassificationWorkflow, 0, 1)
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

func classifiedWorkflowEventDecision(workflow *workflowClassificationWorkflow, sourceEvent string) string {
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

func classifiedJobCapabilityDecision(job *workflowClassificationJob) (*workflowClassificationJob, string) {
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
	// manifest. Every other finding is either already represented by capability
	// evidence or unknown future contract surface, so it remains fail-closed.
	if job.Capabilities == nil {
		return job, "workflow_capability_coverage_missing"
	}
	if !classificationCapabilitiesClean(job.Capabilities) {
		return job, "workflow_capability_blocked"
	}
	for _, code := range job.FindingCodes {
		if !informationalOriginalLaneFinding(code) {
			return job, "workflow_capability_blocked"
		}
	}
	return job, ""
}
