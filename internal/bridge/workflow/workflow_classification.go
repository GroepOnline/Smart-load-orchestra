package workflow

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/bridge/control"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

const (
	CIRunnersClassificationMode          = domain.ImpactWorkflowClassificationMode
	CIRunnersClassificationSchemaVersion = 1
	maxClassificationReportBytes         = 8 << 20
	maxClassificationStderrBytes         = 8 << 10
)

var RequiredClassificationControls = []string{
	"compare the classified head with the current branch/pull-request head immediately before execution",
	"dedupe execution by repository, source type, ref or pull number and exact head SHA in Smart-load-orchestra",
	"execute only within the admitted trust/capability class of the selected route",
	"treat UNKNOWN or incomplete classification as red/unknown, never as permission to execute",
	"publish evidence only as distinct local/* check-runs for the exact head/tree, never as replacement required checks",
	"resolve GitHub event-specific workflow selection before execution; pull_request_target uses trusted-base workflow semantics and is never ordinary candidate execution",
}

type WorkflowClassifier interface {
	ClassifyWorkflow(ctx context.Context, repo, headSHA, treeSHA string) (*WorkflowClassificationReport, error)
}

type WorkflowClassificationReport struct {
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
	Workflows        []WorkflowClassificationWorkflow `json:"workflows"`
	Jobs             []WorkflowClassificationJob      `json:"jobs"`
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

type WorkflowClassificationWorkflow struct {
	Workflow           string                                         `json:"workflow"`
	TriggerEvents      []string                                       `json:"trigger_events"`
	ExecutionSemantics string                                         `json:"execution_semantics"`
	EventSemantics     map[string]string                              `json:"event_semantics"`
	TriggerFilters     map[string]workflowClassificationTriggerFilter `json:"trigger_filters"`
	BlobSHA            string                                         `json:"blob_sha"`
}

type WorkflowClassificationCapabilities struct {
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

type WorkflowClassificationSelector struct {
	Group  *string  `json:"group"`
	Labels []string `json:"labels"`
}

func (s *WorkflowClassificationSelector) UnmarshalJSON(data []byte) error {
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

type WorkflowClassificationJob struct {
	Workflow                 string                              `json:"workflow"`
	Job                      string                              `json:"job"`
	Shape                    string                              `json:"shape"`
	SelectorState            string                              `json:"selector_state"`
	Selectors                []WorkflowClassificationSelector    `json:"selectors"`
	TargetUntrustedEphemeral bool                                `json:"target_untrusted_ephemeral"`
	Capabilities             *WorkflowClassificationCapabilities `json:"capabilities"`
	FindingCodes             []string                            `json:"finding_codes"`
}

type CommandWorkflowClassifier struct {
	command string
	token   string
}

func validateClassifierCommandPath(path string) error {
	return control.ValidateExactExecutableCommandPath("classifier command", path)
}

func NewCommandWorkflowClassifier(command, token string) (*CommandWorkflowClassifier, error) {
	if err := validateClassifierCommandPath(command); err != nil {
		return nil, err
	}
	return &CommandWorkflowClassifier{command: command, token: token}, nil
}

func (c *CommandWorkflowClassifier) ClassifyWorkflow(ctx context.Context, repo, headSHA, treeSHA string) (*WorkflowClassificationReport, error) {
	cmd := exec.CommandContext(ctx, c.command, "--repository", repo, "--head-sha", headSHA, "--tree-sha", treeSHA) //nolint:gosec // internal developer tool invokes controlled subprocess
	env := append([]string(nil), control.CredentialScrubbedEnv(os.Environ())...)
	if c.token != "" {
		env = append(env, "GH_TOKEN="+c.token)
	}
	cmd.Env = env
	stdout := &control.BoundedWriter{Limit: maxClassificationReportBytes}
	stderr := &control.BoundedWriter{Limit: maxClassificationStderrBytes}
	cmd.Stdout = stdout
	cmd.Stderr = stderr
	runErr := cmd.Run()
	stderrText := control.Redact(strings.TrimSpace(stderr.Buf.String()), c.token)
	if stdout.Overflow {
		return nil, errors.New("workflow classifier stdout exceeded the bounded report size")
	}
	if stderr.Overflow {
		return nil, errors.New("workflow classifier stderr exceeded the bounded diagnostic size")
	}
	report, parseErr := parseWorkflowClassificationReport(stdout.Buf.Bytes())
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

func parseWorkflowClassificationReport(data []byte) (*WorkflowClassificationReport, error) {
	if len(data) == 0 || len(data) > maxClassificationReportBytes {
		return nil, errors.New("classification report is empty or exceeds the bounded input size")
	}
	var report WorkflowClassificationReport
	dec := json.NewDecoder(bytes.NewReader(data))
	if err := dec.Decode(&report); err != nil {
		return nil, err
	}
	var trailing struct{}
	if err := dec.Decode(&trailing); !errors.Is(err, io.EOF) {
		if err == nil {
			return nil, errors.New("classification report has trailing data")
		}
		return nil, err
	}
	return &report, nil
}
