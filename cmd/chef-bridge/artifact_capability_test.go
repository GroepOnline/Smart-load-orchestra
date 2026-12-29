package main

import (
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func TestDirectJobClassificationDecisionMappedArtifactSteps(t *testing.T) {
	trigger := &directTrigger{
		WorkflowPath: ".github/workflows/ci.yml",
		JobID:        "build",
		ArtifactPaths: []string{
			"dist/app.bin",
		},
		ArtifactInputs: []domain.ArtifactInput{
			{UpstreamPath: "gen/schema.json", DestPath: "in/schema.json", Required: true},
		},
	}
	report := &workflowClassificationReport{
		Workflows: []workflowClassificationWorkflow{
			{
				Workflow:           ".github/workflows/ci.yml",
				BlobSHA:            "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
				TriggerEvents:      []string{"push"},
				EventSemantics:     map[string]string{"push": "EXACT_SOURCE_EVENT"},
				ExecutionSemantics: "EXACT_SOURCE_EVENT",
			},
		},
		Jobs: []workflowClassificationJob{
			{
				Workflow:      ".github/workflows/ci.yml",
				Job:           "build",
				Shape:         "JOB",
				SelectorState: "STATIC",
				Selectors:     []workflowClassificationSelector{{Labels: []string{"ubuntu-latest"}}},
				Capabilities: &workflowClassificationCapabilities{
					WritePermissions:          []string{},
					PermissionResolution:      "JOB_EXPLICIT",
					SecretReferences:          []string{},
					ActionsArtifactDependency: true,
					ActionsArtifactStepCount:  2,
				},
				FindingCodes: []string{"ACTIONS_ARTIFACT_DEPENDENCY"},
			},
		},
	}

	if job, _, reason := directJobClassificationDecision(report, trigger, "push"); reason != "" || job == nil {
		t.Fatalf("expected mapped artifact steps to be admitted, got reason=%q", reason)
	}

	// Under-mapped steps must remain rejected fail-closed.
	report.Jobs[0].Capabilities.ActionsArtifactStepCount = 3
	if _, _, reason := directJobClassificationDecision(report, trigger, "push"); reason != "workflow_capability_blocked" {
		t.Fatalf("expected workflow_capability_blocked for under-mapped steps, got %q", reason)
	}

	// Unmapped trigger must remain rejected fail-closed.
	report.Jobs[0].Capabilities.ActionsArtifactStepCount = 1
	unmappedTrigger := &directTrigger{WorkflowPath: ".github/workflows/ci.yml", JobID: "build"}
	if _, _, reason := directJobClassificationDecision(report, unmappedTrigger, "push"); reason != "workflow_capability_blocked" {
		t.Fatalf("expected workflow_capability_blocked for unmapped trigger, got %q", reason)
	}
}
