package domain

import (
	"strings"
	"testing"
	"time"
)

func TestJobDependencyArtifactInputsValidation(t *testing.T) {
	now := time.Date(2026, 4, 1, 0, 0, 0, 0, time.UTC)
	baseJob := func(deps []JobDependency) Job {
		return Job{
			Envelope: Envelope{
				ID:            "job_01J00000000000000000000010",
				SchemaVersion: SchemaV1,
				Revision:      1,
				CreatedAt:     now,
				UpdatedAt:     now,
			},
			TenantID:       "tenant-a",
			PoolID:         "polp_01J00000000000000000000001",
			SourceID:       "src_01J00000000000000000000001",
			ProfileID:      "prf_01J00000000000000000000001",
			TrustTier:      "standard",
			HandoffMode:    HandoffJITEphemeral,
			EstimatedUnits: 1,
			IdempotencyKey: "idem-art-1",
			State:          JobQueued,
			DependsOn:      deps,
		}
	}

	valid := baseJob([]JobDependency{{
		JobID: "job_01J00000000000000000000001",
		ArtifactInputs: []ArtifactInput{
			{Path: "dist/app.tar.gz", Dest: "in/app.tar.gz", Required: true},
			{Path: "reports/**/*.xml", Dest: "in/reports", Required: false},
		},
	}})
	if err := valid.Validate(); err != nil {
		t.Fatalf("valid artifact_inputs rejected: %v", err)
	}

	cases := []struct {
		name  string
		input ArtifactInput
	}{
		{"empty path", ArtifactInput{Path: ""}},
		{"traversal path", ArtifactInput{Path: "../secret.txt"}},
		{"absolute path", ArtifactInput{Path: "/etc/passwd"}},
		{"control char path", ArtifactInput{Path: "dist/app\x00.bin"}},
		{"traversal dest", ArtifactInput{Path: "dist/a.bin", Dest: "../out.bin"}},
		{"absolute dest", ArtifactInput{Path: "dist/a.bin", Dest: "/tmp/out.bin"}},
		{"glob in dest", ArtifactInput{Path: "dist/a.bin", Dest: "out/*.bin"}},
		{"control char dest", ArtifactInput{Path: "dist/a.bin", Dest: "out/\nfile"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			j := baseJob([]JobDependency{{
				JobID:          "job_01J00000000000000000000001",
				ArtifactInputs: []ArtifactInput{tc.input},
			}})
			if err := j.Validate(); err == nil {
				t.Fatalf("expected validation error for %s, got nil", tc.name)
			}
		})
	}

	tooMany := make([]ArtifactInput, MaxJobDependencyArtifactInputs+1)
	for i := range tooMany {
		tooMany[i] = ArtifactInput{Path: "dist/f.bin"}
	}
	jTooMany := baseJob([]JobDependency{{
		JobID:          "job_01J00000000000000000000001",
		ArtifactInputs: tooMany,
	}})
	if err := jTooMany.Validate(); err == nil || !strings.Contains(err.Error(), "at most 32") {
		t.Fatalf("expected max artifact_inputs error, got %v", err)
	}
}

func TestValidateJobImpactMappedArtifactCapabilities(t *testing.T) {
	sha40 := strings.Repeat("a", 40)
	tree40 := strings.Repeat("b", 40)
	blob40 := strings.Repeat("c", 40)
	makeImpact := func(stepCount int64, artifactPaths []string) *JobImpact {
		return &JobImpact{
			WorkloadID:        "w1",
			WorkloadVersion:   "v1",
			Repo:              "org/repo",
			RepositoryID:      42,
			HeadSHA:           sha40,
			TreeSHA:           tree40,
			Platform:          "linux/amd64",
			Command:           "go test ./...",
			LockfileDigest:    "sha256:" + strings.Repeat("d", 64),
			PolicyDigest:      "sha256:" + strings.Repeat("e", 64),
			ScannedAt:         time.Date(2026, 4, 1, 0, 0, 0, 0, time.UTC),
			DependencyClosure: []ImpactDependency{},
			ArtifactPaths:     artifactPaths,
			SourceEvent: &ImpactSourceEvent{
				EventType:                   "push",
				Ref:                         "refs/heads/main",
				WorkflowPath:                ".github/workflows/ci.yml",
				WorkflowJobID:               "build",
				WorkflowBlobSHA:             blob40,
				TriggerEvents:               []string{"push"},
				ExecutionSemantics:          "EXACT_SOURCE_EVENT",
				SelectorState:               "STATIC",
				Selectors:                   []ImpactWorkflowSelector{{Labels: []string{"ubuntu-latest"}}},
				ClassificationMode:          "READ_ONLY_EXACT_WORKFLOW_CLASSIFICATION_NO_ADMISSION",
				ClassificationSchemaVersion: 1,
				ClassificationObservedAt:    time.Date(2026, 4, 1, 0, 0, 0, 0, time.UTC),
				FindingCodes:                []string{"ACTIONS_ARTIFACT_DEPENDENCY"},
				Capabilities: &ImpactWorkflowCapabilities{
					PermissionResolution:      "JOB_EXPLICIT",
					WritePermissions:          []string{},
					SecretReferences:          []string{},
					ActionsArtifactDependency: stepCount > 0,
					ActionsArtifactStepCount:  stepCount,
				},
			},
		}
	}

	// Unmapped artifact step must fail closed.
	if err := ValidateJobImpactWithDependencies(makeImpact(1, nil), nil); err == nil {
		t.Fatal("expected unmapped ActionsArtifactDependency to fail closed")
	}
	// Partially mapped (2 steps, 1 declared) must fail closed.
	if err := ValidateJobImpactWithDependencies(makeImpact(2, []string{"dist/app.bin"}), nil); err == nil {
		t.Fatal("expected partially mapped ActionsArtifactDependency to fail closed")
	}
	// Fully mapped via ArtifactPaths (1 upload step) must be admitted.
	if err := ValidateJobImpactWithDependencies(makeImpact(1, []string{"dist/app.bin"}), nil); err != nil {
		t.Fatalf("expected mapped upload step to be admitted, got %v", err)
	}
	// Fully mapped via ArtifactPaths + DependsOn.ArtifactInputs (2 steps) must be admitted.
	deps := []JobDependency{{
		JobID:          "job_01J00000000000000000000001",
		ArtifactInputs: []ArtifactInput{{Path: "dist/app.bin", Dest: "in/app.bin", Required: true}},
	}}
	if err := ValidateJobImpactWithDependencies(makeImpact(2, []string{"out/result.xml"}), deps); err != nil {
		t.Fatalf("expected mapped upload+download steps to be admitted, got %v", err)
	}
}
