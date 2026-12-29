package domain

import (
	"strings"
	"testing"
	"time"
)

func validArtifactTestJob() Job {
	return Job{
		Envelope: Envelope{
			ID:            "job_01ARZ3NDEKTSV4RRFFQ69G5FAV",
			SchemaVersion: SchemaV1,
			Revision:      1,
			CreatedAt:     time.Unix(1700000000, 0).UTC(),
			UpdatedAt:     time.Unix(1700000000, 0).UTC(),
		},
		TenantID:       "tenant-a",
		PoolID:         "polp_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		SourceID:       "src_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		ProfileID:      "prf_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		Priority:       10,
		TrustTier:      "standard",
		HandoffMode:    HandoffJITEphemeral,
		EstimatedUnits: 1,
		IdempotencyKey: "k-artifact-inputs",
		State:          JobQueued,
	}
}

func TestJobDependencyArtifactInputsValidation(t *testing.T) {
	up1 := "job_01ARZ3NDEKTSV4RRFFQ69G5FAW"
	up2 := "job_01ARZ3NDEKTSV4RRFFQ69G5FAX"

	valid := validArtifactTestJob()
	valid.DependsOn = []JobDependency{
		{
			JobID: up1,
			ArtifactInputs: []ArtifactInput{
				{UpstreamPath: "dist/app.bin", DestPath: "bin/app.bin", Required: true},
				{UpstreamPath: "dist/*.sha256", DestPath: "checksums", Required: false},
			},
		},
	}
	if err := valid.Validate(); err != nil {
		t.Fatalf("valid ArtifactInputs rejected: %v", err)
	}

	cases := []struct {
		name string
		deps []JobDependency
	}{
		{
			name: "upstream traversal",
			deps: []JobDependency{{JobID: up1, ArtifactInputs: []ArtifactInput{{UpstreamPath: "../secret", DestPath: "in/secret"}}}},
		},
		{
			name: "dest traversal",
			deps: []JobDependency{{JobID: up1, ArtifactInputs: []ArtifactInput{{UpstreamPath: "dist/a", DestPath: "../outside"}}}},
		},
		{
			name: "dest absolute path",
			deps: []JobDependency{{JobID: up1, ArtifactInputs: []ArtifactInput{{UpstreamPath: "dist/a", DestPath: "/etc/passwd"}}}},
		},
		{
			name: "dest glob wildcard rejected",
			deps: []JobDependency{{JobID: up1, ArtifactInputs: []ArtifactInput{{UpstreamPath: "dist/*.bin", DestPath: "out/*.bin"}}}},
		},
		{
			name: "duplicate dest_path across dependencies",
			deps: []JobDependency{
				{JobID: up1, ArtifactInputs: []ArtifactInput{{UpstreamPath: "dist/a", DestPath: "staged/out"}}},
				{JobID: up2, ArtifactInputs: []ArtifactInput{{UpstreamPath: "dist/b", DestPath: "staged/out"}}},
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			j := validArtifactTestJob()
			j.DependsOn = tc.deps
			if err := j.Validate(); err == nil {
				t.Fatalf("%s: expected validation error", tc.name)
			}
		})
	}
}

func TestImpactCapabilitiesActionsArtifactMapping(t *testing.T) {
	now := time.Unix(1700000000, 0).UTC()
	makeJobWithArtifactSteps := func(steps int64, artifactPaths []string, deps []JobDependency) Job {
		j := validArtifactTestJob()
		j.DependsOn = deps
		j.Impact = &JobImpact{
			WorkloadID:       "w1",
			WorkloadVersion:  "v1",
			Repo:             "org/repo",
			HeadSHA:          strings.Repeat("a", 40),
			TreeSHA:          strings.Repeat("b", 40),
			Command:          "go test ./...",
			LockfileDigest:   "sha256:" + strings.Repeat("c", 64),
			Platform:         "linux/amd64",
			PolicyDigest:     "sha256:" + strings.Repeat("d", 64),
			ScanFreshnessSec: 300,
			ScannedAt:        now,
			DependencyClosure: []ImpactDependency{
				{Name: "mod", Digest: "sha256:" + strings.Repeat("e", 64)},
			},
			UnknownChanges: true,
			ArtifactPaths:  artifactPaths,
			SourceEvent: &ImpactSourceEvent{
				EventType:          "push",
				Ref:                "refs/heads/main",
				WorkflowPath:       ".github/workflows/ci.yml",
				WorkflowJobID:      "test",
				WorkflowBlobSHA:    strings.Repeat("f", 40),
				TriggerEvents:      []string{"push"},
				ExecutionSemantics: "EXACT_SOURCE_EVENT",
				SelectorState:      "STATIC",
				Selectors:          []ImpactWorkflowSelector{{Labels: []string{"ubuntu-latest"}}},
				Capabilities: &ImpactWorkflowCapabilities{
					WritePermissions:          []string{},
					PermissionResolution:      "JOB_EXPLICIT",
					SecretReferences:          []string{},
					ActionsArtifactDependency: steps > 0,
					ActionsArtifactStepCount:  steps,
				},
				FindingCodes:                []string{"ACTIONS_ARTIFACT_DEPENDENCY"},
				ClassificationMode:          "READ_ONLY_EXACT_WORKFLOW_CLASSIFICATION_NO_ADMISSION",
				ClassificationSchemaVersion: 1,
				ClassificationObservedAt:    now,
			},
		}
		return j
	}

	up := "job_01ARZ3NDEKTSV4RRFFQ69G5FAW"
	admitted := makeJobWithArtifactSteps(2, []string{"dist/test.xml"}, []JobDependency{
		{JobID: up, ArtifactInputs: []ArtifactInput{{UpstreamPath: "dist/app", DestPath: "bin/app", Required: true}}},
	})
	if err := admitted.Validate(); err != nil {
		t.Fatalf("mapped artifact steps should be admitted: %v", err)
	}

	unmapped := makeJobWithArtifactSteps(2, []string{"dist/test.xml"}, nil)
	if err := unmapped.Validate(); err == nil {
		t.Fatal("under-mapped artifact steps must be rejected fail-closed")
	}

	noMapping := makeJobWithArtifactSteps(1, nil, nil)
	if err := noMapping.Validate(); err == nil {
		t.Fatal("unmapped artifact step must be rejected fail-closed")
	}
}
