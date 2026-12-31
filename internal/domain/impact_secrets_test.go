package domain_test

import (
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func baseTrustedImpactWithSecrets(refs []string, inherit, untrustedTarget bool) *domain.JobImpact {
	now := time.Unix(1700000000, 0).UTC()
	if refs == nil {
		refs = []string{}
	}
	return &domain.JobImpact{
		WorkloadID:       "app:deploy",
		WorkloadVersion:  "1",
		Repo:             "GroepOnline/app",
		HeadSHA:          strings.Repeat("a", 40),
		TreeSHA:          strings.Repeat("b", 40),
		Command:          "go test ./...",
		LockfileDigest:   "sha256:" + strings.Repeat("c", 64),
		Platform:         "linux/amd64",
		PolicyDigest:     "sha256:" + strings.Repeat("d", 64),
		ScanFreshnessSec: 300,
		ScannedAt:        now,
		FreshnessRef:     "refs/heads/main",
		DependencyClosure: []domain.ImpactDependency{
			{Name: "go", Digest: "sha256:" + strings.Repeat("e", 64)},
		},
		SourceEvent: &domain.ImpactSourceEvent{
			EventType:                "push",
			Ref:                      "refs/heads/main",
			WorkflowPath:             ".github/workflows/deploy.yml",
			WorkflowJobID:            "deploy",
			WorkflowBlobSHA:          strings.Repeat("f", 40),
			TriggerEvents:            []string{"push"},
			ExecutionSemantics:       "EXACT_SOURCE_EVENT",
			SelectorState:            "STATIC",
			Selectors:                []domain.ImpactWorkflowSelector{{Labels: []string{"chefgroep-ci-oci"}}},
			TargetUntrustedEphemeral: untrustedTarget,
			Capabilities: &domain.ImpactWorkflowCapabilities{
				WritePermissions:     []string{},
				PermissionResolution: "JOB_EXPLICIT",
				SecretReferences:     refs,
				SecretsInherit:       inherit,
			},
			FindingCodes:                []string{},
			ClassificationMode:          domain.ImpactWorkflowClassificationMode,
			ClassificationSchemaVersion: domain.ImpactWorkflowClassificationSchemaVersion,
			ClassificationObservedAt:    now,
		},
	}
}

func TestValidateJobImpactForTrustTier_SecretsPolicy(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name            string
		trustTier       string
		refs            []string
		inherit         bool
		untrustedTarget bool
		wantErr         bool
	}{
		{
			name:      "trusted tier allows explicit secret references",
			trustTier: "trusted",
			refs:      []string{"sec_deploy"},
			wantErr:   false,
		},
		{
			name:      "untrusted tier rejects explicit secret references",
			trustTier: "untrusted",
			refs:      []string{"sec_deploy"},
			wantErr:   true,
		},
		{
			name:      "empty trust tier fails closed",
			trustTier: "",
			refs:      []string{"sec_deploy"},
			wantErr:   true,
		},
		{
			name:      "secrets_inherit rejected even for trusted tier",
			trustTier: "trusted",
			inherit:   true,
			wantErr:   true,
		},
		{
			name:            "target_untrusted_ephemeral forces fail-closed even for trusted tier",
			trustTier:       "trusted",
			refs:            []string{"sec_deploy"},
			untrustedTarget: true,
			wantErr:         true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			impact := baseTrustedImpactWithSecrets(tc.refs, tc.inherit, tc.untrustedTarget)
			err := domain.ValidateJobImpactWithDependencies(impact, nil, tc.trustTier)
			if tc.wantErr && err == nil {
				t.Fatalf("expected error for %s, got nil", tc.name)
			}
			if !tc.wantErr && err != nil {
				t.Fatalf("unexpected error for %s: %v", tc.name, err)
			}
		})
	}
}

func TestJobValidate_TrustedWithExplicitSecretReferences(t *testing.T) {
	t.Parallel()
	now := time.Unix(1700000000, 0).UTC()
	trustedJob := domain.Job{
		ID:             "job_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		SchemaVersion:  domain.SchemaV1,
		Revision:       1,
		CreatedAt:      now,
		UpdatedAt:      now,
		TenantID:       "ten_01",
		PoolID:         "polp_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		SourceID:       "src_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		ProfileID:      "prf_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		TrustTier:      "trusted",
		HandoffMode:    domain.HandoffJITEphemeral,
		EstimatedUnits: 1,
		IdempotencyKey: "job-01",
		State:          domain.JobQueued,
		Priority:       1,
		Impact:         baseTrustedImpactWithSecrets([]string{"sec_deploy"}, false, false),
	}
	if err := trustedJob.Validate(); err != nil {
		t.Fatalf("expected trusted job with explicit secret_references to validate: %v", err)
	}

	untrustedJob := trustedJob
	untrustedJob.TrustTier = "untrusted"
	if err := untrustedJob.Validate(); err == nil {
		t.Fatal("expected untrusted job with secret_references to fail validation")
	}

	inheritJob := trustedJob
	inheritJob.Impact = baseTrustedImpactWithSecrets(nil, true, false)
	if err := inheritJob.Validate(); err == nil {
		t.Fatal("expected trusted job with secrets_inherit=true to fail validation")
	}
}
