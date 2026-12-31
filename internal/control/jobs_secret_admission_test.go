package control

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func TestJobAdmission_RuntimeSecretsPolicy(t *testing.T) {
	ctx := context.Background()
	h := newTestControlHarness(t)
	seedPolicy(t, h, domain.DispatchShadow, domain.DedupeDropIfQueued)
	pool, _, prf, src, _ := seedBasicInfra(t, h)

	// Create an ExecutionProfile that allowlists a single SecretRef.
	prfID, err := h.ids.NewEntityID(domain.KindExecutionProfile)
	if err != nil {
		t.Fatal(err)
	}
	prf.ID = prfID
	prf.AllowedSecretRefs = []string{"sec_allowed_deploy"}
	rawPrf, err := json.Marshal(prf)
	if err != nil {
		t.Fatal(err)
	}
	if err := h.store.Create(ctx, domain.KindExecutionProfile, rawPrf); err != nil {
		t.Fatal(err)
	}

	newImpact := func(refs []string, inherit bool) *domain.JobImpact {
		if refs == nil {
			refs = []string{}
		}
		now := h.clock.Now().UTC()
		imp := controlTestImpact(now)
		imp.FreshnessRef = "refs/heads/main"
		imp.SourceEvent = &domain.ImpactSourceEvent{
			EventType:                "push",
			Ref:                      "refs/heads/main",
			WorkflowPath:             ".github/workflows/deploy.yml",
			WorkflowJobID:            "deploy",
			WorkflowBlobSHA:          testImpactGitSHA('c'),
			TriggerEvents:            []string{"push"},
			ExecutionSemantics:       "EXACT_SOURCE_EVENT",
			SelectorState:            "STATIC",
			Selectors:                []domain.ImpactWorkflowSelector{{Labels: []string{"chefgroep-ci-oci"}}},
			TargetUntrustedEphemeral: false,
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
		}
		return imp
	}

	// 1. Trusted job with allowlisted SecretRef is admitted.
	okJob := controlImpactJob(pool.ID, src.ID, prf.ID, "secret-ok", newImpact([]string{"sec_allowed_deploy"}, false))
	if _, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "http-secret-ok", TenantID: "t-impact"}, okJob); err != nil {
		t.Fatalf("expected trusted job with allowlisted secret ref to be admitted: %v", err)
	}

	// 2. Trusted job requesting a SecretRef NOT in profile.AllowedSecretRefs is rejected.
	unlistedJob := controlImpactJob(pool.ID, src.ID, prf.ID, "secret-unlisted", newImpact([]string{"sec_not_allowed"}, false))
	if _, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "http-secret-unlisted", TenantID: "t-impact"}, unlistedJob); err == nil {
		t.Fatal("expected unlisted secret ref to be rejected at admission")
	}

	// 3. Untrusted job requesting an allowlisted SecretRef is rejected fail-closed.
	untrustedJob := controlImpactJob(pool.ID, src.ID, prf.ID, "secret-untrusted", newImpact([]string{"sec_allowed_deploy"}, false))
	untrustedJob.TrustTier = "untrusted"
	if _, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "http-secret-untrusted", TenantID: "t-impact"}, untrustedJob); err == nil {
		t.Fatal("expected untrusted job requesting secret refs to be rejected")
	}

	// 4. Trusted job with SecretsInherit: true is rejected fail-closed.
	inheritJob := controlImpactJob(pool.ID, src.ID, prf.ID, "secret-inherit", newImpact(nil, true))
	if _, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "http-secret-inherit", TenantID: "t-impact"}, inheritJob); err == nil {
		t.Fatal("expected secrets_inherit=true to be rejected")
	}
}
