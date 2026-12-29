package domain

import (
	"fmt"
	"strings"
	"testing"
	"time"
)

func validTestJobImpactWithConcurrency() *JobImpact {
	now := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	return &JobImpact{
		WorkloadID:        "ci-build",
		WorkloadVersion:   "v1",
		Repo:              "GroepOnline/Smart-load-orchestra",
		RepositoryID:      1001,
		HeadSHA:           strings.Repeat("a", 40),
		TreeSHA:           strings.Repeat("b", 40),
		Command:           "go test ./...",
		LockfileDigest:    "sha256:" + strings.Repeat("1", 64),
		Platform:          "linux/amd64",
		PolicyDigest:      "sha256:" + strings.Repeat("2", 64),
		ScanFreshnessSec:  60,
		ScannedAt:         now,
		DependencyClosure: []ImpactDependency{},
		SourceEvent: &ImpactSourceEvent{
			EventType:                "push",
			Ref:                      "refs/heads/main",
			WorkflowPath:             ".github/workflows/ci.yml",
			WorkflowJobID:            "test",
			WorkflowBlobSHA:          strings.Repeat("c", 40),
			TriggerEvents:            []string{"push"},
			ExecutionSemantics:       "EXACT_SOURCE_EVENT",
			SelectorState:            "STATIC",
			Selectors:                []ImpactWorkflowSelector{{Labels: []string{"amd64"}}},
			TargetUntrustedEphemeral: true,
			Concurrency: &ImpactWorkflowConcurrency{
				Group:            "nightly-deploy",
				CancelInProgress: true,
			},
			Capabilities: &ImpactWorkflowCapabilities{
				WritePermissions:     []string{},
				PermissionResolution: "JOB_EXPLICIT",
				SecretReferences:     []string{},
			},
			FindingCodes:                []string{},
			ClassificationMode:          ImpactWorkflowClassificationMode,
			ClassificationSchemaVersion: ImpactWorkflowClassificationSchemaVersion,
			ClassificationObservedAt:    now,
		},
	}
}

func validTestStep(stepID, tenantID string, deps ...WorkflowStepDependency) WorkflowStepTemplate {
	return WorkflowStepTemplate{
		StepID:         stepID,
		TenantID:       tenantID,
		PoolID:         "polp_01J00000000000000000000001",
		SourceID:       "src_01J00000000000000000000001",
		ProfileID:      "prf_01J00000000000000000000001",
		Priority:       10,
		TrustTier:      "trusted",
		HandoffMode:    HandoffJITEphemeral,
		EstimatedUnits: 1,
		DependsOn:      deps,
	}
}

func TestWorkflowTemplateDiamondAndTopologicalOrder(t *testing.T) {
	wf := WorkflowTemplate{
		Steps: []WorkflowStepTemplate{
			validTestStep("deploy", "tenant-a",
				WorkflowStepDependency{StepID: "test-a"},
				WorkflowStepDependency{StepID: "test-b", AllowFailure: true},
			),
			validTestStep("test-b", "tenant-a", WorkflowStepDependency{StepID: "build"}),
			validTestStep("test-a", "tenant-a", WorkflowStepDependency{StepID: "build"}),
			validTestStep("build", "tenant-a"),
		},
	}
	if err := wf.Validate(KindSchedule); err != nil {
		t.Fatalf("valid diamond workflow failed validation: %v", err)
	}
	ordered, err := wf.TopologicalOrder()
	if err != nil {
		t.Fatalf("TopologicalOrder: %v", err)
	}
	if len(ordered) != 4 {
		t.Fatalf("len(ordered) = %d, want 4", len(ordered))
	}
	pos := make(map[string]int, len(ordered))
	for i, s := range ordered {
		pos[s.StepID] = i
	}
	if pos["build"] >= pos["test-a"] || pos["build"] >= pos["test-b"] {
		t.Fatalf("build must precede test-a and test-b: %v", pos)
	}
	if pos["test-a"] >= pos["deploy"] || pos["test-b"] >= pos["deploy"] {
		t.Fatalf("test-a and test-b must precede deploy: %v", pos)
	}
}

func TestWorkflowTemplateValidationRejections(t *testing.T) {
	tooManyDeps := make([]WorkflowStepDependency, 0, MaxJobDependencies+1)
	steps := make([]WorkflowStepTemplate, 0, MaxJobDependencies+2)
	for i := 0; i < MaxJobDependencies+1; i++ {
		id := fmt.Sprintf("u%02d", i)
		steps = append(steps, validTestStep(id, "tenant-a"))
		tooManyDeps = append(tooManyDeps, WorkflowStepDependency{StepID: id})
	}
	steps = append(steps, validTestStep("sink", "tenant-a", tooManyDeps...))

	cases := []struct {
		name string
		wf   WorkflowTemplate
	}{
		{"empty steps", WorkflowTemplate{}},
		{"duplicate step_id", WorkflowTemplate{Steps: []WorkflowStepTemplate{
			validTestStep("dup", "tenant-a"),
			validTestStep("dup", "tenant-a"),
		}}},
		{"self dependency", WorkflowTemplate{Steps: []WorkflowStepTemplate{
			validTestStep("a", "tenant-a", WorkflowStepDependency{StepID: "a"}),
		}}},
		{"unknown dependency", WorkflowTemplate{Steps: []WorkflowStepTemplate{
			validTestStep("a", "tenant-a", WorkflowStepDependency{StepID: "missing"}),
		}}},
		{"cycle 2-node", WorkflowTemplate{Steps: []WorkflowStepTemplate{
			validTestStep("a", "tenant-a", WorkflowStepDependency{StepID: "b"}),
			validTestStep("b", "tenant-a", WorkflowStepDependency{StepID: "a"}),
		}}},
		{"cross-tenant steps", WorkflowTemplate{Steps: []WorkflowStepTemplate{
			validTestStep("a", "tenant-a"),
			validTestStep("b", "tenant-b", WorkflowStepDependency{StepID: "a"}),
		}}},
		{"too many dependencies", WorkflowTemplate{Steps: steps}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.wf.Validate(KindSchedule); err == nil {
				t.Fatalf("expected validation error for %s", tc.name)
			}
		})
	}
}

func TestScheduleWorkflowXORAndImpactValidation(t *testing.T) {
	now := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	base := Schedule{
		Envelope: Envelope{
			ID:            "sch_01J00000000000000000000001",
			SchemaVersion: "1.0",
			Revision:      1,
			CreatedAt:     now,
			UpdatedAt:     now,
		},
		Name:           "wf-sched",
		CronExpression: "0 * * * *",
		Timezone:       "UTC",
		OverlapPolicy:  OverlapSkip,
	}

	// Neither job_template nor workflow_template -> invalid.
	if err := base.Validate(); err == nil {
		t.Fatal("expected error when both job_template and workflow_template are empty")
	}

	// Both set -> invalid.
	both := base
	both.JobTemplate = validTestStep("a", "tenant-a").JobTemplate()
	both.WorkflowTemplate = &WorkflowTemplate{Steps: []WorkflowStepTemplate{validTestStep("a", "tenant-a")}}
	if err := both.Validate(); err == nil {
		t.Fatal("expected error when both job_template and workflow_template are set")
	}

	// Workflow-only with impact concurrency -> valid.
	wfOnly := base
	stepA := validTestStep("a", "tenant-a")
	stepA.Impact = validTestJobImpactWithConcurrency()
	wfOnly.WorkflowTemplate = &WorkflowTemplate{Steps: []WorkflowStepTemplate{stepA}}
	wfOnly.LastRunJobIDs = []string{"job_01J00000000000000000000001"}
	if err := wfOnly.Validate(); err != nil {
		t.Fatalf("expected valid workflow schedule, got %v", err)
	}

	// Bad last_run_job_ids entry -> invalid.
	badRun := wfOnly
	badRun.LastRunJobIDs = []string{"not_a_job_id"}
	if err := badRun.Validate(); err == nil {
		t.Fatal("expected error for invalid last_run_job_ids entry")
	}
}

func TestEventTriggerValidation(t *testing.T) {
	now := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	valid := EventTrigger{
		Envelope: Envelope{
			ID:            "trg_01J00000000000000000000001",
			SchemaVersion: "1.0",
			Revision:      1,
			CreatedAt:     now,
			UpdatedAt:     now,
		},
		Name:        "on-alert",
		TenantID:    "tenant-a",
		Enabled:     true,
		EventSource: EventTriggerSourceWebhook,
		EventTypes:  []string{"spoor.alert.fired"},
		JobTemplate: validTestStep("a", "tenant-a").JobTemplate(),
	}
	if err := valid.Validate(); err != nil {
		t.Fatalf("valid event trigger failed: %v", err)
	}
	if got := valid.EffectiveMaxTriggerDepth(); got != DefaultMaxEventTriggerDepth {
		t.Fatalf("EffectiveMaxTriggerDepth = %d, want %d", got, DefaultMaxEventTriggerDepth)
	}

	// Cross-tenant template -> invalid.
	cross := valid
	cross.JobTemplate.TenantID = "tenant-b"
	if err := cross.Validate(); err == nil {
		t.Fatal("expected error for cross-tenant job_template")
	}

	// Invalid source -> invalid.
	badSrc := valid
	badSrc.EventSource = "cron"
	if err := badSrc.Validate(); err == nil {
		t.Fatal("expected error for invalid event_source")
	}

	// Depth exceeding MaxEventTriggerDepth -> invalid.
	tooDeep := valid
	tooDeep.MaxTriggerDepth = MaxEventTriggerDepth + 1
	if err := tooDeep.Validate(); err == nil {
		t.Fatal("expected error for max_trigger_depth above cap")
	}
}
