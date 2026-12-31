package domain

import (
	"fmt"
	"strings"
	"testing"
)

func validTriggerContextFixture() TriggerContext {
	return TriggerContext{
		Source:    TriggerContextSourceWebhook,
		TriggerID: "trg_01J00000000000000000000001",
		EventID:   "evt_01J00000000000000000000002",
		EventType: "spoor.alert.fired",
		RawSource: "spoor",
		Subject:   "prod-api",
		Label:     "critical",
		HopDepth:  1,
		Labels: map[string]string{
			"service":  "api",
			"severity": "p1",
		},
		Bindings: &TriggerContextBindings{
			ExposeCoreFields: true,
			AllowedLabels:    []string{"service", "severity"},
		},
	}
}

func TestWorkflowStepArtifactInputsValidation(t *testing.T) {
	validStep := validTestStep("package", "tenant-a", WorkflowStepDependency{
		StepID: "build",
		ArtifactInputs: []ArtifactInput{
			{Path: "dist/*.tar.gz", Dest: "in/artifacts", Required: true},
		},
	})
	wf := WorkflowTemplate{
		Steps: []WorkflowStepTemplate{
			validTestStep("build", "tenant-a"),
			validStep,
		},
	}
	if err := wf.Validate(KindSchedule); err != nil {
		t.Fatalf("valid artifact_inputs rejected: %v", err)
	}

	tooMany := make([]ArtifactInput, MaxJobDependencyArtifactInputs+1)
	for i := range tooMany {
		tooMany[i] = ArtifactInput{Path: fmt.Sprintf("dist/f%d.bin", i)}
	}
	cases := []struct {
		name   string
		inputs []ArtifactInput
	}{
		{"empty_path", []ArtifactInput{{Path: ""}}},
		{"traversal_path", []ArtifactInput{{Path: "../secret"}}},
		{"traversal_dest", []ArtifactInput{{Path: "dist/app", Dest: "../escape"}}},
		{"absolute_dest", []ArtifactInput{{Path: "dist/app", Dest: "/etc/passwd"}}},
		{"exceeds_32", tooMany},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			bad := WorkflowTemplate{
				Steps: []WorkflowStepTemplate{
					validTestStep("build", "tenant-a"),
					validTestStep("package", "tenant-a", WorkflowStepDependency{
						StepID:         "build",
						ArtifactInputs: tc.inputs,
					}),
				},
			}
			if err := bad.Validate(KindEventTrigger); err == nil {
				t.Fatalf("expected validation error for %s", tc.name)
			}
		})
	}
}

func TestTriggerContextValidationBoundsAndControls(t *testing.T) {
	valid := validTriggerContextFixture()
	if err := valid.Validate(KindJob, "trigger_context"); err != nil {
		t.Fatalf("valid webhook TriggerContext rejected: %v", err)
	}
	sched := TriggerContext{
		Source:     TriggerContextSourceSchedule,
		ScheduleID: "sch_01J00000000000000000000001",
		EventType:  "schedule.fired",
		Subject:    "nightly-release",
	}
	if err := sched.Validate(KindJob, "trigger_context"); err != nil {
		t.Fatalf("valid schedule TriggerContext rejected: %v", err)
	}

	tooManyLabels := make(map[string]string, MaxTriggerContextLabels+1)
	for i := range MaxTriggerContextLabels + 1 {
		tooManyLabels[fmt.Sprintf("k%02d", i)] = "v"
	}
	oversizedPayload := make(map[string]string, 20)
	for i := range 20 {
		oversizedPayload[fmt.Sprintf("k%02d", i)] = strings.Repeat("a", MaxTriggerContextLabelValueBytes)
	}

	cases := []struct {
		name   string
		mutate func(*TriggerContext)
	}{
		{"invalid_source", func(tc *TriggerContext) { tc.Source = "unknown" }},
		{"missing_trigger_id", func(tc *TriggerContext) { tc.TriggerID = "" }},
		{"both_ids", func(tc *TriggerContext) { tc.ScheduleID = "sch_01J00000000000000000000001" }},
		{"missing_schedule_id", func(tc *TriggerContext) {
			tc.Source = TriggerContextSourceSchedule
			tc.TriggerID = ""
			tc.ScheduleID = ""
		}},
		{"hop_depth_negative", func(tc *TriggerContext) { tc.HopDepth = -1 }},
		{"hop_depth_over_max", func(tc *TriggerContext) { tc.HopDepth = MaxEventTriggerDepth + 1 }},
		{"subject_nul", func(tc *TriggerContext) { tc.Subject = "prod\x00api" }},
		{"subject_newline", func(tc *TriggerContext) { tc.Subject = "prod\napi" }},
		{"subject_too_long", func(tc *TriggerContext) { tc.Subject = strings.Repeat("x", MaxTriggerContextFieldBytes+1) }},
		{"too_many_labels", func(tc *TriggerContext) { tc.Labels = tooManyLabels }},
		{"label_key_too_long", func(tc *TriggerContext) {
			tc.Labels = map[string]string{strings.Repeat("k", MaxTriggerContextLabelKeyBytes+1): "v"}
		}},
		{"label_key_bad_char", func(tc *TriggerContext) {
			tc.Labels = map[string]string{"bad key": "v"}
		}},
		{"label_value_too_long", func(tc *TriggerContext) {
			tc.Labels = map[string]string{"k": strings.Repeat("v", MaxTriggerContextLabelValueBytes+1)}
		}},
		{"label_value_control_char", func(tc *TriggerContext) {
			tc.Labels = map[string]string{"k": "line1\r\nline2"}
		}},
		{"payload_over_8kib", func(tc *TriggerContext) { tc.Labels = oversizedPayload }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := validTriggerContextFixture()
			tc.mutate(&got)
			if err := got.Validate(KindJob, "trigger_context"); err == nil {
				t.Fatalf("expected validation error for %s", tc.name)
			}
		})
	}
}

func TestTriggerContextBindingsValidationAndClone(t *testing.T) {
	tooMany := make([]string, MaxTriggerContextLabels+1)
	for i := range tooMany {
		tooMany[i] = fmt.Sprintf("k%02d", i)
	}
	cases := []struct {
		name     string
		bindings TriggerContextBindings
	}{
		{"too_many", TriggerContextBindings{AllowedLabels: tooMany}},
		{"duplicate", TriggerContextBindings{AllowedLabels: []string{"env", "env"}}},
		{"env_collision", TriggerContextBindings{AllowedLabels: []string{"foo-bar", "foo_bar"}}},
		{"empty_key", TriggerContextBindings{AllowedLabels: []string{""}}},
		{"punctuation_only", TriggerContextBindings{AllowedLabels: []string{"---"}}},
		{"key_over_64", TriggerContextBindings{AllowedLabels: []string{strings.Repeat("a", MaxTriggerContextLabelKeyBytes+1)}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.bindings.Validate(KindEventTrigger, "trigger_context_bindings"); err == nil {
				t.Fatalf("expected bindings validation error for %s", tc.name)
			}
		})
	}

	orig := validTriggerContextFixture()
	cloned := orig.Clone()
	cloned.Labels["service"] = "mutated"
	cloned.Bindings.AllowedLabels[0] = "mutated"
	if orig.Labels["service"] != "api" || orig.Bindings.AllowedLabels[0] != "service" {
		t.Fatalf("Clone did not isolate mutable maps/slices: orig=%+v", orig)
	}

	// ScheduleJobTemplate.IsZero must detect TriggerContextBindings.
	tpl := ScheduleJobTemplate{TriggerContextBindings: &TriggerContextBindings{ExposeCoreFields: true}}
	if tpl.IsZero() {
		t.Fatal("ScheduleJobTemplate with TriggerContextBindings must not be zero")
	}

	// Approval gate steps reject trigger_context_bindings.
	gate := WorkflowStepTemplate{
		StepID:                 "approve",
		Kind:                   JobKindApprovalGate,
		TenantID:               "tenant-a",
		Priority:               10,
		TrustTier:              "trusted",
		TriggerContextBindings: &TriggerContextBindings{ExposeCoreFields: true},
	}
	wf := WorkflowTemplate{Steps: []WorkflowStepTemplate{gate}}
	if err := wf.Validate(KindSchedule); err == nil {
		t.Fatal("expected approval_gate step with trigger_context_bindings to fail validation")
	}
}
