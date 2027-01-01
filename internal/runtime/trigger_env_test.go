package runtime

import (
	"context"
	"slices"
	"strings"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func TestProjectTriggerContextEnvOptInAndAllowlist(t *testing.T) {
	base := &domain.TriggerContext{
		Source:    domain.TriggerContextSourceWebhook,
		TriggerID: "trg_01J00000000000000000000001",
		EventID:   "evt_01J00000000000000000000002",
		EventType: "spoor.alert.fired",
		RawSource: "spoor",
		Subject:   "prod-api",
		Label:     "critical",
		HopDepth:  2,
		Labels: map[string]string{
			"service":      "checkout",
			"alert-region": "eu-west",
			"secret_extra": "must-not-leak",
		},
	}

	// Nil bindings must inject nothing (opt-in fail-closed).
	env, err := projectTriggerContextEnv(base)
	if err != nil {
		t.Fatalf("nil bindings error: %v", err)
	}
	if len(env) != 0 {
		t.Fatalf("expected empty env without bindings, got %v", env)
	}

	// Core fields + allowlisted labels only.
	withBindings := base.Clone()
	withBindings.Bindings = &domain.TriggerContextBindings{
		ExposeCoreFields: true,
		AllowedLabels:    []string{"alert-region", "service", "missing"},
	}
	env, err = projectTriggerContextEnv(withBindings)
	if err != nil {
		t.Fatalf("projectTriggerContextEnv: %v", err)
	}
	want := []string{
		"CHEF_TRIGGER_SOURCE=webhook",
		"CHEF_TRIGGER_ID=trg_01J00000000000000000000001",
		"CHEF_TRIGGER_EVENT_ID=evt_01J00000000000000000000002",
		"CHEF_TRIGGER_EVENT_TYPE=spoor.alert.fired",
		"CHEF_TRIGGER_RAW_SOURCE=spoor",
		"CHEF_TRIGGER_SUBJECT=prod-api",
		"CHEF_TRIGGER_LABEL=critical",
		"CHEF_TRIGGER_HOP_DEPTH=2",
		"CHEF_TRIGGER_LABEL_ALERT_REGION=eu-west",
		"CHEF_TRIGGER_LABEL_SERVICE=checkout",
	}
	if !slices.Equal(env, want) {
		t.Fatalf("env =\n%v\nwant:\n%v", env, want)
	}
}

func TestProjectTriggerContextEnvRejectsMalformedAndReservedPrefix(t *testing.T) {
	if err := validateEnvAllowlist([]string{"PATH", "CHEF_TRIGGER_SOURCE"}); err == nil {
		t.Fatal("expected validateEnvAllowlist to reject CHEF_TRIGGER_* prefix")
	}

	cases := []struct {
		name string
		tc   *domain.TriggerContext
	}{
		{
			name: "newline_in_subject",
			tc: &domain.TriggerContext{
				Source:    domain.TriggerContextSourceWebhook,
				TriggerID: "trg_01J00000000000000000000001",
				Subject:   "bad\nvalue",
				Bindings:  &domain.TriggerContextBindings{ExposeCoreFields: true},
			},
		},
		{
			name: "nul_in_label",
			tc: &domain.TriggerContext{
				Source:    domain.TriggerContextSourceWebhook,
				TriggerID: "trg_01J00000000000000000000001",
				Labels:    map[string]string{"svc": "api\x00"},
				Bindings:  &domain.TriggerContextBindings{AllowedLabels: []string{"svc"}},
			},
		},
		{
			name: "oversized_label_value",
			tc: &domain.TriggerContext{
				Source:    domain.TriggerContextSourceWebhook,
				TriggerID: "trg_01J00000000000000000000001",
				Labels:    map[string]string{"svc": strings.Repeat("x", domain.MaxTriggerContextLabelValueBytes+1)},
				Bindings:  &domain.TriggerContextBindings{AllowedLabels: []string{"svc"}},
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := projectTriggerContextEnv(tc.tc); err == nil {
				t.Fatalf("expected fail-closed rejection for %s", tc.name)
			}
		})
	}
}

func TestJobImpactPrepareInjectsTriggerContextWithoutRewritingCommand(t *testing.T) {
	remoteBase, sha, tree := createExactGitRemote(t)
	cmd := `printf '%s:%s' "$CHEF_TRIGGER_EVENT_TYPE" "$CHEF_TRIGGER_LABEL_SEVERITY"`
	impact := validPrepareImpact(sha, tree, cmd)
	job := AttemptJob{
		JobID:  "job_01J00000000000000000000010",
		Impact: impact,
		TriggerContext: &domain.TriggerContext{
			Source:    domain.TriggerContextSourceWebhook,
			TriggerID: "trg_01J00000000000000000000001",
			EventID:   "evt_01J00000000000000000000002",
			EventType: "spoor.alert.fired",
			Labels:    map[string]string{"severity": "p1", "ignored": "no"},
			Bindings: &domain.TriggerContextBindings{
				ExposeCoreFields: true,
				AllowedLabels:    []string{"severity"},
			},
		},
	}
	prepare, _ := newTestJobImpactPrepare(t, remoteBase, job)
	prepared, err := prepare(context.Background(), Attempt{ID: "att_01J00000000000000000000010", JobID: job.JobID, IsolationClass: "process"})
	if err != nil {
		t.Fatalf("prepare: %v", err)
	}
	t.Cleanup(func() { _ = prepared.Cleanup() })

	if !slices.Equal(prepared.Argv, []string{"sh", "-c", cmd}) {
		t.Fatalf("command was rewritten: %v", prepared.Argv)
	}
	if !slices.Contains(prepared.Env, "CHEF_TRIGGER_EVENT_TYPE=spoor.alert.fired") {
		t.Fatalf("missing CHEF_TRIGGER_EVENT_TYPE in env: %v", prepared.Env)
	}
	if !slices.Contains(prepared.Env, "CHEF_TRIGGER_LABEL_SEVERITY=p1") {
		t.Fatalf("missing CHEF_TRIGGER_LABEL_SEVERITY in env: %v", prepared.Env)
	}
	for _, entry := range prepared.Env {
		if strings.HasPrefix(entry, "CHEF_TRIGGER_LABEL_IGNORED=") {
			t.Fatalf("non-allowlisted label leaked into env: %s", entry)
		}
	}
}
