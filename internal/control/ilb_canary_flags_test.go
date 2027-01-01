package control

import (
	"context"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
)

type stubFlagEvaluator struct {
	enabled bool
	calls   int
	lastKey string
}

func (f *stubFlagEvaluator) EvaluateBoolFlag(flagKey, _ string, _ bool) bool {
	f.calls++
	f.lastKey = flagKey
	return f.enabled
}

func TestPlaceJobWithILBConsumesDynamicRolloutFlag(t *testing.T) {
	h := newTestControlHarness(t)
	flags := &stubFlagEvaluator{enabled: false}
	h.svc.deps.FeatureFlags = flags

	activeSched, err := ilb.NewScheduler(h.cfg.ILBPolicy)
	if err != nil {
		t.Fatal(err)
	}
	shadowSched, err := ilb.NewScheduler(h.cfg.ILBPolicy)
	if err != nil {
		t.Fatal(err)
	}
	h.svc.ilbState.Store(&ilbSchedulerState{
		active:          activeSched,
		activeDigest:    "active-digest",
		shadow:          &shadowSched,
		shadowDigest:    "shadow-digest",
		canaryWeightPct: 100,
	})

	in := sampleILBScheduleInput("job_flag_test", 10_000_000)

	res, err := h.svc.placeJobWithILB(context.Background(), "job_flag_test", in)
	if err != nil {
		t.Fatalf("placeJobWithILB with flag=false: %v", err)
	}
	if flags.calls != 1 || flags.lastKey != ilbCanaryRolloutFlagKey {
		t.Fatalf("expected 1 call for %q, got calls=%d key=%q", ilbCanaryRolloutFlagKey, flags.calls, flags.lastKey)
	}
	if res.policyRole != ilbPolicyRoleActive {
		t.Fatalf("policyRole = %q; want %q when rollout flag is disabled", res.policyRole, ilbPolicyRoleActive)
	}

	flags.enabled = true
	res, err = h.svc.placeJobWithILB(context.Background(), "job_flag_test", in)
	if err != nil {
		t.Fatalf("placeJobWithILB with flag=true: %v", err)
	}
	if res.policyRole != ilbPolicyRoleCanary {
		t.Fatalf("policyRole = %q; want %q when rollout flag is enabled", res.policyRole, ilbPolicyRoleCanary)
	}
}
