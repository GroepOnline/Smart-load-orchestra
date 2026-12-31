package domain

import "testing"

func TestRuleValidateAllowsWarmImageWeight(t *testing.T) {
	t.Parallel()

	rule := Rule{
		Envelope:         env("rul"),
		When:             map[string]any{"job_type": "ci"},
		Then:             map[string]any{"action": "route"},
		PoolID:           "polp_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		ApplyProfile:     "prf_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		AllowedIsolation: []string{string(AdapterMobyRootless)},
		Weights: map[string]float64{
			"fit":        1.0,
			"warm_image": 2.5,
		},
		PsiThresholds: map[string]float64{},
	}
	if err := rule.Validate(); err != nil {
		t.Fatalf("Rule.Validate() rejected warm_image weight: %v", err)
	}

	rule.Weights["warm_image"] = -0.5
	if err := rule.Validate(); err == nil {
		t.Fatal("expected negative warm_image weight to fail validation")
	}

	rule.Weights = map[string]float64{"unknown_weight": 1.0}
	if err := rule.Validate(); err == nil {
		t.Fatal("expected unknown weight key to fail validation")
	}
}
