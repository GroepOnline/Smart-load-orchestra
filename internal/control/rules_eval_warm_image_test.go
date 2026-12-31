package control

import (
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func TestValidatedRuleEnablesWarmImageWeightInILB(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 12, 31, 12, 0, 0, 0, time.UTC)

	rule := domain.Rule{
		ID:               "rul_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		SchemaVersion:    domain.SchemaV1,
		Revision:         1,
		CreatedAt:        now,
		UpdatedAt:        now,
		When:             map[string]any{"job_type": "ci"},
		Then:             map[string]any{"action": "route"},
		PoolID:           "polp_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		ApplyProfile:     "prf_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		AllowedIsolation: []string{string(domain.AdapterMobyRootless)},
		Weights: map[string]float64{
			"fit":        1.0,
			"warm_image": 3.0,
		},
		PsiThresholds: map[string]float64{},
	}
	if err := rule.Validate(); err != nil {
		t.Fatalf("rule.Validate(): %v", err)
	}
	ilbRule := toILBRule(rule)
	if ilbRule.WeightOverrides == nil || ilbRule.WeightOverrides.WarmImage != 3.0 {
		t.Fatalf("toILBRule WeightOverrides = %+v, want WarmImage=3.0", ilbRule.WeightOverrides)
	}
}
