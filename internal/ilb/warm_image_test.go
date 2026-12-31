package ilb

import "testing"

func TestWarmImageAffinityScoring(t *testing.T) {
	t.Parallel()
	const digest = "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	const otherDigest = "sha256:fedcba9876543210fedcba9876543210fedcba9876543210fedcba9876543210"

	basePolicy := PolicyConfig{
		EWMADecay:           0.2,
		PeakDecay:           0.5,
		UCB1Mu:              0.0,
		DiscountGamma:       0.95,
		Weights:             Weights{Fit: 1, Load: 1, Pressure: 1, Latency: 1, Health: 1, Cost: 1},
		LatencySaturationMs: 1000,
		CostSaturationUnits: 100,
		FitSaturation:       2,
	}

	warmSys := SystemInput{
		ID:                 "sys_warm",
		PoolID:             "polp_1",
		Tier:               1,
		Status:             StatusOnline,
		Resources:          Resources{CPUMillis: 4000, MemoryBytes: 4 << 30},
		MaxConcurrency:     4,
		SupportedIsolation: []string{"moby-rootless"},
		HandoffModes:       []string{HandoffJITEphemeral},
		CachedImageDigests: []string{otherDigest, digest},
	}
	coldSys := warmSys
	coldSys.ID = "sys_cold"
	coldSys.CachedImageDigests = []string{otherDigest}

	job := JobInput{
		ID:                  "job_1",
		PoolID:              "polp_1",
		RequiredIsolation:   "moby-rootless",
		RequiredImageDigest: digest,
		HandoffMode:         HandoffJITEphemeral,
		Resources:           Resources{CPUMillis: 1000, MemoryBytes: 1 << 30},
		EstimatedUnits:      1,
	}

	// With WarmImage == 0, warm and cold systems get identical scores (no regression).
	warmZero := ScorePool(Candidate{System: warmSys, Job: job, Placement: PlacementSpread}, basePolicy, 1000)
	coldZero := ScorePool(Candidate{System: coldSys, Job: job, Placement: PlacementSpread}, basePolicy, 1000)
	if warmZero.ScoreMicro != coldZero.ScoreMicro {
		t.Fatalf("WarmImage=0 changed score: warm=%d cold=%d", warmZero.ScoreMicro, coldZero.ScoreMicro)
	}
	if warmZero.Subscores.WarmImage != 1_000_000 || coldZero.Subscores.WarmImage != 0 {
		t.Fatalf("unexpected warm subscores: warm=%d cold=%d", warmZero.Subscores.WarmImage, coldZero.Subscores.WarmImage)
	}
	if warmZero.Subscores.Map()["warm_image"] != 1_000_000 {
		t.Fatalf("expected warm_image in Subscores.Map(), got %+v", warmZero.Subscores.Map())
	}

	// With WarmImage > 0, the warm system outscores the cold system and wins scheduling.
	warmPolicy := basePolicy
	warmPolicy.Weights.WarmImage = 2.0
	sched, err := NewScheduler(warmPolicy)
	if err != nil {
		t.Fatalf("NewScheduler: %v", err)
	}
	dec, err := sched.Schedule(ScheduleInput{
		Job:     job,
		Pool:    PoolInput{ID: "polp_1", Tiers: []PoolTier{{Tier: 1, Placement: PlacementSpread}}},
		Systems: []SystemInput{coldSys, warmSys},
		NowMs:   1000,
	})
	if err != nil {
		t.Fatalf("Schedule: %v", err)
	}
	if dec.Chosen.SystemID != "sys_warm" {
		t.Fatalf("Chosen = %q, want sys_warm (winners=%+v)", dec.Chosen.SystemID, dec.Winners)
	}
	if dec.Winners[0].ScoreMicro <= dec.Winners[1].ScoreMicro {
		t.Fatalf("expected warm score > cold score, got %d vs %d", dec.Winners[0].ScoreMicro, dec.Winners[1].ScoreMicro)
	}

	// Negative WarmImage weight is rejected by PolicyConfig.Validate.
	badPolicy := basePolicy
	badPolicy.Weights.WarmImage = -0.5
	if err := badPolicy.Validate(); err == nil {
		t.Fatal("expected negative WarmImage weight to fail validation")
	}
}
