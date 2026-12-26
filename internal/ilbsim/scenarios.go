package ilbsim

import (
	"fmt"
	"slices"

	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
)

const defaultScenarioPSIMaxAgeMs int64 = 5_000

// ScenarioResult captures the deterministic execution summary and any invariant
// violations for an extended simulator scenario.
type ScenarioResult struct {
	Name       string   `json:"name"`
	Steps      int      `json:"steps"`
	Decisions  int      `json:"decisions"`
	Rejected   int      `json:"rejected"`
	Violations []string `json:"violations,omitempty"`
}

// RunScenarios executes the deterministic PSI staleness and toolchain-capability
// scenarios against the given policy.
func RunScenarios(policy ilb.PolicyConfig) ([]ScenarioResult, error) {
	psiRes, err := RunPSIStalenessScenario(policy)
	if err != nil {
		return nil, err
	}
	tcRes, err := RunToolchainScenario(policy)
	if err != nil {
		return nil, err
	}
	return []ScenarioResult{psiRes, tcRes}, nil
}

// RunPSIStalenessScenario verifies that the scheduler enforces psi_stale across
// aged observations, zero AsOfMs timestamps, all-stale windows, and recovery.
func RunPSIStalenessScenario(policy ilb.PolicyConfig) (ScenarioResult, error) {
	sched, err := ilb.NewScheduler(policy)
	if err != nil {
		return ScenarioResult{}, fmt.Errorf("create scheduler for psi_staleness: %w", err)
	}
	rule, maxAge := psiScenarioRule(policy)
	pool := ilb.PoolInput{
		ID:    "polp_psi",
		Tiers: []ilb.PoolTier{{Tier: 1, Placement: ilb.PlacementSpread}},
	}
	res := ScenarioResult{Name: "psi_staleness", Steps: 30}
	for step := range res.Steps {
		nowMs := int64(100_000 + step*1_000)
		systems := buildPSIStalenessSystems(step, nowMs, maxAge)
		dec, schedErr := sched.Schedule(ilb.ScheduleInput{
			Job:     psiScenarioJob(step),
			Rule:    rule,
			Pool:    pool,
			Systems: systems,
			NowMs:   nowMs,
		})
		checkPSIStalenessStep(&res, step, nowMs, maxAge, systems, dec, schedErr)
	}
	if res.Decisions == 0 {
		res.Violations = append(res.Violations, "no successful decisions during fresh PSI windows")
	}
	if res.Rejected == 0 {
		res.Violations = append(res.Violations, "all-stale PSI window never rejected")
	}
	return res, nil
}

func psiScenarioRule(policy ilb.PolicyConfig) (ilb.RuleInput, int64) {
	rule := ilb.RuleInput{AllowedIsolation: simSupportedIsolation}
	if policy.PSILimits.MaxAgeMs > 0 {
		return rule, policy.PSILimits.MaxAgeMs
	}
	overrides := policy.PSILimits
	overrides.MaxAgeMs = defaultScenarioPSIMaxAgeMs
	rule.PSIOverrides = &overrides
	return rule, overrides.MaxAgeMs
}

func psiScenarioJob(step int) ilb.JobInput {
	return ilb.JobInput{
		ID:                fmt.Sprintf("job_psi_%02d", step),
		PoolID:            "polp_psi",
		SourceClass:       "webhook",
		HandoffMode:       ilb.HandoffJITEphemeral,
		RequiredIsolation: "container",
		Resources:         ilb.Resources{CPUMillis: 1000, MemoryBytes: 1 << 30},
		EstimatedUnits:    100,
	}
}

func buildPSIStalenessSystems(step int, nowMs, maxAge int64) []ilb.SystemInput {
	freshPSI := ilb.PSI{CPUAvg10: 20_000_000, MemoryAvg10: 25_000_000, IOAvg10: 10_000_000, AsOfMs: nowMs}
	stalePSI := ilb.PSI{CPUAvg10: 10_000_000, MemoryAvg10: 15_000_000, IOAvg10: 5_000_000, AsOfMs: nowMs - maxAge - 1}
	switch {
	case step >= 10 && step < 20:
		stalePSI.AsOfMs = 0
	case step >= 20 && step < 25:
		freshPSI.AsOfMs = nowMs - maxAge - 500
		stalePSI.AsOfMs = nowMs - maxAge - 500
	case step >= 25:
		stalePSI.AsOfMs = nowMs
	}
	makeSys := func(id string, psi ilb.PSI, latMicro int64) ilb.SystemInput {
		return ilb.SystemInput{
			ID:                 id,
			PoolID:             "polp_psi",
			Tier:               1,
			Status:             ilb.StatusOnline,
			Resources:          ilb.Resources{CPUMillis: 4000, MemoryBytes: 8 << 30, DiskBytes: 100 << 30},
			MaxConcurrency:     4,
			SupportedIsolation: simSupportedIsolation,
			HandoffModes:       simHandoffModes,
			Capabilities:       simCapabilities,
			PSI:                psi,
			Learn: ilb.LearnState{
				AssignmentsMicro: 2 * benchMicroScale,
				LatencyMicro:     latMicro,
				LatencyPeakMicro: latMicro,
				HasOutcome:       true,
				LastOutcomeMs:    nowMs - 500,
			},
		}
	}
	// sys_stale has lower latency so without psi_stale enforcement it would win.
	return []ilb.SystemInput{
		makeSys("sys_stale", stalePSI, 15*benchMicroScale),
		makeSys("sys_fresh_1", freshPSI, 80*benchMicroScale),
		makeSys("sys_fresh_2", freshPSI, 90*benchMicroScale),
	}
}

func checkPSIStalenessStep(
	res *ScenarioResult,
	step int,
	nowMs, maxAge int64,
	systems []ilb.SystemInput,
	dec ilb.Decision,
	schedErr error,
) {
	allStaleWindow := step >= 20 && step < 25
	if schedErr != nil {
		res.Rejected++
		if !allStaleWindow {
			res.Violations = append(res.Violations, fmt.Sprintf("step %d: unexpected rejection during fresh window: %v", step, schedErr))
		}
		return
	}
	res.Decisions++
	if allStaleWindow {
		res.Violations = append(res.Violations, fmt.Sprintf("step %d: assigned %s during all-stale window", step, dec.Chosen.SystemID))
		return
	}
	for i := range systems {
		if systems[i].ID != dec.Chosen.SystemID {
			continue
		}
		asOf := systems[i].PSI.AsOfMs
		if asOf <= 0 || nowMs-asOf > maxAge {
			res.Violations = append(res.Violations, fmt.Sprintf("step %d: assigned stale-PSI system %s (as_of=%d now=%d max_age=%d)", step, systems[i].ID, asOf, nowMs, maxAge))
		}
		return
	}
	res.Violations = append(res.Violations, fmt.Sprintf("step %d: unknown chosen system %s", step, dec.Chosen.SystemID))
}

type toolchainCase struct {
	name         string
	requirements []ilb.ToolchainRequirementInput
	expectReject bool
}

// RunToolchainScenario verifies exact prefix version and component matching for
// RequiredToolchains and ToolchainCapabilities across both small and large
// component sets.
func RunToolchainScenario(policy ilb.PolicyConfig) (ScenarioResult, error) {
	sched, err := ilb.NewScheduler(policy)
	if err != nil {
		return ScenarioResult{}, fmt.Errorf("create scheduler for toolchain_capabilities: %w", err)
	}
	pool := ilb.PoolInput{
		ID:    "polp_tc",
		Tiers: []ilb.PoolTier{{Tier: 1, Placement: ilb.PlacementSpread}},
	}
	systems := buildToolchainSystems()
	cases := toolchainScenarioCases()
	res := ScenarioResult{Name: "toolchain_capabilities", Steps: len(cases)}
	for i, tc := range cases {
		job := ilb.JobInput{
			ID:                 fmt.Sprintf("job_tc_%02d", i),
			PoolID:             "polp_tc",
			SourceClass:        "webhook",
			HandoffMode:        ilb.HandoffJITEphemeral,
			RequiredIsolation:  "container",
			RequiredToolchains: tc.requirements,
			Resources:          ilb.Resources{CPUMillis: 1000, MemoryBytes: 1 << 30},
			EstimatedUnits:     100,
		}
		dec, schedErr := sched.Schedule(ilb.ScheduleInput{
			Job:     job,
			Rule:    simRule,
			Pool:    pool,
			Systems: systems,
			NowMs:   100_000,
		})
		checkToolchainStep(&res, tc, systems, dec, schedErr)
	}
	return res, nil
}

func buildToolchainSystems() []ilb.SystemInput {
	largeNodeComponents := make([]string, 0, 20)
	for i := range 20 {
		largeNodeComponents = append(largeNodeComponents, fmt.Sprintf("mod_%02d", i))
	}
	base := func(id string, latMicro int64, tc []ilb.ToolchainCapabilityInput) ilb.SystemInput {
		return ilb.SystemInput{
			ID:                    id,
			PoolID:                "polp_tc",
			Tier:                  1,
			Status:                ilb.StatusOnline,
			Resources:             ilb.Resources{CPUMillis: 4000, MemoryBytes: 8 << 30, DiskBytes: 100 << 30},
			MaxConcurrency:        4,
			SupportedIsolation:    simSupportedIsolation,
			HandoffModes:          simHandoffModes,
			Capabilities:          simCapabilities,
			ToolchainCapabilities: tc,
			PSI:                   ilb.PSI{CPUAvg10: 20_000_000, MemoryAvg10: 25_000_000, IOAvg10: 10_000_000, AsOfMs: 99_500},
			Learn: ilb.LearnState{
				AssignmentsMicro: 2 * benchMicroScale,
				LatencyMicro:     latMicro,
				LatencyPeakMicro: latMicro,
				HasOutcome:       true,
				LastOutcomeMs:    99_500,
			},
		}
	}
	// sys_bare has lowest latency so without toolchain enforcement it would win.
	return []ilb.SystemInput{
		base("sys_bare", 10*benchMicroScale, nil),
		base("sys_go_127", 60*benchMicroScale, []ilb.ToolchainCapabilityInput{
			{Toolchain: "go", Version: "1.27.5", Components: []string{"cgo", "race", "vet"}},
			{Toolchain: "rust", Version: "1.85.0", Components: []string{"clippy", "rustfmt"}},
		}),
		base("sys_go_126", 55*benchMicroScale, []ilb.ToolchainCapabilityInput{
			{Toolchain: "go", Version: "1.26.2", Components: []string{"cgo"}},
		}),
		base("sys_node_22", 65*benchMicroScale, []ilb.ToolchainCapabilityInput{
			{Toolchain: "node", Version: "22.14.0", Components: largeNodeComponents},
		}),
	}
}

func toolchainScenarioCases() []toolchainCase {
	return []toolchainCase{
		{
			name: "go_127_prefix_and_components",
			requirements: []ilb.ToolchainRequirementInput{
				{Toolchain: "go", VersionSpec: "1.27", Components: []string{"cgo", "vet"}},
			},
		},
		{
			name: "go_126_exact_version",
			requirements: []ilb.ToolchainRequirementInput{
				{Toolchain: "go", VersionSpec: "1.26.2", Components: []string{"cgo"}},
			},
		},
		{
			name: "go_126_missing_race_component",
			requirements: []ilb.ToolchainRequirementInput{
				{Toolchain: "go", VersionSpec: "1.26", Components: []string{"race"}},
			},
			expectReject: true,
		},
		{
			name: "node_large_component_set",
			requirements: []ilb.ToolchainRequirementInput{
				{Toolchain: "node", VersionSpec: "22.14", Components: []string{"mod_00", "mod_05", "mod_10", "mod_15", "mod_19"}},
			},
		},
		{
			name: "node_large_component_set_missing_one",
			requirements: []ilb.ToolchainRequirementInput{
				{Toolchain: "node", VersionSpec: "22.14", Components: []string{"mod_00", "mod_05", "mod_10", "mod_15", "mod_99"}},
			},
			expectReject: true,
		},
		{
			name: "multi_toolchain_go_and_rust",
			requirements: []ilb.ToolchainRequirementInput{
				{Toolchain: "go", VersionSpec: "1.27", Components: []string{"cgo"}},
				{Toolchain: "rust", VersionSpec: "1.85", Components: []string{"clippy", "rustfmt"}},
			},
		},
		{
			name: "missing_toolchain_python",
			requirements: []ilb.ToolchainRequirementInput{
				{Toolchain: "python", VersionSpec: "3.12"},
			},
			expectReject: true,
		},
	}
}

func checkToolchainStep(
	res *ScenarioResult,
	tc toolchainCase,
	systems []ilb.SystemInput,
	dec ilb.Decision,
	schedErr error,
) {
	if schedErr != nil {
		res.Rejected++
		if !tc.expectReject {
			res.Violations = append(res.Violations, fmt.Sprintf("case %s: unexpected rejection: %v", tc.name, schedErr))
		}
		return
	}
	res.Decisions++
	if tc.expectReject {
		res.Violations = append(res.Violations, fmt.Sprintf("case %s: expected rejection, assigned %s", tc.name, dec.Chosen.SystemID))
		return
	}
	for i := range systems {
		if systems[i].ID != dec.Chosen.SystemID {
			continue
		}
		if !systemMatchesAllToolchains(&systems[i], tc.requirements) {
			res.Violations = append(res.Violations, fmt.Sprintf("case %s: assigned mismatched toolchain system %s", tc.name, systems[i].ID))
		}
		return
	}
	res.Violations = append(res.Violations, fmt.Sprintf("case %s: unknown chosen system %s", tc.name, dec.Chosen.SystemID))
}

func systemMatchesAllToolchains(sys *ilb.SystemInput, reqs []ilb.ToolchainRequirementInput) bool {
	for i := range reqs {
		if !systemMatchesToolchain(sys, &reqs[i]) {
			return false
		}
	}
	return true
}

func systemMatchesToolchain(sys *ilb.SystemInput, req *ilb.ToolchainRequirementInput) bool {
	for i := range sys.ToolchainCapabilities {
		cap := &sys.ToolchainCapabilities[i]
		if cap.Toolchain != req.Toolchain || !ilb.ToolchainVersionSatisfies(req.VersionSpec, cap.Version) {
			continue
		}
		matched := true
		for _, comp := range req.Components {
			if !slices.Contains(cap.Components, comp) {
				matched = false
				break
			}
		}
		if matched {
			return true
		}
	}
	return false
}
