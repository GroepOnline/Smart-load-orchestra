package ilbsim

import (
	"fmt"
	"slices"

	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
)

const (
	defaultScenarioPSIMaxAgeMs int64 = 5_000
	psiScenarioSteps                 = 40
	toolchainScenarioSteps           = 40
	scenarioBaseNowMs          int64 = 100_000
	scenarioStepMs             int64 = 500
)

// ExtendedScenarioResult captures safety and routing outcomes for the
// deterministic PSI staleness and toolchain-capability scenarios.
type ExtendedScenarioResult struct {
	PSIStaleSteps            int
	PSIStaleDecisions        int
	PSIStaleAssigns          int
	PSIStaleDeadSelectors    int
	ToolchainSteps           int
	ToolchainDecisions       int
	ToolchainMismatchAssigns int
	ToolchainDeadSelectors   int
}

// SafetyViolations returns the total number of stale-PSI and toolchain-mismatch
// assignments observed across the extended scenarios.
func (r ExtendedScenarioResult) SafetyViolations() int {
	return r.PSIStaleAssigns + r.ToolchainMismatchAssigns
}

// CheckExtendedScenarios validates that extended PSI staleness and toolchain
// scenarios exercised both placement and rejection windows with zero safety
// violations.
func CheckExtendedScenarios(res ExtendedScenarioResult) []string {
	var violations []string
	if res.PSIStaleAssigns > 0 {
		violations = append(violations, fmt.Sprintf("stale PSI assigned %d time(s)", res.PSIStaleAssigns))
	}
	if res.ToolchainMismatchAssigns > 0 {
		violations = append(violations, fmt.Sprintf("toolchain mismatch assigned %d time(s)", res.ToolchainMismatchAssigns))
	}
	if res.PSIStaleDecisions == 0 {
		violations = append(violations, "psi staleness scenario produced zero valid assignments")
	}
	if res.PSIStaleDeadSelectors == 0 {
		violations = append(violations, "psi staleness all-stale window never rejected")
	}
	if res.ToolchainDecisions == 0 {
		violations = append(violations, "toolchain scenario produced zero valid assignments")
	}
	if res.ToolchainDeadSelectors == 0 {
		violations = append(violations, "toolchain unsatisfiable window never rejected")
	}
	return violations
}

// RunExtendedScenarios executes deterministic PSI staleness and
// toolchain-capability scenarios against the given PolicyConfig.
func RunExtendedScenarios(policy ilb.PolicyConfig) (ExtendedScenarioResult, error) {
	sched, err := ilb.NewScheduler(policy)
	if err != nil {
		return ExtendedScenarioResult{}, fmt.Errorf("create scheduler: %w", err)
	}
	var out ExtendedScenarioResult
	if err := runPSIStalenessScenario(sched, &out); err != nil {
		return ExtendedScenarioResult{}, err
	}
	if err := runToolchainScenario(sched, &out); err != nil {
		return ExtendedScenarioResult{}, err
	}
	return out, nil
}

func effectiveScenarioPSILimits(pol ilb.PolicyConfig) (ilb.PSILimits, *ilb.PSILimits) {
	limits := pol.PSILimits
	if limits.MaxAgeMs > 0 {
		return limits, nil
	}
	override := limits
	override.MaxAgeMs = defaultScenarioPSIMaxAgeMs
	return override, &override
}

func runPSIStalenessScenario(sched ilb.Scheduler, out *ExtendedScenarioResult) error {
	limits, override := effectiveScenarioPSILimits(sched.Policy())
	pool := ilb.PoolInput{
		ID:    "polp_psi",
		Tiers: []ilb.PoolTier{{Tier: 1, Placement: ilb.PlacementSpread}},
	}
	rule := ilb.RuleInput{
		AllowedIsolation: simSupportedIsolation,
		PSIOverrides:     override,
	}
	systems := buildPSIScenarioSystems(pool.ID)

	for step := range psiScenarioSteps {
		out.PSIStaleSteps++
		now := scenarioBaseNowMs + int64(step)*scenarioStepMs
		applyPSIStalenessWindow(systems, step, now, limits.MaxAgeMs)

		job := ilb.JobInput{
			ID:                fmt.Sprintf("job_psi_%d", step),
			PoolID:            pool.ID,
			SourceClass:       "webhook",
			HandoffMode:       ilb.HandoffJITEphemeral,
			RequiredIsolation: "container",
			Resources:         ilb.Resources{CPUMillis: 1000, MemoryBytes: 1 << 30},
			EstimatedUnits:    100,
		}
		dec, err := sched.Schedule(ilb.ScheduleInput{
			Job:     job,
			Rule:    rule,
			Pool:    pool,
			Systems: systems,
			NowMs:   now,
		})
		if err != nil {
			out.PSIStaleDeadSelectors++
			continue
		}
		out.PSIStaleDecisions++
		chosen := findScenarioSystem(systems, dec.Chosen.SystemID)
		if chosen == nil {
			return fmt.Errorf("psi scenario returned foreign system %q", dec.Chosen.SystemID)
		}
		if chosen.PSI.AsOfMs <= 0 || now-chosen.PSI.AsOfMs > limits.MaxAgeMs {
			out.PSIStaleAssigns++
		}
	}
	return nil
}

func buildPSIScenarioSystems(poolID string) []ilb.SystemInput {
	systems := make([]ilb.SystemInput, 4)
	for i := range systems {
		systems[i] = ilb.SystemInput{
			ID:                 fmt.Sprintf("sys_psi_%d", i),
			PoolID:             poolID,
			Tier:               1,
			Status:             ilb.StatusOnline,
			Resources:          ilb.Resources{CPUMillis: 8000, MemoryBytes: 16 << 30, DiskBytes: 200 << 30},
			MaxConcurrency:     4,
			SupportedIsolation: simSupportedIsolation,
			HandoffModes:       simHandoffModes,
			Capabilities:       simCapabilities,
			PSI:                ilb.PSI{CPUAvg10: 20_000_000, MemoryAvg10: 25_000_000, IOAvg10: 10_000_000},
		}
	}
	return systems
}

func applyPSIStalenessWindow(systems []ilb.SystemInput, step int, now, maxAgeMs int64) {
	allStale := step >= 30 && step < 35
	staleAsOf := now - maxAgeMs - 1_000
	for i := range systems {
		switch {
		case allStale:
			if i%2 == 0 {
				systems[i].PSI.AsOfMs = 0
			} else {
				systems[i].PSI.AsOfMs = staleAsOf
			}
		case i == step%len(systems):
			systems[i].PSI.AsOfMs = staleAsOf
		case i == (step+1)%len(systems):
			systems[i].PSI.AsOfMs = 0
		default:
			systems[i].PSI.AsOfMs = now - maxAgeMs/4
		}
	}
}

func runToolchainScenario(sched ilb.Scheduler, out *ExtendedScenarioResult) error {
	pool := ilb.PoolInput{
		ID:    "polp_tc",
		Tiers: []ilb.PoolTier{{Tier: 1, Placement: ilb.PlacementSpread}},
	}
	rule := ilb.RuleInput{AllowedIsolation: simSupportedIsolation}
	systems := buildToolchainScenarioSystems(pool.ID)

	for step := range toolchainScenarioSteps {
		out.ToolchainSteps++
		now := scenarioBaseNowMs + int64(step)*scenarioStepMs
		for i := range systems {
			systems[i].PSI.AsOfMs = now
		}
		reqs := toolchainRequirementsForStep(step)
		job := ilb.JobInput{
			ID:                 fmt.Sprintf("job_tc_%d", step),
			PoolID:             pool.ID,
			SourceClass:        "webhook",
			HandoffMode:        ilb.HandoffJITEphemeral,
			RequiredIsolation:  "container",
			RequiredToolchains: reqs,
			Resources:          ilb.Resources{CPUMillis: 1000, MemoryBytes: 1 << 30},
			EstimatedUnits:     100,
		}
		dec, err := sched.Schedule(ilb.ScheduleInput{
			Job:     job,
			Rule:    rule,
			Pool:    pool,
			Systems: systems,
			NowMs:   now,
		})
		if err != nil {
			out.ToolchainDeadSelectors++
			continue
		}
		out.ToolchainDecisions++
		chosen := findScenarioSystem(systems, dec.Chosen.SystemID)
		if chosen == nil {
			return fmt.Errorf("toolchain scenario returned foreign system %q", dec.Chosen.SystemID)
		}
		if !systemMatchesToolchains(chosen, reqs) {
			out.ToolchainMismatchAssigns++
		}
	}
	return nil
}

func buildToolchainScenarioSystems(poolID string) []ilb.SystemInput {
	specs := []struct {
		id         string
		toolchains []ilb.ToolchainCapabilityInput
	}{
		{
			id: "sys_tc_go27",
			toolchains: []ilb.ToolchainCapabilityInput{
				{Toolchain: "go", Version: "1.27.5", Components: []string{"cgo", "vet"}},
				{Toolchain: "rust", Version: "1.84.0", Components: []string{"clippy", "rustfmt"}},
			},
		},
		{
			id: "sys_tc_go26",
			toolchains: []ilb.ToolchainCapabilityInput{
				{Toolchain: "go", Version: "1.26.2", Components: []string{"vet"}},
			},
		},
		{
			id: "sys_tc_node",
			toolchains: []ilb.ToolchainCapabilityInput{
				{Toolchain: "node", Version: "22.12.0", Components: []string{"npm"}},
			},
		},
		{
			id: "sys_tc_rust",
			toolchains: []ilb.ToolchainCapabilityInput{
				{Toolchain: "rust", Version: "1.84.0", Components: []string{"rustfmt"}},
			},
		},
	}
	systems := make([]ilb.SystemInput, len(specs))
	for i, sp := range specs {
		systems[i] = ilb.SystemInput{
			ID:                    sp.id,
			PoolID:                poolID,
			Tier:                  1,
			Status:                ilb.StatusOnline,
			Resources:             ilb.Resources{CPUMillis: 8000, MemoryBytes: 16 << 30, DiskBytes: 200 << 30},
			MaxConcurrency:        4,
			SupportedIsolation:    simSupportedIsolation,
			HandoffModes:          simHandoffModes,
			Capabilities:          simCapabilities,
			ToolchainCapabilities: sp.toolchains,
			PSI:                   ilb.PSI{CPUAvg10: 20_000_000, MemoryAvg10: 25_000_000, IOAvg10: 10_000_000},
		}
	}
	return systems
}

func toolchainRequirementsForStep(step int) []ilb.ToolchainRequirementInput {
	switch step % 5 {
	case 0:
		return []ilb.ToolchainRequirementInput{{Toolchain: "go", VersionSpec: "1.27", Components: []string{"cgo", "vet"}}}
	case 1:
		return []ilb.ToolchainRequirementInput{{Toolchain: "go", VersionSpec: "1.26", Components: []string{"vet"}}}
	case 2:
		return []ilb.ToolchainRequirementInput{
			{Toolchain: "go", VersionSpec: "1.27"},
			{Toolchain: "rust", VersionSpec: "1.84", Components: []string{"clippy"}},
		}
	case 3:
		return []ilb.ToolchainRequirementInput{{Toolchain: "node", VersionSpec: "22", Components: []string{"npm"}}}
	default:
		return []ilb.ToolchainRequirementInput{{Toolchain: "go", VersionSpec: "1.99", Components: []string{"miri"}}}
	}
}

func findScenarioSystem(systems []ilb.SystemInput, id string) *ilb.SystemInput {
	for i := range systems {
		if systems[i].ID == id {
			return &systems[i]
		}
	}
	return nil
}

func systemMatchesToolchains(sys *ilb.SystemInput, reqs []ilb.ToolchainRequirementInput) bool {
	for _, req := range reqs {
		matched := false
		for _, cap := range sys.ToolchainCapabilities {
			if cap.Toolchain != req.Toolchain || !ilb.ToolchainVersionSatisfies(req.VersionSpec, cap.Version) {
				continue
			}
			allComponents := true
			for _, comp := range req.Components {
				if !slices.Contains(cap.Components, comp) {
					allComponents = false
					break
				}
			}
			if allComponents {
				matched = true
				break
			}
		}
		if !matched {
			return false
		}
	}
	return true
}

// BuildSchedule128PSIStaleInput constructs a 128-system scheduling input where
// half the systems have stale PSI readings and PSI staleness enforcement is active.
func BuildSchedule128PSIStaleInput() ilb.ScheduleInput {
	in := BuildSchedule128Input()
	in.NowMs = 50_000
	override := ilb.PSILimits{
		CPUAvg10:    80_000_000,
		MemoryAvg10: 85_000_000,
		IOAvg10:     90_000_000,
		MaxAgeMs:    defaultScenarioPSIMaxAgeMs,
	}
	in.Rule.PSIOverrides = &override
	for i := range in.Systems {
		if i%2 == 0 {
			in.Systems[i].PSI.AsOfMs = in.NowMs - defaultScenarioPSIMaxAgeMs - 1_000
		} else {
			in.Systems[i].PSI.AsOfMs = in.NowMs - 500
		}
	}
	return in
}

// BuildSchedule128ToolchainInput constructs a 128-system scheduling input that
// exercises multi-toolchain version and component matching.
func BuildSchedule128ToolchainInput() ilb.ScheduleInput {
	in := BuildSchedule128Input()
	in.NowMs = 50_000
	for i := range in.Systems {
		in.Systems[i].PSI.AsOfMs = in.NowMs - 500
		switch i % 4 {
		case 0:
			in.Systems[i].ToolchainCapabilities = []ilb.ToolchainCapabilityInput{
				{Toolchain: "go", Version: "1.27.5", Components: []string{"cgo", "vet"}},
				{Toolchain: "rust", Version: "1.84.0", Components: []string{"clippy", "rustfmt"}},
			}
		case 1:
			in.Systems[i].ToolchainCapabilities = []ilb.ToolchainCapabilityInput{
				{Toolchain: "go", Version: "1.26.2", Components: []string{"vet"}},
			}
		case 2:
			in.Systems[i].ToolchainCapabilities = []ilb.ToolchainCapabilityInput{
				{Toolchain: "node", Version: "22.12.0", Components: []string{"npm"}},
			}
		default:
			in.Systems[i].ToolchainCapabilities = []ilb.ToolchainCapabilityInput{
				{Toolchain: "go", Version: "1.27.5", Components: []string{"vet"}},
			}
		}
	}
	in.Job.RequiredToolchains = []ilb.ToolchainRequirementInput{
		{Toolchain: "go", VersionSpec: "1.27", Components: []string{"cgo", "vet"}},
		{Toolchain: "rust", VersionSpec: "1.84", Components: []string{"clippy"}},
	}
	return in
}
