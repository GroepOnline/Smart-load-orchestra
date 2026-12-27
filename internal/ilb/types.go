package ilb

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
)

// StatusOnline is the only System.status value eligible for scheduling. The
// enum is part of the entity wire contract; systems that are pending, paused,
// draining, unhealthy, rejected or decommissioned are excluded, never merely
// deprioritized.
const StatusOnline = "online"

// Valid handoff modes from the System.handoff_modes contract.
const (
	HandoffJITEphemeral = "jit_ephemeral"
	HandoffExternalCI   = "external-ci"
	HandoffBurst        = "http-burst"
	HandoffCD           = "cd"
)

// Placement strategies on Pool.tiers.
const (
	PlacementSpread  = "spread"
	PlacementBinpack = "binpack"
)

// Resources is a capacity or demand triple in the units of the System and Job
// contracts.
type Resources struct {
	CPUMillis   int64
	MemoryBytes int64
	DiskBytes   int64
}

// PSI carries kernel pressure-stall averages (avg10) in micro-percent, so
// 80% pressure is 80_000_000. AsOfMs is the observation timestamp; staleness
// is enforced against PolicyConfig.PSIMaxAgeMs.
type PSI struct {
	CPUAvg10    int64
	MemoryAvg10 int64
	IOAvg10     int64
	AsOfMs      int64
}

// PSILimits holds the rejection thresholds for pressure-stall values, all in
// micro-percent. A zero limit disables that check. MaxAgeMs bounds how old a
// PSI reading may be; zero disables the staleness check.
type PSILimits struct {
	CPUAvg10    int64
	MemoryAvg10 int64
	IOAvg10     int64
	MaxAgeMs    int64
}

// Weights holds the relative weight of each score factor. Weights are not
// required to sum to one: the weighted sum is normalized by its own total so
// scores stay comparable when policy is reweighted.
type Weights struct {
	Fit      float64
	Load     float64
	Pressure float64
	Latency  float64
	Health   float64
	Cost     float64
}

// PolicyConfig is the complete Class-C policy surface for the ILB: every
// threshold, weight, decay and cap arrives as data, never as a Go constant.
type PolicyConfig struct {
	// EWMADecay (gamma) is the per-outcome decay of the latency and cost
	// EWMA trackers, in (0,1).
	EWMADecay float64
	// PeakDecay is the slower decay of the peak-EWMA tracker, in (0,1).
	PeakDecay float64
	// UCB1Mu (mu) scales the discounted-UCB1 exploration bonus, >= 0.
	UCB1Mu float64
	// DiscountGamma is the per-decision-round discount applied to stored
	// assignment counts, in (0,1).
	DiscountGamma float64

	Weights   Weights
	PSILimits PSILimits

	// MaxErrorStreak rejects systems with more consecutive errors; a
	// negative value disables the check.
	MaxErrorStreak int64
	// ErrorStreakCooldownMs forgives a streak whose last outcome is older
	// than this many ms, so filtered systems can re-enter instead of
	// absorbing forever. Zero means streaks never expire.
	ErrorStreakCooldownMs int64
	// LatencySaturationMs normalizes peak latency into [0,1]; zero disables
	// the latency factor.
	LatencySaturationMs int64
	// CostSaturationUnits normalizes the cost EWMA (in micro billing units)
	// into [0,1]; zero disables the cost factor.
	CostSaturationUnits float64
	// FitSaturation is the capacity-to-requirement ratio at which the fit
	// factor saturates at 1.
	FitSaturation float64
	// TierHysteresis is the score penalty applied per tier-escalation step
	// above the pool's base tier, >= 0.
	TierHysteresis float64
	// TopKPerBudget bounds the winners kept per budget_ref group; zero keeps
	// the full ranking.
	TopKPerBudget int
	// MaxBurstStartsPerMinute caps recent http-burst starts on a system;
	// combined with the per-system cap, the effective cap is the smallest
	// positive of both. Zero disables the platform-wide cap.
	MaxBurstStartsPerMinute int64
	// SourceClassCaps caps inflight attempts for each job source kind at the
	// admission gate (the cron-volume guard). Unlisted kinds are uncapped.
	SourceClassCaps map[string]int64
	// MinEstimatedUnits is the minimum Job.estimated_units admitted; the
	// store contract additionally requires it to be positive.
	MinEstimatedUnits int64
}

func nonnegativeFinite(values ...float64) bool {
	for _, v := range values {
		if !(v >= 0 && v <= math.MaxFloat64) {
			return false
		}
	}
	return true
}

// Validate enforces the domain of every policy knob at the boundary, so the
// scorer never runs on an undefined configuration.
func (p PolicyConfig) Validate() error {
	if err := p.validateDecay(); err != nil {
		return err
	}
	if err := p.validateMagnitudes(); err != nil {
		return err
	}
	for class, cap := range p.SourceClassCaps {
		if class == "" || cap < 0 {
			return fmt.Errorf("invalid source cap %q=%d", class, cap)
		}
	}
	return nil
}

// validateDecay checks the discount factors, which must lie strictly inside (0,1),
// and ensures peak_decay >= ewma_decay so peak tracking does not forget faster
// than base EWMA.
func (p PolicyConfig) validateDecay() error {
	for _, f := range []struct {
		name string
		v    float64
	}{
		{"ewma_decay", p.EWMADecay},
		{"peak_decay", p.PeakDecay},
		{"discount_gamma", p.DiscountGamma},
	} {
		if !(f.v > 0 && f.v < 1) {
			return fmt.Errorf("%s must be in (0,1), got %v", f.name, f.v)
		}
	}
	if p.PeakDecay < p.EWMADecay {
		return fmt.Errorf("peak_decay (%v) must be >= ewma_decay (%v)", p.PeakDecay, p.EWMADecay)
	}
	return nil
}

// validateMagnitudes checks the non-negative scores, limits and counters.
func (p PolicyConfig) validateMagnitudes() error {
	if !nonnegativeFinite(p.UCB1Mu) {
		return fmt.Errorf("ucb1_mu must be >= 0, got %v", p.UCB1Mu)
	}
	w := p.Weights
	if !nonnegativeFinite(w.Fit, w.Load, w.Pressure, w.Latency, w.Health, w.Cost) {
		return fmt.Errorf("weights must be >= 0, got %+v", w)
	}
	l := p.PSILimits
	if l.CPUAvg10 < 0 || l.MemoryAvg10 < 0 || l.IOAvg10 < 0 || l.MaxAgeMs < 0 {
		return fmt.Errorf("psi limits must be >= 0, got %+v", l)
	}
	for _, f := range []struct {
		name string
		v    float64
	}{
		{"cost_saturation_units", p.CostSaturationUnits},
		{"fit_saturation", p.FitSaturation},
		{"tier_hysteresis", p.TierHysteresis},
	} {
		if !nonnegativeFinite(f.v) {
			return fmt.Errorf("%s must be >= 0, got %v", f.name, f.v)
		}
	}
	for _, f := range []struct {
		name string
		v    int64
	}{
		{"latency_saturation_ms", p.LatencySaturationMs},
		{"max_burst_starts_per_minute", p.MaxBurstStartsPerMinute},
		{"min_estimated_units", p.MinEstimatedUnits},
		{"error_streak_cooldown_ms", p.ErrorStreakCooldownMs},
	} {
		if f.v < 0 {
			return fmt.Errorf("%s must be >= 0, got %d", f.name, f.v)
		}
	}
	if p.TopKPerBudget < 0 {
		return fmt.Errorf("top_k_per_budget must be >= 0, got %d", p.TopKPerBudget)
	}
	return nil
}

// LearnState is the persistent per-system learning state the ILB updates in
// fixed point. Updates are pure functions so the store can apply them as
// CAS or strictly ordered per-pool writes.
type LearnState struct {
	// AssignmentsMicro is the discounted count of assignments (the UCB1 arm
	// count), in micro units.
	AssignmentsMicro int64
	// ErrStreak counts consecutive failed outcomes.
	ErrStreak int64
	// LatencyMicro is the EWMA of measured attempt latency in micro-ms.
	LatencyMicro int64
	// LatencyPeakMicro is the peak-EWMA of measured attempt latency.
	LatencyPeakMicro int64
	// CostMicro is the EWMA of measured usage cost in micro billing units.
	CostMicro int64
	// HasOutcome distinguishes a sample at time zero from cold state.
	HasOutcome bool
	// LastOutcomeMs is the timestamp of the last applied outcome.
	LastOutcomeMs int64
}

func (st LearnState) hasOutcome() bool { return st.HasOutcome || st.LastOutcomeMs != 0 }

// ToolchainCapabilityInput is the scheduling view of one exact probed system
// toolchain. Probe output remains system admission evidence; scheduling only
// needs the exact semantic version.
type ToolchainCapabilityInput struct {
	Toolchain  string
	Version    string
	Components []string
}

// ToolchainRequirementInput is the scheduling view of one portable setup
// action input. VersionSpec is an exact numeric prefix, never a range or
// expression.
type ToolchainRequirementInput struct {
	Toolchain   string
	VersionSpec string
	Components  []string
}

func validToolchainVersionPart(part string) bool {
	if len(part) == 0 || len(part) > 4 || (len(part) > 1 && part[0] == '0') {
		return false
	}
	for i := 0; i < len(part); i++ {
		if part[i] < '0' || part[i] > '9' {
			return false
		}
	}
	return true
}

func parseToolchainVersion(value string, exact bool) ([3]string, int, bool) {
	var parts [3]string
	rest := value
	count := 0
	for {
		if count == 3 {
			return [3]string{}, 0, false
		}
		dot := strings.IndexByte(rest, '.')
		part := rest
		if dot >= 0 {
			part = rest[:dot]
		}
		if !validToolchainVersionPart(part) {
			return [3]string{}, 0, false
		}
		parts[count] = part
		count++
		if dot < 0 {
			break
		}
		rest = rest[dot+1:]
	}
	if exact && count != 3 {
		return [3]string{}, 0, false
	}
	return parts, count, true
}

// ToolchainVersionSatisfies matches an exact system version against the exact
// numeric prefix forms accepted by the portable setup-action subset.
func ToolchainVersionSatisfies(spec, version string) bool {
	specParts, specCount, ok := parseToolchainVersion(spec, false)
	if !ok {
		return false
	}
	versionParts, _, ok := parseToolchainVersion(version, true)
	if !ok {
		return false
	}
	for i := 0; i < specCount; i++ {
		if specParts[i] != versionParts[i] {
			return false
		}
	}
	return true
}

// SystemInput is the ILB view of one schedulable system with its live and
// learned state attached.
type SystemInput struct {
	ID                      string
	PoolID                  string
	Tier                    int
	Status                  string
	Resources               Resources
	InFlight                int64
	MaxConcurrency          int64
	PSI                     PSI
	SupportedIsolation      []string
	HandoffModes            []string
	Capabilities            []string
	ToolchainCapabilities   []ToolchainCapabilityInput
	BudgetRef               string
	BurstStartsRecent       int64
	MaxBurstStartsPerMinute int64
	Learn                   LearnState
}

// JobInput is the ILB view of the job being placed.
type JobInput struct {
	ID                   string
	PoolID               string
	SourceClass          string
	SourceInflight       int64
	RequiredIsolation    string
	RequiredCapabilities []string
	RequiredToolchains   []ToolchainRequirementInput
	HandoffMode          string
	Resources            Resources
	BudgetRef            string
	EstimatedUnits       int64
	FromSystemID         string
}

// PoolTier mirrors one entry of Pool.tiers.
type PoolTier struct {
	Tier      int
	Placement string
}

// PoolInput is the ILB view of the pool being scheduled into.
type PoolInput struct {
	ID    string
	Tiers []PoolTier
}

// RuleInput carries the selector constraints a matched Rule contributes.
type RuleInput struct {
	AllowedIsolation []string
	// PSIOverrides, when non-nil, replaces the policy PSI limits.
	PSIOverrides *PSILimits
	// WeightOverrides, when non-nil, replaces the policy weights.
	WeightOverrides *Weights
	// TierHysteresis overrides the policy trace penalty per escalated tier.
	TierHysteresis *float64
}

// ScheduleInput bundles one placement request.
type ScheduleInput struct {
	Job     JobInput
	Rule    RuleInput
	Pool    PoolInput
	Systems []SystemInput
	NowMs   int64
}

// Candidate is the unit ScorePool evaluates: the system under test plus the
// shared decision context (job, pool bandit total, tier offset, placement).
type Candidate struct {
	System         SystemInput
	Job            JobInput
	PoolTotalMicro int64
	TierOffset     int
	Placement      string
}

// Subscores holds the quantized per-factor score breakdown for a candidate
// without allocating a map on the scheduler hot path.
type Subscores struct {
	Fit         int64
	Load        int64
	Pressure    int64
	Latency     int64
	Health      int64
	Cost        int64
	Exploration int64
	TierPenalty int64
	Base        int64
}

// Map materializes the 9-entry trace subscores map for wire and domain
// encoding.
func (s Subscores) Map() map[string]int64 {
	return map[string]int64{
		"fit":          s.Fit,
		"load":         s.Load,
		"pressure":     s.Pressure,
		"latency":      s.Latency,
		"health":       s.Health,
		"cost":         s.Cost,
		"exploration":  s.Exploration,
		"tier_penalty": s.TierPenalty,
		"base":         s.Base,
	}
}

// ScoredCandidate is ScorePool's output: the quantized score, the per-factor
// breakdown for the trace, and the filter reasons when the candidate was
// ineligible.
type ScoredCandidate struct {
	SystemID         string
	BudgetRef        string
	Tier             int
	ScoreMicro       int64
	Subscores        Subscores
	RejectionReasons []string
}

// DecisionTrace mirrors the DecisionTrace contract: every evaluated candidate
// with its score, subscores and rejection reasons, plus the chosen system.
type DecisionTrace struct {
	JobID          string
	FromSystemID   string
	ToSystemID     string
	ScoreMicro     int64
	TierEscalation bool
	Candidates     []ScoredCandidate
	AtMs           int64
}

// Decision is the scheduler result: the chosen system, the ranked winners
// bounded by TopKPerBudget, and the full trace.
type Decision struct {
	Chosen  ScoredCandidate
	Winners []ScoredCandidate
	Trace   DecisionTrace
}

// ErrAdmission marks job rejection at the admission gate, before scoring.
var ErrAdmission = errors.New("admission gate rejected the job")

// ErrDeadSelector marks a selector that matched zero eligible systems.
var ErrDeadSelector = errors.New("dead selector: no eligible online systems")

// AdmissionError is the typed admission-gate failure.
type AdmissionError struct {
	JobID   string
	Reasons []string
}

func (e *AdmissionError) Error() string {
	return fmt.Sprintf("job %s failed admission: %s", e.JobID, strings.Join(e.Reasons, ", "))
}

// Is reports whether the error is an admission rejection.
func (e *AdmissionError) Is(target error) bool { return target == ErrAdmission }

// DeadSelectorError is the typed dead-selector alarm carrying the aggregated
// rejection reasons that emptied the candidate set.
type DeadSelectorError struct {
	JobID   string
	PoolID  string
	Reasons map[string]int
}

func (e *DeadSelectorError) Error() string {
	keys := make([]string, 0, len(e.Reasons))
	for reason := range e.Reasons {
		keys = append(keys, reason)
	}
	slices.Sort(keys)
	parts := make([]string, 0, len(keys))
	for _, reason := range keys {
		parts = append(parts, fmt.Sprintf("%s(x%d)", reason, e.Reasons[reason]))
	}
	return fmt.Sprintf("dead selector for job %s in pool %s: %s", e.JobID, e.PoolID, strings.Join(parts, ", "))
}

// Is reports whether the error is a dead-selector alarm.
func (e *DeadSelectorError) Is(target error) bool { return target == ErrDeadSelector }
