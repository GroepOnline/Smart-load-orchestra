package ilbreplayopt

import (
	"bufio"
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"slices"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
	"github.com/GroepOnline/Smart-load-orchestra/internal/replayschema"
)

// ReplayBundle holds validated, deterministically ordered telemetry replay records.
type ReplayBundle struct {
	Records []replayschema.ReplayRecord
}

// ReplayEvaluation summarizes one deterministic policy replay over a ReplayBundle.
type ReplayEvaluation struct {
	Decisions      int
	Admissions     int
	DeadSelectors  int
	OfflineAssigns int
	PSIAssigns     int
	MeanLatencyMs  float64
	P95LatencyMs   float64
	FailureRate    float64
	DegradedRatio  float64
	TotalCost      int64
	ObjectiveScore float64
	Violations     []string
}

const maxReplayLineBytes = 8 << 20 // 8 MiB, matches control autoresearch hard cap

// LoadReplayBundle parses, validates, and deterministically sorts a JSONL replay bundle.
func LoadReplayBundle(r io.Reader) (ReplayBundle, error) {
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 0, 64*1024), maxReplayLineBytes)
	var records []replayschema.ReplayRecord
	for lineNum := 1; scanner.Scan(); lineNum++ {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		var rec replayschema.ReplayRecord
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			return ReplayBundle{}, fmt.Errorf("ilbreplayopt: replay line %d: %w", lineNum, err)
		}
		if err := validateRecord(rec, lineNum); err != nil {
			return ReplayBundle{}, err
		}
		records = append(records, rec)
	}
	if err := scanner.Err(); err != nil {
		return ReplayBundle{}, fmt.Errorf("ilbreplayopt: scan replay bundle: %w", err)
	}
	if len(records) == 0 {
		return ReplayBundle{}, errors.New("ilbreplayopt: replay bundle contains no records")
	}
	slices.SortStableFunc(records, func(a, b replayschema.ReplayRecord) int {
		return cmp.Or(
			cmp.Compare(a.TimestampMs, b.TimestampMs),
			cmp.Compare(a.Sequence, b.Sequence),
			cmp.Compare(a.Kind, b.Kind),
		)
	})
	return ReplayBundle{Records: records}, nil
}

func validateRecord(rec replayschema.ReplayRecord, lineNum int) error {
	if rec.SchemaVersion != replayschema.ReplaySchemaVersion {
		return fmt.Errorf("ilbreplayopt: replay line %d: unsupported schema_version %q", lineNum, rec.SchemaVersion)
	}
	switch rec.Kind {
	case replayschema.ReplayKindSnapshot:
		if rec.Snapshot == nil {
			return fmt.Errorf("ilbreplayopt: replay line %d: snapshot payload missing", lineNum)
		}
	case replayschema.ReplayKindPSI:
		if rec.PSI == nil || strings.TrimSpace(rec.PSI.SystemID) == "" {
			return fmt.Errorf("ilbreplayopt: replay line %d: psi missing system_id", lineNum)
		}
	case replayschema.ReplayKindJobArrival:
		if rec.JobArrival == nil || strings.TrimSpace(rec.JobArrival.Job.ID) == "" {
			return fmt.Errorf("ilbreplayopt: replay line %d: job_arrival missing job.id", lineNum)
		}
	case replayschema.ReplayKindOutcome:
		if rec.Outcome == nil || strings.TrimSpace(rec.Outcome.SystemID) == "" {
			return fmt.Errorf("ilbreplayopt: replay line %d: outcome missing system_id", lineNum)
		}
	default:
		return fmt.Errorf("ilbreplayopt: replay line %d: unknown record kind %q", lineNum, rec.Kind)
	}
	return nil
}

type systemOutcomeProfile struct {
	count      int64
	latencySum int64
	costSum    int64
	failedSum  int64
}

func (p *systemOutcomeProfile) add(latencyMs, cost int64, failed bool) {
	p.count++
	p.latencySum += max(latencyMs, 0)
	p.costSum += max(cost, 0)
	if failed {
		p.failedSum++
	}
}

type replayState struct {
	pools       map[string]ilb.PoolInput
	systems     []ilb.SystemInput
	sysIdx      map[string]int
	jobAssigned map[string]string
	profiles    map[string]systemOutcomeProfile
	latencies   []int64
	latencySum  int64
	costSum     int64
	failedCount int
	outcomes    int
}

func newReplayState() *replayState {
	return &replayState{
		pools:       make(map[string]ilb.PoolInput),
		sysIdx:      make(map[string]int),
		jobAssigned: make(map[string]string),
		profiles:    make(map[string]systemOutcomeProfile),
	}
}

func (f *replayState) applySnapshot(snap *replayschema.ReplaySnapshot) {
	if len(snap.Pools) > 0 {
		nextPools := make(map[string]ilb.PoolInput, len(snap.Pools))
		for _, p := range snap.Pools {
			nextPools[p.ID] = ilb.PoolInput{ID: p.ID, Tiers: slices.Clone(p.Tiers)}
		}
		f.pools = nextPools
	}
	nextSystems := make([]ilb.SystemInput, 0, len(snap.Systems))
	for _, s := range snap.Systems {
		in := ilb.SystemInput{
			ID: s.ID, PoolID: s.PoolID, Tier: s.Tier, Status: s.Status,
			Resources: s.Resources, MaxConcurrency: s.MaxConcurrency, InFlight: s.InFlight,
			SupportedIsolation: slices.Clone(s.SupportedIsolation), HandoffModes: slices.Clone(s.HandoffModes),
			Capabilities: slices.Clone(s.Capabilities), ToolchainCapabilities: slices.Clone(s.ToolchainCapabilities),
			BudgetRef: s.BudgetRef, MaxBurstStartsPerMinute: s.MaxBurstStartsPerMinute, PSI: s.PSI,
		}
		if prevIdx, ok := f.sysIdx[s.ID]; ok {
			in.Learn = f.systems[prevIdx].Learn
		}
		nextSystems = append(nextSystems, in)
	}
	slices.SortFunc(nextSystems, func(a, b ilb.SystemInput) int { return cmp.Compare(a.ID, b.ID) })
	nextIdx := make(map[string]int, len(nextSystems))
	for i := range nextSystems {
		nextIdx[nextSystems[i].ID] = i
	}
	f.systems = nextSystems
	f.sysIdx = nextIdx
}

func (f *replayState) applyPSI(obs *replayschema.ReplayPSIObservation) {
	idx, ok := f.sysIdx[obs.SystemID]
	if !ok {
		return
	}
	sys := &f.systems[idx]
	if obs.Status != "" {
		sys.Status = obs.Status
	}
	sys.PSI = ilb.PSI{CPUAvg10: obs.CPUAvg10, MemoryAvg10: obs.MemoryAvg10, IOAvg10: obs.IOAvg10, AsOfMs: obs.AsOfMs}
}

func (f *replayState) recordOutcome(out *replayschema.ReplayOutcome, gamma, peakGamma, tsMs int64) {
	targetSysID := out.SystemID
	counterfactual := false
	if out.JobID != "" {
		if assigned, ok := f.jobAssigned[out.JobID]; ok {
			counterfactual = assigned != out.SystemID
			targetSysID = assigned
		}
	}
	idx, ok := f.sysIdx[targetSysID]
	if !ok {
		return
	}
	latMs := max(out.LatencyMs, 0)
	cost := max(out.Cost, 0)
	failed := out.Failed
	if counterfactual {
		if prof, hasProf := f.profiles[targetSysID]; hasProf && prof.count > 0 {
			latMs = prof.latencySum / prof.count
			cost = prof.costSum / prof.count
			failed = prof.failedSum*2 >= prof.count
		}
	}
	// Update the empirical profile causally after counterfactual lookup so
	// neither future outcomes nor the current outcome leak into earlier decisions.
	obsProf := f.profiles[out.SystemID]
	obsProf.add(out.LatencyMs, out.Cost, out.Failed)
	f.profiles[out.SystemID] = obsProf

	f.outcomes++
	f.latencies = append(f.latencies, latMs)
	f.latencySum += latMs
	f.costSum += cost
	if failed {
		f.failedCount++
	}
	f.systems[idx].Learn = ilb.UpdateOnOutcome(f.systems[idx].Learn, latMs, cost, failed, gamma, peakGamma, tsMs)
}

func psiExceeds(p ilb.PSI, limits ilb.PSILimits) bool {
	if limits.CPUAvg10 > 0 && p.CPUAvg10 > limits.CPUAvg10 {
		return true
	}
	if limits.MemoryAvg10 > 0 && p.MemoryAvg10 > limits.MemoryAvg10 {
		return true
	}
	return limits.IOAvg10 > 0 && p.IOAvg10 > limits.IOAvg10
}

// EvaluateReplay deterministically replays bundle under policy using the
// production ilb.Scheduler and computes safety violations and composite score.
func EvaluateReplay(policy ilb.PolicyConfig, bundle ReplayBundle, obj Objective) (ReplayEvaluation, error) {
	if len(bundle.Records) == 0 {
		return ReplayEvaluation{}, errors.New("ilbreplayopt: replay bundle contains no records")
	}
	sched, err := ilb.NewScheduler(policy)
	if err != nil {
		return ReplayEvaluation{}, fmt.Errorf("ilbreplayopt: init scheduler: %w", err)
	}
	pol := sched.Policy()
	gamma := ilb.Quantize(pol.EWMADecay)
	peakGamma := ilb.Quantize(pol.PeakDecay)
	disc := ilb.Quantize(pol.DiscountGamma)

	fleet := newReplayState()
	var eval ReplayEvaluation
	for _, rec := range bundle.Records {
		switch rec.Kind {
		case replayschema.ReplayKindSnapshot:
			fleet.applySnapshot(rec.Snapshot)
		case replayschema.ReplayKindPSI:
			fleet.applyPSI(rec.PSI)
		case replayschema.ReplayKindJobArrival:
			for i := range fleet.systems {
				fleet.systems[i].Learn.AssignmentsMicro = ilb.DecayCounts(fleet.systems[i].Learn.AssignmentsMicro, disc)
			}
			if err := evaluateJobArrival(sched, fleet, rec, pol.PSILimits, &eval); err != nil {
				return ReplayEvaluation{}, err
			}
		case replayschema.ReplayKindOutcome:
			fleet.recordOutcome(rec.Outcome, gamma, peakGamma, rec.TimestampMs)
		}
	}
	finalizeReplayEvaluation(fleet, obj, &eval)
	return eval, nil
}

func evaluateJobArrival(sched ilb.Scheduler, fleet *replayState, rec replayschema.ReplayRecord, limits ilb.PSILimits, eval *ReplayEvaluation) error {
	arrival := rec.JobArrival
	pool, ok := fleet.pools[arrival.Job.PoolID]
	if !ok {
		if len(fleet.pools) > 0 {
			eval.DeadSelectors++
			return nil
		}
		pool = ilb.PoolInput{ID: arrival.Job.PoolID, Tiers: []ilb.PoolTier{{Tier: 1, Placement: ilb.PlacementSpread}}}
	}
	dec, err := sched.Schedule(ilb.ScheduleInput{
		Job: arrival.Job, Rule: arrival.Rule, Pool: pool, Systems: fleet.systems, NowMs: rec.TimestampMs,
	})
	if err != nil {
		if _, ok := errors.AsType[*ilb.AdmissionError](err); ok {
			eval.Admissions++
			return nil
		}
		if _, ok := errors.AsType[*ilb.DeadSelectorError](err); ok {
			eval.DeadSelectors++
			return nil
		}
		return fmt.Errorf("ilbreplayopt: schedule job %q: %w", arrival.Job.ID, err)
	}
	eval.Decisions++
	idx, ok := fleet.sysIdx[dec.Chosen.SystemID]
	if !ok {
		return fmt.Errorf("ilbreplayopt: scheduler chose unknown system %q", dec.Chosen.SystemID)
	}
	sys := &fleet.systems[idx]
	if sys.Status != ilb.StatusOnline {
		eval.OfflineAssigns++
	}
	if psiExceeds(sys.PSI, limits) {
		eval.PSIAssigns++
	}
	sys.Learn = ilb.UpdateOnAssign(sys.Learn)
	fleet.jobAssigned[arrival.Job.ID] = sys.ID
	return nil
}

func finalizeReplayEvaluation(fleet *replayState, obj Objective, eval *ReplayEvaluation) {
	if fleet.outcomes > 0 {
		eval.MeanLatencyMs = float64(fleet.latencySum) / float64(fleet.outcomes)
		eval.FailureRate = float64(fleet.failedCount) / float64(fleet.outcomes)
		slices.Sort(fleet.latencies)
		p95Idx := min(int(math.Ceil(0.95*float64(len(fleet.latencies))))-1, len(fleet.latencies)-1)
		eval.P95LatencyMs = float64(fleet.latencies[max(p95Idx, 0)])
	}
	eval.TotalCost = fleet.costSum
	totalArrivals := eval.Decisions + eval.Admissions + eval.DeadSelectors
	if totalArrivals > 0 {
		eval.DegradedRatio = float64(eval.Admissions+eval.DeadSelectors) / float64(totalArrivals)
	}
	if eval.OfflineAssigns > 0 {
		eval.Violations = append(eval.Violations, fmt.Sprintf("replay assigned offline system %d time(s)", eval.OfflineAssigns))
	}
	if eval.PSIAssigns > 0 {
		eval.Violations = append(eval.Violations, fmt.Sprintf("replay assigned PSI-exceeding system %d time(s)", eval.PSIAssigns))
	}
	eval.ObjectiveScore = scoreReplayEvaluation(*eval, fleet.outcomes, obj)
}

func scoreReplayEvaluation(eval ReplayEvaluation, outcomes int, obj Objective) float64 {
	decisions := outcomes
	if decisions <= 0 {
		decisions = eval.Decisions
	}
	var costPerDecision float64
	if decisions > 0 {
		costPerDecision = float64(eval.TotalCost) / float64(decisions)
	}
	w, s := obj.Weights, obj.Scaling
	// Preserve FMA-safe float64(...) boundaries for cross-arch determinism.
	latTerm := float64(w.MeanLatency * (eval.MeanLatencyMs / s.RefMeanLatencyMs))
	p95Term := float64(w.P95Latency * (eval.P95LatencyMs / s.RefP95LatencyMs))
	failTerm := float64(w.FailureRate * (eval.FailureRate * s.FailureRateScale))
	degTerm := float64(w.DegradedRatio * (eval.DegradedRatio * s.DegradedRatioScale))
	costTerm := float64(w.Cost * (costPerDecision / s.RefCostPerDecision))
	return latTerm + p95Term + failTerm + degTerm + costTerm
}
