// Package ilbreplay implements a simulator-free deterministic telemetry replay
// engine over the production ilb.Scheduler and internal/replayschema records.
package ilbreplay

import (
	"bufio"
	"cmp"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"io"
	"os"
	"slices"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
	"github.com/GroepOnline/Smart-load-orchestra/internal/replayschema"
)

// MaxLineBytes caps a single JSONL replay record at 8 MiB.
const MaxLineBytes = 8 << 20

// Bundle holds validated, deterministically ordered telemetry replay records.
type Bundle struct {
	Records []replayschema.ReplayRecord
}

// OutcomeSummary aggregates observed and causal counterfactual execution outcomes.
type OutcomeSummary struct {
	Count, Failures            int
	TotalLatencyMs, TotalCost  int64
	MeanLatencyMs, FailureRate float64
	P95LatencyMs               int64
}

// RunOptions configures optional replay features without changing scheduling semantics.
type RunOptions struct {
	ComputeDigest  bool
	FloorPSILimits ilb.PSILimits
}

// Result summarizes one deterministic policy replay over a Bundle.
type Result struct {
	Records, Decisions, Admissions, DeadSelectors, Escalations, OfflineAssigns, PSIAssigns int
	Digest                                                                                 string
	DegradedRatio                                                                          float64
	Outcomes                                                                               OutcomeSummary
	Violations                                                                             []string
}

// SafetyViolations returns the total number of offline and PSI safety breaches.
func (r Result) SafetyViolations() int { return r.OfflineAssigns + r.PSIAssigns }

// ExceedsPSILimits reports whether psi breaches any positive threshold in limits.
func ExceedsPSILimits(psi ilb.PSI, limits ilb.PSILimits) bool {
	return (limits.CPUAvg10 > 0 && psi.CPUAvg10 > limits.CPUAvg10) ||
		(limits.MemoryAvg10 > 0 && psi.MemoryAvg10 > limits.MemoryAvg10) ||
		(limits.IOAvg10 > 0 && psi.IOAvg10 > limits.IOAvg10)
}

// LoadBundle parses, validates, and sorts a JSONL replay bundle by (TimestampMs, Sequence, Kind).
func LoadBundle(r io.Reader) (Bundle, error) {
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 0, 64*1024), MaxLineBytes)
	var records []replayschema.ReplayRecord
	for lineNum := 1; scanner.Scan(); lineNum++ {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		var rec replayschema.ReplayRecord
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			return Bundle{}, fmt.Errorf("ilbreplay: replay line %d: decode JSON: %w", lineNum, err)
		}
		if err := validateRecord(rec, lineNum); err != nil {
			return Bundle{}, err
		}
		records = append(records, rec)
	}
	if err := scanner.Err(); err != nil {
		return Bundle{}, fmt.Errorf("ilbreplay: scan replay bundle: %w", err)
	}
	if len(records) == 0 {
		return Bundle{}, errors.New("ilbreplay: replay bundle contains no records")
	}
	slices.SortStableFunc(records, func(a, b replayschema.ReplayRecord) int {
		return cmp.Or(cmp.Compare(a.TimestampMs, b.TimestampMs), cmp.Compare(a.Sequence, b.Sequence), cmp.Compare(a.Kind, b.Kind))
	})
	return Bundle{Records: records}, nil
}

// LoadBundleFile opens and parses a JSONL replay bundle from path.
func LoadBundleFile(path string) (Bundle, error) {
	fh, err := os.Open(path) //nolint:gosec // reads validated or operator-configured file path
	if err != nil {
		return Bundle{}, fmt.Errorf("ilbreplay: open replay bundle %s: %w", path, err)
	}
	defer func() { _ = fh.Close() }()
	return LoadBundle(fh)
}

func validateRecord(rec replayschema.ReplayRecord, lineNum int) error {
	if rec.SchemaVersion != replayschema.ReplaySchemaVersion {
		return fmt.Errorf("ilbreplay: replay line %d: unsupported schema_version %q", lineNum, rec.SchemaVersion)
	}
	switch rec.Kind {
	case replayschema.ReplayKindSnapshot:
		if rec.Snapshot == nil {
			return fmt.Errorf("ilbreplay: replay line %d: snapshot payload missing", lineNum)
		}
	case replayschema.ReplayKindPSI:
		if rec.PSI == nil || strings.TrimSpace(rec.PSI.SystemID) == "" {
			return fmt.Errorf("ilbreplay: replay line %d: psi missing system_id", lineNum)
		}
	case replayschema.ReplayKindJobArrival:
		if rec.JobArrival == nil || strings.TrimSpace(rec.JobArrival.Job.ID) == "" {
			return fmt.Errorf("ilbreplay: replay line %d: job_arrival missing job.id", lineNum)
		}
	case replayschema.ReplayKindOutcome:
		if rec.Outcome == nil || strings.TrimSpace(rec.Outcome.SystemID) == "" {
			return fmt.Errorf("ilbreplay: replay line %d: outcome missing system_id", lineNum)
		}
	default:
		return fmt.Errorf("ilbreplay: replay line %d: unknown record kind %q", lineNum, rec.Kind)
	}
	return nil
}

type systemOutcomeProfile struct{ count, latencySum, costSum, failedSum int64 }

type replayState struct {
	pools       map[string]ilb.PoolInput
	systems     []ilb.SystemInput
	sysIdx      map[string]int
	jobAssigned map[string]string
	profiles    map[string]systemOutcomeProfile
	latencies   []int64
	outcomes    OutcomeSummary
	hasher      hash.Hash
	recBuf      []byte
}

func newReplayState(computeDigest bool) *replayState {
	st := &replayState{
		pools: make(map[string]ilb.PoolInput), sysIdx: make(map[string]int),
		jobAssigned: make(map[string]string), profiles: make(map[string]systemOutcomeProfile),
	}
	if computeDigest {
		st.hasher = sha256.New()
		st.recBuf = make([]byte, 0, 128)
	}
	return st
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
	f.systems, f.sysIdx = nextSystems, nextIdx
}

func (f *replayState) applyPSI(obs *replayschema.ReplayPSIObservation) {
	idx, ok := f.sysIdx[obs.SystemID]
	if !ok {
		return
	}
	if obs.Status != "" {
		f.systems[idx].Status = obs.Status
	}
	f.systems[idx].PSI = ilb.PSI{CPUAvg10: obs.CPUAvg10, MemoryAvg10: obs.MemoryAvg10, IOAvg10: obs.IOAvg10, AsOfMs: obs.AsOfMs}
}

func (f *replayState) recordOutcome(out *replayschema.ReplayOutcome, gamma, peakGamma, tsMs int64) {
	targetSysID, counterfactual := out.SystemID, false
	if out.JobID != "" {
		if assigned, ok := f.jobAssigned[out.JobID]; ok {
			counterfactual, targetSysID = assigned != out.SystemID, assigned
		}
	}
	idx, ok := f.sysIdx[targetSysID]
	if !ok {
		return
	}
	latMs, cost, failed := max(out.LatencyMs, 0), max(out.Cost, 0), out.Failed
	if counterfactual {
		if prof, hasProf := f.profiles[targetSysID]; hasProf && prof.count > 0 {
			latMs, cost, failed = prof.latencySum/prof.count, prof.costSum/prof.count, prof.failedSum*2 >= prof.count
		}
	}
	// Update empirical profile causally after counterfactual lookup so future outcomes never leak.
	obs := f.profiles[out.SystemID]
	obs.count++
	obs.latencySum += max(out.LatencyMs, 0)
	obs.costSum += max(out.Cost, 0)
	if out.Failed {
		obs.failedSum++
	}
	f.profiles[out.SystemID] = obs

	f.outcomes.Count++
	f.outcomes.TotalLatencyMs += latMs
	f.outcomes.TotalCost += cost
	if failed {
		f.outcomes.Failures++
	}
	f.latencies = append(f.latencies, latMs)
	f.systems[idx].Learn = ilb.UpdateOnOutcome(f.systems[idx].Learn, latMs, cost, failed, gamma, peakGamma, tsMs)
}

func (f *replayState) writeDigest(tag byte, step int64, poolID, idPrefix, sysID string, scoreMicro int64, candidates int, escalated bool) {
	if f.hasher == nil {
		return
	}
	b := f.recBuf[:0]
	b = binary.LittleEndian.AppendUint64(b, uint64(tag))
	b = binary.LittleEndian.AppendUint64(b, uint64(step))        //nolint:gosec // bounded replay digest encoding
	b = binary.LittleEndian.AppendUint16(b, uint16(len(poolID))) //nolint:gosec // bounded replay digest encoding
	b = append(b, poolID...)
	b = binary.LittleEndian.AppendUint16(b, uint16(len(idPrefix)+len(sysID))) //nolint:gosec // bounded replay digest encoding
	b = append(b, idPrefix...)
	b = append(b, sysID...)
	b = binary.LittleEndian.AppendUint64(b, uint64(scoreMicro)) //nolint:gosec // bounded replay digest encoding
	b = binary.LittleEndian.AppendUint64(b, uint64(candidates)) //nolint:gosec // bounded replay digest encoding
	if escalated {
		b = append(b, 1)
	} else {
		b = append(b, 0)
	}
	_, _ = f.hasher.Write(b)
	f.recBuf = b
}

// Run deterministically replays bundle against policy using the production ilb.Scheduler.
func Run(policy ilb.PolicyConfig, bundle Bundle, opts RunOptions) (Result, error) {
	if len(bundle.Records) == 0 {
		return Result{}, errors.New("ilbreplay: replay bundle contains no records")
	}
	sched, err := ilb.NewScheduler(policy)
	if err != nil {
		return Result{}, fmt.Errorf("ilbreplay: init scheduler: %w", err)
	}
	pol := sched.Policy()
	gamma, peakGamma, disc := ilb.Quantize(pol.EWMADecay), ilb.Quantize(pol.PeakDecay), ilb.Quantize(pol.DiscountGamma)
	fleet := newReplayState(opts.ComputeDigest)
	res := Result{Records: len(bundle.Records)}

	for stepIdx, rec := range bundle.Records {
		switch rec.Kind {
		case replayschema.ReplayKindSnapshot:
			fleet.applySnapshot(rec.Snapshot)
		case replayschema.ReplayKindPSI:
			fleet.applyPSI(rec.PSI)
		case replayschema.ReplayKindJobArrival:
			for i := range fleet.systems {
				fleet.systems[i].Learn.AssignmentsMicro = ilb.DecayCounts(fleet.systems[i].Learn.AssignmentsMicro, disc)
			}
			if err := replayJobStep(sched, fleet, rec, int64(stepIdx), pol.PSILimits, opts.FloorPSILimits, &res); err != nil {
				return Result{}, err
			}
		case replayschema.ReplayKindOutcome:
			fleet.recordOutcome(rec.Outcome, gamma, peakGamma, rec.TimestampMs)
		}
	}
	finalizeResult(fleet, &res)
	return res, nil
}

func replayJobStep(sched ilb.Scheduler, fleet *replayState, rec replayschema.ReplayRecord, step int64, limits, floor ilb.PSILimits, res *Result) error {
	arrival := rec.JobArrival
	pool, ok := fleet.pools[arrival.Job.PoolID]
	if !ok {
		if len(fleet.pools) > 0 {
			res.DeadSelectors++
			fleet.writeDigest(2, step, arrival.Job.PoolID, "", "!dead", 0, 0, false)
			return nil
		}
		pool = ilb.PoolInput{ID: arrival.Job.PoolID, Tiers: []ilb.PoolTier{{Tier: 1, Placement: ilb.PlacementSpread}}}
	}
	dec, schedErr := sched.Schedule(ilb.ScheduleInput{Job: arrival.Job, Rule: arrival.Rule, Pool: pool, Systems: fleet.systems, NowMs: rec.TimestampMs})
	if schedErr != nil {
		return handleScheduleError(schedErr, arrival.Job.ID, pool.ID, step, len(dec.Trace.Candidates), fleet, res)
	}
	res.Decisions++
	if dec.Trace.TierEscalation {
		res.Escalations++
	}
	idx, ok := fleet.sysIdx[dec.Chosen.SystemID]
	if !ok {
		return fmt.Errorf("ilbreplay: scheduler chose unknown system %q at step %d", dec.Chosen.SystemID, step)
	}
	sys := &fleet.systems[idx]
	if sys.Status != ilb.StatusOnline {
		res.OfflineAssigns++
	}
	if ExceedsPSILimits(sys.PSI, limits) || ExceedsPSILimits(sys.PSI, floor) {
		res.PSIAssigns++
	}
	sys.Learn = ilb.UpdateOnAssign(sys.Learn)
	fleet.jobAssigned[arrival.Job.ID] = sys.ID
	fleet.writeDigest(0, step, pool.ID, "", sys.ID, dec.Chosen.ScoreMicro, len(dec.Trace.Candidates), dec.Trace.TierEscalation)
	return nil
}

func handleScheduleError(schedErr error, jobID, poolID string, step int64, candidates int, fleet *replayState, res *Result) error {
	if ae, ok := errors.AsType[*ilb.AdmissionError](schedErr); ok {
		res.Admissions++
		reason := "admission"
		if len(ae.Reasons) > 0 {
			reason = ae.Reasons[0]
		}
		fleet.writeDigest(1, step, poolID, "!admission:", reason, 0, candidates, false)
		return nil
	}
	if _, ok := errors.AsType[*ilb.DeadSelectorError](schedErr); ok {
		res.DeadSelectors++
		fleet.writeDigest(2, step, poolID, "", "!dead", 0, candidates, false)
		return nil
	}
	return fmt.Errorf("ilbreplay: schedule job %q: %w", jobID, schedErr)
}

func finalizeResult(fleet *replayState, res *Result) {
	if fleet.outcomes.Count > 0 {
		fleet.outcomes.MeanLatencyMs = float64(fleet.outcomes.TotalLatencyMs) / float64(fleet.outcomes.Count)
		fleet.outcomes.FailureRate = float64(fleet.outcomes.Failures) / float64(fleet.outcomes.Count)
		slices.Sort(fleet.latencies)
		p95Idx := min(max((95*len(fleet.latencies)+99)/100-1, 0), len(fleet.latencies)-1)
		fleet.outcomes.P95LatencyMs = fleet.latencies[p95Idx]
	}
	res.Outcomes = fleet.outcomes
	if total := res.Decisions + res.Admissions + res.DeadSelectors; total > 0 {
		res.DegradedRatio = float64(res.Admissions+res.DeadSelectors) / float64(total)
	}
	if res.OfflineAssigns > 0 {
		res.Violations = append(res.Violations, fmt.Sprintf("replay assigned offline system %d time(s)", res.OfflineAssigns))
	}
	if res.PSIAssigns > 0 {
		res.Violations = append(res.Violations, fmt.Sprintf("replay assigned PSI-exceeding system %d time(s)", res.PSIAssigns))
	}
	if fleet.hasher != nil {
		var sum [sha256.Size]byte
		fleet.hasher.Sum(sum[:0])
		res.Digest = hex.EncodeToString(sum[:])
	}
}
