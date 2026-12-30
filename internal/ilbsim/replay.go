package ilbsim

import (
	"bufio"
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
)

// ReplaySchemaVersion pins the wire format for exported JSONL replay bundles.
const ReplaySchemaVersion = "1.0"

// Replay record kind discriminators.
const (
	ReplayKindSnapshot   = "snapshot"
	ReplayKindPSI        = "psi"
	ReplayKindJobArrival = "job_arrival"
	ReplayKindOutcome    = "outcome"
)

// ReplayPool captures a pool's placement tiers in a replay snapshot.
type ReplayPool struct {
	ID    string         `json:"id"`
	Tiers []ilb.PoolTier `json:"tiers"`
}

// ReplaySystem captures an anonymized system snapshot for replay simulation.
type ReplaySystem struct {
	ID                      string                         `json:"id"`
	PoolID                  string                         `json:"pool_id"`
	Tier                    int                            `json:"tier"`
	Status                  string                         `json:"status"`
	Resources               ilb.Resources                  `json:"resources"`
	MaxConcurrency          int64                          `json:"max_concurrency"`
	InFlight                int64                          `json:"in_flight,omitempty"`
	SupportedIsolation      []string                       `json:"supported_isolation,omitempty"`
	HandoffModes            []string                       `json:"handoff_modes,omitempty"`
	Capabilities            []string                       `json:"capabilities,omitempty"`
	ToolchainCapabilities   []ilb.ToolchainCapabilityInput `json:"toolchain_capabilities,omitempty"`
	BudgetRef               string                         `json:"budget_ref,omitempty"`
	MaxBurstStartsPerMinute int64                          `json:"max_burst_starts_per_minute,omitempty"`
	PSI                     ilb.PSI                        `json:"psi"`
}

// ReplaySnapshot records fleet topology at a point in time.
type ReplaySnapshot struct {
	Pools   []ReplayPool   `json:"pools,omitempty"`
	Systems []ReplaySystem `json:"systems,omitempty"`
}

// ReplayPSIObservation records a pressure-stall reading for one system.
type ReplayPSIObservation struct {
	SystemID    string `json:"system_id"`
	Status      string `json:"status,omitempty"`
	CPUAvg10    int64  `json:"cpu_avg10"`
	MemoryAvg10 int64  `json:"memory_avg10"`
	IOAvg10     int64  `json:"io_avg10"`
	AsOfMs      int64  `json:"as_of_ms"`
}

// ReplayJobArrival records an anonymized job entering the scheduler.
type ReplayJobArrival struct {
	Job  ilb.JobInput  `json:"job"`
	Rule ilb.RuleInput `json:"rule"`
}

// ReplayOutcome records an observed execution outcome used to update learning state.
type ReplayOutcome struct {
	JobID     string `json:"job_id,omitempty"`
	SystemID  string `json:"system_id"`
	LatencyMs int64  `json:"latency_ms"`
	Cost      int64  `json:"cost"`
	Failed    bool   `json:"failed"`
}

// ReplayRecord is one versioned JSONL entry in a production telemetry replay bundle.
type ReplayRecord struct {
	SchemaVersion string                `json:"schema_version"`
	Kind          string                `json:"kind"`
	Sequence      int64                 `json:"sequence"`
	TimestampMs   int64                 `json:"timestamp_ms"`
	Snapshot      *ReplaySnapshot       `json:"snapshot,omitempty"`
	PSI           *ReplayPSIObservation `json:"psi,omitempty"`
	JobArrival    *ReplayJobArrival     `json:"job_arrival,omitempty"`
	Outcome       *ReplayOutcome        `json:"outcome,omitempty"`
}

// ReplayBundle holds a validated, deterministically ordered set of replay records.
type ReplayBundle struct {
	Records []ReplayRecord
}

// ReplayResult captures the deterministic digest, safety counts, and outcome
// telemetry produced by replaying a production bundle against a PolicyConfig.
type ReplayResult struct {
	Records        int              `json:"records"`
	Digest         string           `json:"digest"`
	Decisions      int              `json:"decisions"`
	Admissions     int              `json:"admissions"`
	DeadSelectors  int              `json:"dead_selectors"`
	Escalations    int              `json:"escalations"`
	OfflineAssigns int              `json:"offline_assigns"`
	PSIAssigns     int              `json:"psi_assigns"`
	Outcomes       OutcomeTelemetry `json:"outcomes"`
	Violations     []string         `json:"violations,omitempty"`
}

// SafetyViolations returns the total number of offline and PSI safety breaches.
func (r ReplayResult) SafetyViolations() int {
	return r.OfflineAssigns + r.PSIAssigns
}

// LoadReplayBundle parses and validates a JSONL replay bundle from r and sorts
// records deterministically by (TimestampMs, Sequence).
func LoadReplayBundle(r io.Reader) (ReplayBundle, error) {
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	var records []ReplayRecord
	lineNum := 0
	for scanner.Scan() {
		lineNum++
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		var rec ReplayRecord
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			return ReplayBundle{}, fmt.Errorf("replay line %d: decode JSON: %w", lineNum, err)
		}
		if err := validateReplayRecord(rec, lineNum); err != nil {
			return ReplayBundle{}, err
		}
		records = append(records, rec)
	}
	if err := scanner.Err(); err != nil {
		return ReplayBundle{}, fmt.Errorf("scan replay bundle: %w", err)
	}
	if len(records) == 0 {
		return ReplayBundle{}, fmt.Errorf("replay bundle contains no records")
	}
	slices.SortStableFunc(records, func(a, b ReplayRecord) int {
		return cmp.Or(
			cmp.Compare(a.TimestampMs, b.TimestampMs),
			cmp.Compare(a.Sequence, b.Sequence),
			cmp.Compare(a.Kind, b.Kind),
		)
	})
	return ReplayBundle{Records: records}, nil
}

// LoadReplayBundleFile opens and parses a JSONL replay bundle from path.
func LoadReplayBundleFile(path string) (ReplayBundle, error) {
	fh, err := os.Open(path) //nolint:gosec // reads validated or operator-configured file path
	if err != nil {
		return ReplayBundle{}, fmt.Errorf("open replay bundle %s: %w", path, err)
	}
	defer func() { _ = fh.Close() }()
	return LoadReplayBundle(fh)
}

func validateReplayRecord(rec ReplayRecord, lineNum int) error {
	if rec.SchemaVersion != ReplaySchemaVersion {
		return fmt.Errorf("replay line %d: unsupported schema_version %q", lineNum, rec.SchemaVersion)
	}
	switch rec.Kind {
	case ReplayKindSnapshot:
		if rec.Snapshot == nil {
			return fmt.Errorf("replay line %d: snapshot record missing snapshot payload", lineNum)
		}
	case ReplayKindPSI:
		if rec.PSI == nil || strings.TrimSpace(rec.PSI.SystemID) == "" {
			return fmt.Errorf("replay line %d: psi record missing system_id", lineNum)
		}
	case ReplayKindJobArrival:
		if rec.JobArrival == nil || strings.TrimSpace(rec.JobArrival.Job.ID) == "" {
			return fmt.Errorf("replay line %d: job_arrival record missing job.id", lineNum)
		}
	case ReplayKindOutcome:
		if rec.Outcome == nil || strings.TrimSpace(rec.Outcome.SystemID) == "" {
			return fmt.Errorf("replay line %d: outcome record missing system_id", lineNum)
		}
	default:
		return fmt.Errorf("replay line %d: unknown record kind %q", lineNum, rec.Kind)
	}
	return nil
}

type replayFleetState struct {
	pools       map[string]ilb.PoolInput
	systems     []ilb.SystemInput
	sysIdx      map[string]int
	jobAssigned map[string]string
}

func newReplayFleetState() *replayFleetState {
	return &replayFleetState{
		pools:       make(map[string]ilb.PoolInput),
		sysIdx:      make(map[string]int),
		jobAssigned: make(map[string]string),
	}
}

func (f *replayFleetState) applySnapshot(snap *ReplaySnapshot) {
	for _, p := range snap.Pools {
		tiers := make([]ilb.PoolTier, len(p.Tiers))
		copy(tiers, p.Tiers)
		f.pools[p.ID] = ilb.PoolInput{ID: p.ID, Tiers: tiers}
	}
	for _, s := range snap.Systems {
		in := toReplaySystemInput(s)
		if idx, ok := f.sysIdx[s.ID]; ok {
			in.Learn = f.systems[idx].Learn
			f.systems[idx] = in
			continue
		}
		f.sysIdx[s.ID] = len(f.systems)
		f.systems = append(f.systems, in)
	}
	// Keep system slice deterministically ordered by ID for cross-arch stability.
	slices.SortFunc(f.systems, func(a, b ilb.SystemInput) int {
		return cmp.Compare(a.ID, b.ID)
	})
	for i := range f.systems {
		f.sysIdx[f.systems[i].ID] = i
	}
}

func toReplaySystemInput(s ReplaySystem) ilb.SystemInput {
	return ilb.SystemInput{
		ID:                      s.ID,
		PoolID:                  s.PoolID,
		Tier:                    s.Tier,
		Status:                  s.Status,
		Resources:               s.Resources,
		MaxConcurrency:          s.MaxConcurrency,
		InFlight:                s.InFlight,
		SupportedIsolation:      slices.Clone(s.SupportedIsolation),
		HandoffModes:            slices.Clone(s.HandoffModes),
		Capabilities:            slices.Clone(s.Capabilities),
		ToolchainCapabilities:   slices.Clone(s.ToolchainCapabilities),
		BudgetRef:               s.BudgetRef,
		MaxBurstStartsPerMinute: s.MaxBurstStartsPerMinute,
		PSI:                     s.PSI,
	}
}

func (f *replayFleetState) applyPSI(obs *ReplayPSIObservation) {
	idx, ok := f.sysIdx[obs.SystemID]
	if !ok {
		return
	}
	sys := &f.systems[idx]
	if obs.Status != "" {
		sys.Status = obs.Status
	}
	sys.PSI = ilb.PSI{
		CPUAvg10:    obs.CPUAvg10,
		MemoryAvg10: obs.MemoryAvg10,
		IOAvg10:     obs.IOAvg10,
		AsOfMs:      obs.AsOfMs,
	}
}

func (f *replayFleetState) decayAll(disc int64) {
	for i := range f.systems {
		f.systems[i].Learn.AssignmentsMicro = ilb.DecayCounts(f.systems[i].Learn.AssignmentsMicro, disc)
	}
}

// RunReplay replays a validated production telemetry bundle against policy and
// returns a cross-architecture deterministic SHA-256 decision stream digest,
// safety invariant counts, and outcome telemetry.
func RunReplay(policy ilb.PolicyConfig, bundle ReplayBundle) (ReplayResult, error) {
	if len(bundle.Records) == 0 {
		return ReplayResult{}, fmt.Errorf("replay bundle contains no records")
	}
	sched, err := ilb.NewScheduler(policy)
	if err != nil {
		return ReplayResult{}, fmt.Errorf("create replay scheduler: %w", err)
	}
	pol := sched.Policy()
	gamma := ilb.Quantize(pol.EWMADecay)
	peakGamma := ilb.Quantize(pol.PeakDecay)
	disc := ilb.Quantize(pol.DiscountGamma)
	limits := pol.PSILimits

	fleet := newReplayFleetState()
	hasher := sha256.New()
	recBuf := make([]byte, 0, 128)
	res := ReplayResult{Records: len(bundle.Records)}

	for stepIdx, rec := range bundle.Records {
		switch rec.Kind {
		case ReplayKindSnapshot:
			fleet.applySnapshot(rec.Snapshot)
		case ReplayKindPSI:
			fleet.applyPSI(rec.PSI)
		case ReplayKindJobArrival:
			fleet.decayAll(disc)
			recBuf, err = replayJobStep(sched, fleet, rec, int64(stepIdx), limits, &res, recBuf)
			if err != nil {
				return ReplayResult{}, err
			}
			_, _ = hasher.Write(recBuf)
		case ReplayKindOutcome:
			replayOutcomeStep(fleet, rec, gamma, peakGamma, &res)
		}
	}

	res.Outcomes.finalize()
	if res.OfflineAssigns > 0 {
		res.Violations = append(res.Violations, fmt.Sprintf("replay assigned offline system %d time(s)", res.OfflineAssigns))
	}
	if res.PSIAssigns > 0 {
		res.Violations = append(res.Violations, fmt.Sprintf("replay assigned PSI-exceeding system %d time(s)", res.PSIAssigns))
	}
	var sum [sha256.Size]byte
	hasher.Sum(sum[:0])
	res.Digest = hex.EncodeToString(sum[:])
	return res, nil
}

func replayJobStep(
	sched ilb.Scheduler,
	fleet *replayFleetState,
	rec ReplayRecord,
	step int64,
	limits ilb.PSILimits,
	res *ReplayResult,
	recBuf []byte,
) ([]byte, error) {
	arrival := rec.JobArrival
	pool, ok := fleet.pools[arrival.Job.PoolID]
	if !ok {
		pool = ilb.PoolInput{
			ID:    arrival.Job.PoolID,
			Tiers: []ilb.PoolTier{{Tier: 1, Placement: ilb.PlacementSpread}},
		}
	}
	dec, schedErr := sched.Schedule(ilb.ScheduleInput{
		Job:     arrival.Job,
		Rule:    arrival.Rule,
		Pool:    pool,
		Systems: fleet.systems,
		NowMs:   rec.TimestampMs,
	})
	if schedErr != nil {
		if ae, ok := errors.AsType[*ilb.AdmissionError](schedErr); ok {
			res.Admissions++
			reason := "admission"
			if len(ae.Reasons) > 0 {
				reason = ae.Reasons[0]
			}
			return appendDigestRecord(recBuf[:0], 1, step, pool.ID, "!admission:", reason, 0, len(dec.Trace.Candidates), false), nil
		}
		res.DeadSelectors++
		return appendDigestRecord(recBuf[:0], 2, step, pool.ID, "", "!dead", 0, len(dec.Trace.Candidates), false), nil
	}
	res.Decisions++
	if dec.Trace.TierEscalation {
		res.Escalations++
	}
	idx, ok := fleet.sysIdx[dec.Chosen.SystemID]
	if !ok {
		return nil, fmt.Errorf("replay scheduler returned unknown system %q at step %d", dec.Chosen.SystemID, step)
	}
	sys := &fleet.systems[idx]
	if sys.Status != ilb.StatusOnline {
		res.OfflineAssigns++
	}
	if exceedsPSILimits(sys.PSI, limits) || exceedsPSILimits(sys.PSI, simSafetyLimits) {
		res.PSIAssigns++
	}
	sys.Learn = ilb.UpdateOnAssign(sys.Learn)
	fleet.jobAssigned[arrival.Job.ID] = sys.ID
	return appendDigestRecord(recBuf[:0], 0, step, pool.ID, "", sys.ID, dec.Chosen.ScoreMicro, len(dec.Trace.Candidates), dec.Trace.TierEscalation), nil
}

func replayOutcomeStep(fleet *replayFleetState, rec ReplayRecord, gamma, peakGamma int64, res *ReplayResult) {
	out := rec.Outcome
	targetSysID := out.SystemID
	if out.JobID != "" {
		if assigned, ok := fleet.jobAssigned[out.JobID]; ok {
			targetSysID = assigned
		}
	}
	idx, ok := fleet.sysIdx[targetSysID]
	if !ok {
		return
	}
	latMs := max(out.LatencyMs, 0)
	cost := max(out.Cost, 0)
	res.Outcomes.record(latMs, cost, out.Failed)
	fleet.systems[idx].Learn = ilb.UpdateOnOutcome(fleet.systems[idx].Learn, latMs, cost, out.Failed, gamma, peakGamma, rec.TimestampMs)
}
