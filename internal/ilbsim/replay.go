package ilbsim

import (
	"bufio"
	"cmp"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
)

// ReplaySchemaVersion identifies the deterministic JSONL replay bundle format.
const ReplaySchemaVersion = "1.0"

// Replay record type discriminators.
const (
	ReplayTypeFleetSnapshot  = "fleet_snapshot"
	ReplayTypePSIObservation = "psi_observation"
	ReplayTypeJobArrival     = "job_arrival"
	ReplayTypeOutcome        = "outcome"
)

// ReplayRecord is one versioned JSONL line in an anonymized telemetry replay bundle.
type ReplayRecord struct {
	SchemaVersion string               `json:"schema_version"`
	Type          string               `json:"type"`
	Step          int64                `json:"step"`
	TimestampMs   int64                `json:"timestamp_ms"`
	Fleet         *ReplayFleetSnapshot `json:"fleet,omitempty"`
	PSI           *ReplayPSIObservation `json:"psi,omitempty"`
	Job           *ReplayJobArrival    `json:"job,omitempty"`
	Outcome       *ReplayOutcome       `json:"outcome,omitempty"`
}

// ReplayFleetSnapshot captures anonymized pool and system definitions at a step.
type ReplayFleetSnapshot struct {
	Pools   []ilb.PoolInput   `json:"pools"`
	Systems []ilb.SystemInput `json:"systems"`
}

// ReplayPSIObservation updates one system's pressure-stall reading and status.
type ReplayPSIObservation struct {
	SystemID string  `json:"system_id"`
	Status   string  `json:"status,omitempty"`
	PSI      ilb.PSI `json:"psi"`
}

// ReplayJobArrival represents one anonymized job dispatch arrival and its rule constraints.
type ReplayJobArrival struct {
	Job  ilb.JobInput  `json:"job"`
	Rule ilb.RuleInput `json:"rule"`
}

// ReplayOutcome captures observed execution latency, cost, and failure status for a job/system.
type ReplayOutcome struct {
	JobID     string `json:"job_id"`
	SystemID  string `json:"system_id"`
	LatencyMs int64  `json:"latency_ms"`
	CostMicro int64  `json:"cost_micro"`
	Failed    bool   `json:"failed"`
}

// ReplayBundle holds a validated, deterministically ordered set of replay records.
type ReplayBundle struct {
	Name    string
	Records []ReplayRecord
}

// ReplayResult holds the deterministic digest, statistics, and violations from
// replaying a production telemetry bundle against a candidate ILB policy.
type ReplayResult struct {
	Name       string   `json:"name"`
	Digest     string   `json:"digest"`
	Steps      int      `json:"steps"`
	Stats      Stats    `json:"stats"`
	Violations []string `json:"violations,omitempty"`
}

// LoadReplayBundleFile reads and validates a JSONL replay bundle from disk.
func LoadReplayBundleFile(path string) (ReplayBundle, error) {
	f, err := os.Open(path)
	if err != nil {
		return ReplayBundle{}, fmt.Errorf("open replay bundle %s: %w", path, err)
	}
	defer func() { _ = f.Close() }()
	bundle, err := LoadReplayBundle(f)
	if err != nil {
		return ReplayBundle{}, fmt.Errorf("load replay bundle %s: %w", path, err)
	}
	bundle.Name = path
	return bundle, nil
}

// LoadReplayBundle decodes and validates a JSONL replay bundle stream.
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
			return ReplayBundle{}, fmt.Errorf("line %d: decode replay record: %w", lineNum, err)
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
	return ReplayBundle{Name: "replay", Records: records}, nil
}

func validateReplayRecord(rec ReplayRecord, lineNum int) error {
	if rec.SchemaVersion != ReplaySchemaVersion {
		return fmt.Errorf("line %d: unsupported schema_version %q", lineNum, rec.SchemaVersion)
	}
	switch rec.Type {
	case ReplayTypeFleetSnapshot:
		if rec.Fleet == nil || len(rec.Fleet.Pools) == 0 || len(rec.Fleet.Systems) == 0 {
			return fmt.Errorf("line %d: fleet_snapshot requires non-empty pools and systems", lineNum)
		}
	case ReplayTypePSIObservation:
		if rec.PSI == nil || rec.PSI.SystemID == "" {
			return fmt.Errorf("line %d: psi_observation requires system_id", lineNum)
		}
	case ReplayTypeJobArrival:
		if rec.Job == nil || rec.Job.Job.ID == "" || rec.Job.Job.PoolID == "" {
			return fmt.Errorf("line %d: job_arrival requires job.id and job.pool_id", lineNum)
		}
	case ReplayTypeOutcome:
		if rec.Outcome == nil || rec.Outcome.SystemID == "" {
			return fmt.Errorf("line %d: outcome requires system_id", lineNum)
		}
	default:
		return fmt.Errorf("line %d: unknown replay record type %q", lineNum, rec.Type)
	}
	return nil
}

type replayOutcomeKey struct {
	jobID    string
	systemID string
}

type replaySysProfile struct {
	totalLatMs int64
	totalCost  int64
	failures   int64
	count      int64
}

func indexReplayOutcomes(records []ReplayRecord) (map[replayOutcomeKey]ReplayOutcome, map[string]replaySysProfile) {
	byPair := make(map[replayOutcomeKey]ReplayOutcome)
	bySys := make(map[string]replaySysProfile)
	for _, rec := range records {
		if rec.Type != ReplayTypeOutcome || rec.Outcome == nil {
			continue
		}
		o := *rec.Outcome
		if o.JobID != "" {
			byPair[replayOutcomeKey{jobID: o.JobID, systemID: o.SystemID}] = o
		}
		p := bySys[o.SystemID]
		p.totalLatMs += max(o.LatencyMs, 0)
		p.totalCost += max(o.CostMicro, 0)
		if o.Failed {
			p.failures++
		}
		p.count++
		bySys[o.SystemID] = p
	}
	return byPair, bySys
}

type replayEnv struct {
	pools       map[string]ilb.PoolInput
	systems     []ilb.SystemInput
	sysIdx      map[string]int
	byPair      map[replayOutcomeKey]ReplayOutcome
	bySys       map[string]replaySysProfile
	gamma       int64
	peakGamma   int64
	disc        int64
	limits      ilb.PSILimits
	safetyLimit ilb.PSILimits
}

func (e *replayEnv) applyFleet(snap *ReplayFleetSnapshot) {
	e.pools = make(map[string]ilb.PoolInput, len(snap.Pools))
	for _, p := range snap.Pools {
		e.pools[p.ID] = p
	}
	e.systems = make([]ilb.SystemInput, len(snap.Systems))
	copy(e.systems, snap.Systems)
	slices.SortFunc(e.systems, func(a, b ilb.SystemInput) int {
		return cmp.Compare(a.ID, b.ID)
	})
	e.sysIdx = make(map[string]int, len(e.systems))
	for i := range e.systems {
		e.sysIdx[e.systems[i].ID] = i
	}
}

func (e *replayEnv) applyPSI(obs *ReplayPSIObservation, tsMs int64) {
	idx, ok := e.sysIdx[obs.SystemID]
	if !ok {
		return
	}
	e.systems[idx].PSI = obs.PSI
	if e.systems[idx].PSI.AsOfMs == 0 {
		e.systems[idx].PSI.AsOfMs = tsMs
	}
	if obs.Status != "" {
		e.systems[idx].Status = obs.Status
	}
}

func (e *replayEnv) decayAssignments() {
	for i := range e.systems {
		e.systems[i].Learn.AssignmentsMicro = ilb.DecayCounts(e.systems[i].Learn.AssignmentsMicro, e.disc)
	}
}

func (e *replayEnv) resolveOutcome(jobID, sysID string, step int64) (latMs, costMicro int64, failed bool) {
	if o, ok := e.byPair[replayOutcomeKey{jobID: jobID, systemID: sysID}]; ok {
		return max(o.LatencyMs, 1), max(o.CostMicro, 0), o.Failed
	}
	if prof, ok := e.bySys[sysID]; ok && prof.count > 0 {
		meanLat := max(prof.totalLatMs/prof.count, 1)
		meanCost := prof.totalCost / prof.count
		failRate := float64(prof.failures) / float64(prof.count)
		// Deterministic pseudo-failure check using FMA-safe rounding.
		slot := mul(float64((step%100)+1), 0.01)
		return meanLat, meanCost, failRate > 0 && slot <= failRate
	}
	return 50, 500_000, false
}

// RunReplay deterministically replays a production telemetry bundle against
// policy, returning a cross-architecture SHA-256 decision digest, outcome
// statistics, and any safety invariant violations.
func RunReplay(bundle ReplayBundle, policy ilb.PolicyConfig) (ReplayResult, error) {
	if len(bundle.Records) == 0 {
		return ReplayResult{}, fmt.Errorf("replay bundle is empty")
	}
	sched, err := ilb.NewScheduler(policy)
	if err != nil {
		return ReplayResult{}, fmt.Errorf("create replay scheduler: %w", err)
	}
	pol := sched.Policy()
	byPair, bySys := indexReplayOutcomes(bundle.Records)
	env := &replayEnv{
		pools:       make(map[string]ilb.PoolInput),
		sysIdx:      make(map[string]int),
		byPair:      byPair,
		bySys:       bySys,
		gamma:       ilb.Quantize(pol.EWMADecay),
		peakGamma:   ilb.Quantize(pol.PeakDecay),
		disc:        ilb.Quantize(pol.DiscountGamma),
		limits:      pol.PSILimits,
		safetyLimit: simSafetyLimits,
	}
	stats := Stats{
		Assigns: map[string]map[string]int{
			"replay": make(map[string]int),
		},
	}
	hasher := sha256.New()
	recBuf := make([]byte, 0, 128)
	var violations []string
	arrivals := 0

	for _, rec := range bundle.Records {
		switch rec.Type {
		case ReplayTypeFleetSnapshot:
			env.applyFleet(rec.Fleet)
		case ReplayTypePSIObservation:
			env.applyPSI(rec.PSI, rec.TimestampMs)
		case ReplayTypeJobArrival:
			arrivals++
			env.decayAssignments()
			recBuf, violations = replayJobStep(sched, env, rec, &stats, hasher, recBuf, violations)
		case ReplayTypeOutcome:
			// Outcomes are indexed ahead of time and applied on scheduled assignments.
		}
	}

	stats.Outcomes.finalize()
	if stats.OfflineAssigns > 0 {
		violations = append(violations, fmt.Sprintf("replay offline_assigns=%d > 0", stats.OfflineAssigns))
	}
	if stats.PSIAssigns > 0 {
		violations = append(violations, fmt.Sprintf("replay psi_assigns=%d > 0", stats.PSIAssigns))
	}
	if arrivals == 0 {
		violations = append(violations, "replay bundle contained zero job_arrival records")
	}
	var sum [sha256.Size]byte
	hasher.Sum(sum[:0])
	name := bundle.Name
	if name == "" {
		name = "replay"
	}
	return ReplayResult{
		Name:       name,
		Digest:     hex.EncodeToString(sum[:]),
		Steps:      arrivals,
		Stats:      stats,
		Violations: violations,
	}, nil
}

func replayJobStep(
	sched ilb.Scheduler,
	env *replayEnv,
	rec ReplayRecord,
	stats *Stats,
	hasher io.Writer,
	recBuf []byte,
	violations []string,
) ([]byte, []string) {
	pool, ok := env.pools[rec.Job.Job.PoolID]
	if !ok {
		pool = ilb.PoolInput{
			ID:    rec.Job.Job.PoolID,
			Tiers: []ilb.PoolTier{{Tier: 1, Placement: ilb.PlacementSpread}},
		}
	}
	dec, schedErr := sched.Schedule(ilb.ScheduleInput{
		Job:     rec.Job.Job,
		Rule:    rec.Job.Rule,
		Pool:    pool,
		Systems: env.systems,
		NowMs:   rec.TimestampMs,
	})
	if schedErr != nil {
		if ae, ok := schedErr.(*ilb.AdmissionError); ok {
			stats.Admissions++
			reason := "admission"
			if len(ae.Reasons) > 0 {
				reason = ae.Reasons[0]
			}
			recBuf = appendDigestRecord(recBuf[:0], 1, rec.Step, pool.ID, "!admission:", reason, 0, len(dec.Trace.Candidates), false)
		} else {
			stats.DeadSelectors++
			recBuf = appendDigestRecord(recBuf[:0], 2, rec.Step, pool.ID, "", "!dead", 0, len(dec.Trace.Candidates), false)
		}
		_, _ = hasher.Write(recBuf)
		return recBuf, violations
	}

	stats.Decisions++
	if dec.Trace.TierEscalation {
		stats.Escalations++
	}
	idx, ok := env.sysIdx[dec.Chosen.SystemID]
	if !ok {
		violations = append(violations, fmt.Sprintf("step %d: foreign system %q", rec.Step, dec.Chosen.SystemID))
		return recBuf, violations
	}
	sys := &env.systems[idx]
	if sys.Status != ilb.StatusOnline {
		stats.OfflineAssigns++
	}
	if exceedsPSILimits(sys.PSI, env.limits) || exceedsPSILimits(sys.PSI, env.safetyLimit) {
		stats.PSIAssigns++
	}
	latMs, costMicro, failed := env.resolveOutcome(rec.Job.Job.ID, sys.ID, rec.Step)
	stats.Outcomes.record(latMs, costMicro, failed)
	sys.Learn = ilb.UpdateOnAssign(sys.Learn)
	sys.Learn = ilb.UpdateOnOutcome(sys.Learn, latMs, costMicro, failed, env.gamma, env.peakGamma, rec.TimestampMs)
	stats.Assigns["replay"][sys.ID]++

	recBuf = appendDigestRecord(recBuf[:0], 0, rec.Step, pool.ID, "", sys.ID, dec.Chosen.ScoreMicro, len(dec.Trace.Candidates), dec.Trace.TierEscalation)
	recBuf = binary.LittleEndian.AppendUint64(recBuf, uint64(latMs))
	_, _ = hasher.Write(recBuf)
	return recBuf, violations
}
