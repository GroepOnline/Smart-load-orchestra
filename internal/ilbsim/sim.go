package ilbsim

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"math/rand/v2"
	"strconv"
	"sync"

	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
)

// Simulation schedule constants matching the 600-step deterministic scenario.
const (
	SeedCount    = 10
	Steps        = 600
	StepMs       = 50
	StartEpochMs = 100_000
	DegradeFrom  = 200
	DegradeTill  = 400
	RecoverTill  = 600
)

// GoldenDigests pins the SHA-256 of each seed's full decision stream for
// DefaultPolicy(). The gate is cross-architecture: native amd64 and arm64
// must reproduce these exact digests bit-for-bit.
var GoldenDigests = [SeedCount]string{
	"5bd74c4c760d641f0c92fd8d806aa05a0451a57f7897e7cb921800428580571f",
	"ac61c53f9b5e60bcd3bf1008cbe6c0a431dc262649ebf1aa14c9bf4e1fb1a110",
	"9358eb220b0585439379fa0e8112c38a96a0220345d12b69c74c531b3d49d295",
	"f532a3167db427419627ae5430d6fb80f9f70084c704fccc75acea73cbc2f92e",
	"7da9f781d8ac549a91441ec3c06d4c9e054a2aa393c175505c53d031044531e5",
	"3a08cfe0727854d13c336b85d77b3c795b60393467e56ff8a5b2f77e77838275",
	"bcf2016a2a19e00f289ffe84d23da9fcd1dd2191aa729058dfa2e58110df4ad5",
	"69b148895afda7f506e164cd43999d675fdb13f6e1188ad6fe0496d1dbedd03f",
	"63d908984127729aaf82035ed20caea6c89b6c0e34c126db0c0f63ddb95251be",
	"a3f5cf081893d68ac2d3a9a530596dac1d6e90bd004fa02beb3ca197d93c3c91",
}

// Stats captures decision, admission, safety, and per-phase assignment counts
// for a single simulation seed.
type Stats struct {
	Assigns        map[string]map[string]int
	DeadSelectors  int
	Admissions     int
	Escalations    int
	OfflineAssigns int
	PSIAssigns     int
	Decisions      int
	Outcomes       OutcomeTelemetry
}

// SafetyViolations returns the total number of offline and PSI safety breaches.
func (s Stats) SafetyViolations() int {
	return s.OfflineAssigns + s.PSIAssigns
}

// DegradedRatio returns the fraction of degraded-phase pool_d assignments
// routed to the degraded system sys_d2.
func (s Stats) DegradedRatio() float64 {
	degraded := s.Assigns["degraded"]
	if degraded == nil {
		return 0
	}
	d1 := degraded["sys_d1"]
	d2 := degraded["sys_d2"]
	total := d1 + d2
	if total == 0 {
		return 0
	}
	return float64(d2) / float64(total)
}

// RecoveryReentries returns how many times sys_d2 was scheduled after healing.
func (s Stats) RecoveryReentries() int {
	recovered := s.Assigns["recovered"]
	if recovered == nil {
		return 0
	}
	return recovered["sys_d2"]
}

// SeedResult holds the deterministic digest and statistics for one seed.
type SeedResult struct {
	Seed   byte
	Digest string
	Stats  Stats
}

// SuiteResult holds the ordered results across all 10 deterministic seeds.
type SuiteResult struct {
	Seeds              []SeedResult
	pooledP95LatencyMs int64
	hasPooledP95       bool
}

const (
	simSystemCount = 6
	simPoolHCount  = 4
	simSysH1Idx    = 0
	simSysD1Idx    = 4
	simSysD2Idx    = 5
)

var (
	simSupportedIsolation = []string{"container", "vm"}
	simHandoffModes       = []string{ilb.HandoffJITEphemeral, ilb.HandoffExternalCI, ilb.HandoffBurst, ilb.HandoffCD}
	simCapabilities       = []string{"docker"}
	simRule               = ilb.RuleInput{AllowedIsolation: simSupportedIsolation}
	simBudgetRefs         = [3]string{"bud_x", "bud_y", ""}
	simPoolH              = ilb.PoolInput{
		ID: "polp_h",
		Tiers: []ilb.PoolTier{
			{Tier: 1, Placement: ilb.PlacementSpread},
			{Tier: 2, Placement: ilb.PlacementBinpack},
		},
	}
	simPoolD = ilb.PoolInput{
		ID: "polp_d",
		Tiers: []ilb.PoolTier{
			{Tier: 1, Placement: ilb.PlacementSpread},
		},
	}
	simSafetyLimits = DefaultPolicy().PSILimits
	simStepJobIDs   [Steps]string
)

func init() {
	for i := range simStepJobIDs {
		simStepJobIDs[i] = "job_s" + strconv.Itoa(i)
	}
}

type simMeta struct {
	latMs   float64
	errP    float64
	ends    []int64
	endsBuf [8]int64
	saved   bool
	sLat    float64
	sErr    float64
}

type simState struct {
	inputs [simSystemCount]ilb.SystemInput
	meta   [simSystemCount]simMeta
}

// mul forces rounding of a*b before callers can add it to anything, blocking
// fused-multiply-add (FMA) divergence between amd64 and arm64.
func mul(a, b float64) float64 {
	return float64(a * b)
}

func chacha(seed byte) *rand.Rand {
	var key [32]byte
	key[0] = seed
	key[31] = 0xa3
	return rand.New(rand.NewChaCha8(key)) //nolint:gosec // deterministic non-cryptographic simulation PRNG
}

// DefaultPolicy returns the standard simulation PolicyConfig used by the
// 10-seed golden digest suite.
func DefaultPolicy() ilb.PolicyConfig {
	return ilb.PolicyConfig{
		EWMADecay:     0.85,
		PeakDecay:     0.95,
		UCB1Mu:        0.7,
		DiscountGamma: 0.97,
		Weights: ilb.Weights{
			Fit: 0.5, Load: 1, Pressure: 1.5, Latency: 2, Health: 1, Cost: 0.5,
		},
		PSILimits:               ilb.PSILimits{CPUAvg10: 80_000_000, MemoryAvg10: 85_000_000, IOAvg10: 90_000_000},
		MaxErrorStreak:          3,
		ErrorStreakCooldownMs:   3_000,
		LatencySaturationMs:     500,
		CostSaturationUnits:     1000,
		FitSaturation:           2,
		TierHysteresis:          0.05,
		TopKPerBudget:           2,
		MaxBurstStartsPerMinute: 60,
		SourceClassCaps:         map[string]int64{"cron": 4},
		MinEstimatedUnits:       1,
	}
}

func initSimState(st *simState) {
	set := func(idx int, id, pool string, tier int, lat, err float64, conc int64) {
		st.inputs[idx] = ilb.SystemInput{
			ID:                 id,
			PoolID:             pool,
			Tier:               tier,
			Status:             ilb.StatusOnline,
			Resources:          ilb.Resources{CPUMillis: 8000, MemoryBytes: 16 << 30, DiskBytes: 200 << 30},
			MaxConcurrency:     conc,
			SupportedIsolation: simSupportedIsolation,
			HandoffModes:       simHandoffModes,
			Capabilities:       simCapabilities,
			PSI:                ilb.PSI{CPUAvg10: 30_000_000, MemoryAvg10: 40_000_000, IOAvg10: 10_000_000},
		}
		m := &st.meta[idx]
		m.latMs = lat
		m.errP = err
		m.ends = m.endsBuf[:0]
	}
	set(0, "sys_h1", "polp_h", 1, 45, 0.010, 4)
	set(1, "sys_h2", "polp_h", 1, 55, 0.015, 4)
	set(2, "sys_h3", "polp_h", 1, 60, 0.012, 4)
	set(3, "sys_b1", "polp_h", 2, 85, 0.020, 2)
	set(4, "sys_d1", "polp_d", 1, 50, 0.020, 4)
	set(5, "sys_d2", "polp_d", 1, 60, 0.020, 4)
}

// Phase maps a simulation step index to its scenario phase name.
func Phase(step int) string {
	switch {
	case step < DegradeFrom:
		return "warmup"
	case step < DegradeTill:
		return "degraded"
	default:
		return "recovered"
	}
}

func appendDigestRecord(buf []byte, tag byte, step int64, poolID, idPrefix, sysID string, scoreMicro int64, candidates int, escalated bool) []byte {
	buf = binary.LittleEndian.AppendUint64(buf, uint64(tag))
	buf = binary.LittleEndian.AppendUint64(buf, uint64(step))        //nolint:gosec // bounded simulation digest encoding
	buf = binary.LittleEndian.AppendUint16(buf, uint16(len(poolID))) //nolint:gosec // bounded simulation digest encoding
	buf = append(buf, poolID...)
	buf = binary.LittleEndian.AppendUint16(buf, uint16(len(idPrefix)+len(sysID))) //nolint:gosec // bounded simulation digest encoding
	buf = append(buf, idPrefix...)
	buf = append(buf, sysID...)
	buf = binary.LittleEndian.AppendUint64(buf, uint64(scoreMicro)) //nolint:gosec // bounded simulation digest encoding
	buf = binary.LittleEndian.AppendUint64(buf, uint64(candidates)) //nolint:gosec // bounded simulation digest encoding
	if escalated {
		return append(buf, 1)
	}
	return append(buf, 0)
}

func applyEnvironment(st *simState, rng *rand.Rand, step, now int64) {
	d2 := &st.meta[simSysD2Idx]
	if step == DegradeFrom && !d2.saved {
		d2.saved, d2.sLat, d2.sErr = true, d2.latMs, d2.errP
		d2.latMs, d2.errP = 340, 0.30
	}
	if step == DegradeTill && d2.saved {
		d2.latMs, d2.errP = d2.sLat, d2.sErr
	}
	for i := range st.inputs {
		sys := &st.inputs[i]
		sys.Status = ilb.StatusOnline
		delta := rng.Int64N(4_000_000) - 2_000_000
		sys.PSI.CPUAvg10 = clampInt64(sys.PSI.CPUAvg10+delta, 5_000_000, 70_000_000)
		sys.PSI.MemoryAvg10 = sys.PSI.CPUAvg10 + 10_000_000
		sys.PSI.IOAvg10 = sys.PSI.CPUAvg10 / 3
		sys.PSI.AsOfMs = now
	}
	applyOutageWindows(st, step)
}

func clampInt64(v, lo, hi int64) int64 {
	if v < lo {
		return lo
	}
	if v > hi {
		return hi
	}
	return v
}

func applyOutageWindows(st *simState, step int64) {
	if step >= 150 && step < 160 {
		st.inputs[simSysH1Idx].PSI.CPUAvg10 = 95_000_000
	}
	if step >= 300 && step < 305 {
		st.inputs[simSysD1Idx].PSI.MemoryAvg10 = 95_000_000
	}
	if step >= 500 && step < 510 {
		for i := range 3 {
			st.inputs[i].Status = "draining"
		}
	}
	if step >= 555 && step < 558 {
		for i := range st.inputs {
			st.inputs[i].Status = "draining"
		}
	}
	if step >= 250 && step < 260 {
		st.inputs[simSysD2Idx].Status = "draining"
	}
}

func reapAndDecay(st *simState, step, disc int64) {
	for i := range st.inputs {
		m := &st.meta[i]
		keep := m.ends[:0]
		for _, end := range m.ends {
			if end > step {
				keep = append(keep, end)
			}
		}
		m.ends = keep
		st.inputs[i].InFlight = int64(len(keep))
		st.inputs[i].Learn.AssignmentsMicro = ilb.DecayCounts(st.inputs[i].Learn.AssignmentsMicro, disc)
	}
}

func buildStepJob(st *simState, rng *rand.Rand, step int64) (ilb.PoolInput, ilb.JobInput) {
	pool := simPoolH
	poolStart, poolEnd := 0, simPoolHCount
	if step%2 == 1 {
		pool = simPoolD
		poolStart, poolEnd = simPoolHCount, simSystemCount
	}
	job := ilb.JobInput{
		ID:                simStepJobIDs[step],
		PoolID:            pool.ID,
		SourceClass:       "webhook",
		HandoffMode:       ilb.HandoffJITEphemeral,
		RequiredIsolation: "container",
		Resources: ilb.Resources{
			CPUMillis:   1000 + rng.Int64N(3)*1000,
			MemoryBytes: (1 + rng.Int64N(2)) << 30,
		},
		BudgetRef:      simBudgetRefs[step%3],
		EstimatedUnits: 50 + rng.Int64N(350),
	}
	switch step % 17 {
	case 3:
		job.HandoffMode = ilb.HandoffExternalCI
	case 7:
		job.HandoffMode = ilb.HandoffBurst
	case 11:
		job.HandoffMode = ilb.HandoffCD
	}
	if step >= 300 && step < 340 && step%6 == 0 {
		job.SourceClass = "cron"
		job.SourceInflight = 5
	}
	if job.HandoffMode == ilb.HandoffBurst {
		for i := poolStart; i < poolEnd; i++ {
			st.inputs[i].BurstStartsRecent = rng.Int64N(120)
		}
	}
	return pool, job
}

func findSystemIndex(inputs *[simSystemCount]ilb.SystemInput, id string) int {
	for i := range inputs {
		if inputs[i].ID == id {
			return i
		}
	}
	return -1
}

func exceedsPSILimits(psi ilb.PSI, limits ilb.PSILimits) bool {
	return (limits.CPUAvg10 > 0 && psi.CPUAvg10 > limits.CPUAvg10) ||
		(limits.MemoryAvg10 > 0 && psi.MemoryAvg10 > limits.MemoryAvg10) ||
		(limits.IOAvg10 > 0 && psi.IOAvg10 > limits.IOAvg10)
}

func recordOutcome(
	sys *ilb.SystemInput,
	meta *simMeta,
	stats *Stats,
	limits, safetyLimits ilb.PSILimits,
	rng *rand.Rand,
	step, now, gamma, peakGamma int64,
) {
	if sys.Status != ilb.StatusOnline {
		stats.OfflineAssigns++
	}
	if exceedsPSILimits(sys.PSI, limits) || exceedsPSILimits(sys.PSI, safetyLimits) {
		stats.PSIAssigns++
	}
	lat := mul(meta.latMs, 0.9+mul(0.2, rng.Float64()))
	latMs := int64(lat)
	failed := rng.Float64() < meta.errP
	cost := int64(lat * 10_000)
	stats.Outcomes.record(latMs, cost, failed)
	sys.Learn = ilb.UpdateOnAssign(sys.Learn)
	sys.Learn = ilb.UpdateOnOutcome(sys.Learn, latMs, cost, failed, gamma, peakGamma, now)
	dur := latMs/StepMs + 1
	meta.ends = append(meta.ends, step+dur)
	stats.Assigns[Phase(int(step))][sys.ID]++
}

// RunSeed executes the 600-step deterministic simulator for one ChaCha8 seed
// and policy, returning its SHA-256 decision stream digest and statistics.
func RunSeed(seed byte, policy ilb.PolicyConfig) (SeedResult, error) {
	sched, err := ilb.NewScheduler(policy)
	if err != nil {
		return SeedResult{}, fmt.Errorf("create scheduler: %w", err)
	}
	res, _, err := runSeedWithScheduler(seed, sched)
	return res, err
}

func runSeedWithScheduler(seed byte, sched ilb.Scheduler) (SeedResult, []int64, error) {
	rng := chacha(seed)
	var state simState
	initSimState(&state)

	pol := sched.Policy()
	gamma := ilb.Quantize(pol.EWMADecay)
	peakGamma := ilb.Quantize(pol.PeakDecay)
	disc := ilb.Quantize(pol.DiscountGamma)
	limits := pol.PSILimits
	safetyLimits := simSafetyLimits
	stats := Stats{
		Assigns: map[string]map[string]int{
			"warmup":    make(map[string]int, simSystemCount),
			"degraded":  make(map[string]int, simSystemCount),
			"recovered": make(map[string]int, simSystemCount),
		},
	}

	hasher := sha256.New()
	recBuf := make([]byte, 0, 128)
	systems := state.inputs[:]

	for step := range int64(Steps) {
		now := StartEpochMs + step*StepMs
		applyEnvironment(&state, rng, step, now)
		reapAndDecay(&state, step, disc)
		pool, job := buildStepJob(&state, rng, step)

		dec, schedErr := sched.Schedule(ilb.ScheduleInput{
			Job:     job,
			Rule:    simRule,
			Pool:    pool,
			Systems: systems,
			NowMs:   now,
		})
		if schedErr != nil {
			if ae, ok := errors.AsType[*ilb.AdmissionError](schedErr); ok {
				stats.Admissions++
				recBuf = appendDigestRecord(recBuf[:0], 1, step, pool.ID, "!admission:", ae.Reasons[0], 0, len(dec.Trace.Candidates), false)
			} else {
				stats.DeadSelectors++
				recBuf = appendDigestRecord(recBuf[:0], 2, step, pool.ID, "", "!dead", 0, len(dec.Trace.Candidates), false)
			}
			_, _ = hasher.Write(recBuf)
			continue
		}
		stats.Decisions++
		if dec.Trace.TierEscalation {
			stats.Escalations++
		}
		idx := findSystemIndex(&state.inputs, dec.Chosen.SystemID)
		if idx < 0 {
			return SeedResult{}, nil, fmt.Errorf("scheduler returned foreign system %q at step %d", dec.Chosen.SystemID, step)
		}
		recordOutcome(&state.inputs[idx], &state.meta[idx], &stats, limits, safetyLimits, rng, step, now, gamma, peakGamma)
		recBuf = appendDigestRecord(recBuf[:0], 0, step, pool.ID, "", state.inputs[idx].ID, dec.Chosen.ScoreMicro, len(dec.Trace.Candidates), dec.Trace.TierEscalation)
		_, _ = hasher.Write(recBuf)
	}
	samples := stats.Outcomes.finalizeWithSamples()
	var sum [sha256.Size]byte
	hasher.Sum(sum[:0])
	return SeedResult{
		Seed:   seed,
		Digest: hex.EncodeToString(sum[:]),
		Stats:  stats,
	}, samples, nil
}

// RunAll executes all 10 deterministic seeds (0..9) concurrently for the given policy.
func RunAll(policy ilb.PolicyConfig) (SuiteResult, error) {
	sched, err := ilb.NewScheduler(policy)
	if err != nil {
		return SuiteResult{}, fmt.Errorf("seed 0: create scheduler: %w", err)
	}
	seeds := make([]SeedResult, SeedCount)
	seedSamples := make([][]int64, SeedCount)
	errs := make([]error, SeedCount)
	var wg sync.WaitGroup
	wg.Add(SeedCount)
	for seed := range SeedCount {
		go func(idx int) {
			defer wg.Done()
			seeds[idx], seedSamples[idx], errs[idx] = runSeedWithScheduler(byte(idx), sched) //nolint:gosec // bounded simulation digest encoding
		}(seed)
	}
	wg.Wait()
	for i, seedErr := range errs {
		if seedErr != nil {
			return SuiteResult{}, fmt.Errorf("seed %d: %w", i, seedErr)
		}
	}
	pooledP95, hasPooled := computePooledP95(seedSamples)
	return SuiteResult{Seeds: seeds, pooledP95LatencyMs: pooledP95, hasPooledP95: hasPooled}, nil
}
