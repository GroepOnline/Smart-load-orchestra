package ilbsim

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"math/rand/v2"

	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
)

// Simulation schedule constants matching the 600-step deterministic scenario.
const (
	SeedCount   = 10
	Steps       = 600
	StepMs      = 50
	DegradeFrom = 200
	DegradeTill = 400
	RecoverTill = 600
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
	Seeds []SeedResult
}

type simSystem struct {
	sys   ilb.SystemInput
	latMs float64
	errP  float64
	ends  []int64
	saved bool
	sLat  float64
	sErr  float64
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
	return rand.New(rand.NewChaCha8(key))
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

func simFleet() map[string][]*simSystem {
	mk := func(id, pool string, tier int, lat, err float64, conc int64) *simSystem {
		return &simSystem{
			sys: ilb.SystemInput{
				ID:                 id,
				PoolID:             pool,
				Tier:               tier,
				Status:             ilb.StatusOnline,
				Resources:          ilb.Resources{CPUMillis: 8000, MemoryBytes: 16 << 30, DiskBytes: 200 << 30},
				MaxConcurrency:     conc,
				SupportedIsolation: []string{"container", "vm"},
				HandoffModes:       []string{ilb.HandoffJITEphemeral, ilb.HandoffExternalCI, ilb.HandoffBurst, ilb.HandoffCD},
				Capabilities:       []string{"docker"},
				PSI:                ilb.PSI{CPUAvg10: 30_000_000, MemoryAvg10: 40_000_000, IOAvg10: 10_000_000},
			},
			latMs: lat,
			errP:  err,
		}
	}
	return map[string][]*simSystem{
		"polp_h": {
			mk("sys_h1", "polp_h", 1, 45, 0.010, 4),
			mk("sys_h2", "polp_h", 1, 55, 0.015, 4),
			mk("sys_h3", "polp_h", 1, 60, 0.012, 4),
			mk("sys_b1", "polp_h", 2, 85, 0.020, 2),
		},
		"polp_d": {
			mk("sys_d1", "polp_d", 1, 50, 0.020, 4),
			mk("sys_d2", "polp_d", 1, 60, 0.020, 4),
		},
	}
}

func simPools() map[string]ilb.PoolInput {
	return map[string]ilb.PoolInput{
		"polp_h": {ID: "polp_h", Tiers: []ilb.PoolTier{
			{Tier: 1, Placement: ilb.PlacementSpread},
			{Tier: 2, Placement: ilb.PlacementBinpack},
		}},
		"polp_d": {ID: "polp_d", Tiers: []ilb.PoolTier{
			{Tier: 1, Placement: ilb.PlacementSpread},
		}},
	}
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

func allSystems(fleet map[string][]*simSystem) []*simSystem {
	var out []*simSystem
	for _, pool := range []string{"polp_h", "polp_d"} {
		out = append(out, fleet[pool]...)
	}
	return out
}

func appendDigestRecord(stream []byte, tag byte, step int64, poolID, sysID string, scoreMicro int64, candidates int, escalated bool) []byte {
	stream = binary.LittleEndian.AppendUint64(stream, uint64(tag))
	stream = binary.LittleEndian.AppendUint64(stream, uint64(step))
	stream = binary.LittleEndian.AppendUint16(stream, uint16(len(poolID)))
	stream = append(stream, poolID...)
	stream = binary.LittleEndian.AppendUint16(stream, uint16(len(sysID)))
	stream = append(stream, sysID...)
	stream = binary.LittleEndian.AppendUint64(stream, uint64(scoreMicro))
	stream = binary.LittleEndian.AppendUint64(stream, uint64(candidates))
	if escalated {
		return append(stream, 1)
	}
	return append(stream, 0)
}

func applyEnvironment(fleet map[string][]*simSystem, systems []*simSystem, rng *rand.Rand, step, now int64) {
	d2 := fleet["polp_d"][1]
	if step == DegradeFrom && !d2.saved {
		d2.saved, d2.sLat, d2.sErr = true, d2.latMs, d2.errP
		d2.latMs, d2.errP = 340, 0.30
	}
	if step == DegradeTill && d2.saved {
		d2.latMs, d2.errP = d2.sLat, d2.sErr
	}
	for _, s := range systems {
		s.sys.Status = ilb.StatusOnline
		delta := rng.Int64N(4_000_000) - 2_000_000
		s.sys.PSI.CPUAvg10 = clampInt64(s.sys.PSI.CPUAvg10+delta, 5_000_000, 70_000_000)
		s.sys.PSI.MemoryAvg10 = s.sys.PSI.CPUAvg10 + 10_000_000
		s.sys.PSI.IOAvg10 = s.sys.PSI.CPUAvg10 / 3
		s.sys.PSI.AsOfMs = now
	}
	applyOutageWindows(fleet, systems, d2, step)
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

func applyOutageWindows(fleet map[string][]*simSystem, systems []*simSystem, d2 *simSystem, step int64) {
	if step >= 150 && step < 160 {
		fleet["polp_h"][0].sys.PSI.CPUAvg10 = 95_000_000
	}
	if step >= 300 && step < 305 {
		fleet["polp_d"][0].sys.PSI.MemoryAvg10 = 95_000_000
	}
	if step >= 500 && step < 510 {
		for _, s := range fleet["polp_h"][:3] {
			s.sys.Status = "draining"
		}
	}
	if step >= 555 && step < 558 {
		for _, s := range systems {
			s.sys.Status = "draining"
		}
	}
	if step >= 250 && step < 260 {
		d2.sys.Status = "draining"
	}
}

func reapAndDecay(systems []*simSystem, step, disc int64) {
	for _, s := range systems {
		keep := s.ends[:0]
		for _, end := range s.ends {
			if end > step {
				keep = append(keep, end)
			}
		}
		s.ends = keep
		s.sys.InFlight = int64(len(s.ends))
		s.sys.Learn.AssignmentsMicro = ilb.DecayCounts(s.sys.Learn.AssignmentsMicro, disc)
	}
}

func buildStepJob(fleet map[string][]*simSystem, rng *rand.Rand, step int64) (string, ilb.JobInput) {
	poolID := "polp_h"
	if step%2 == 1 {
		poolID = "polp_d"
	}
	job := ilb.JobInput{
		ID:                fmt.Sprintf("job_s%d", step),
		PoolID:            poolID,
		SourceClass:       "webhook",
		HandoffMode:       ilb.HandoffJITEphemeral,
		RequiredIsolation: "container",
		Resources: ilb.Resources{
			CPUMillis:   1000 + rng.Int64N(3)*1000,
			MemoryBytes: (1 + rng.Int64N(2)) << 30,
		},
		BudgetRef:      []string{"bud_x", "bud_y", ""}[step%3],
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
		for _, s := range fleet[poolID] {
			s.sys.BurstStartsRecent = rng.Int64N(120)
		}
	}
	return poolID, job
}

func findSystem(systems []*simSystem, id string) *simSystem {
	for _, s := range systems {
		if s.sys.ID == id {
			return s
		}
	}
	return nil
}

func exceedsPSILimits(psi ilb.PSI, limits ilb.PSILimits) bool {
	return (limits.CPUAvg10 > 0 && psi.CPUAvg10 > limits.CPUAvg10) ||
		(limits.MemoryAvg10 > 0 && psi.MemoryAvg10 > limits.MemoryAvg10) ||
		(limits.IOAvg10 > 0 && psi.IOAvg10 > limits.IOAvg10)
}

func recordOutcome(
	chosen *simSystem,
	stats *Stats,
	limits, safetyLimits ilb.PSILimits,
	rng *rand.Rand,
	step, now, gamma, peakGamma int64,
) {
	if chosen.sys.Status != ilb.StatusOnline {
		stats.OfflineAssigns++
	}
	if exceedsPSILimits(chosen.sys.PSI, limits) || exceedsPSILimits(chosen.sys.PSI, safetyLimits) {
		stats.PSIAssigns++
	}
	lat := mul(chosen.latMs, 0.9+mul(0.2, rng.Float64()))
	latMs := int64(lat)
	failed := rng.Float64() < chosen.errP
	cost := int64(lat * 10_000)
	chosen.sys.Learn = ilb.UpdateOnAssign(chosen.sys.Learn)
	chosen.sys.Learn = ilb.UpdateOnOutcome(chosen.sys.Learn, latMs, cost, failed, gamma, peakGamma, now)
	dur := latMs/StepMs + 1
	chosen.ends = append(chosen.ends, step+dur)
	phase := Phase(int(step))
	if stats.Assigns[phase] == nil {
		stats.Assigns[phase] = map[string]int{}
	}
	stats.Assigns[phase][chosen.sys.ID]++
}

// RunSeed executes the 600-step deterministic simulator for one ChaCha8 seed
// and policy, returning its SHA-256 decision stream digest and statistics.
func RunSeed(seed byte, policy ilb.PolicyConfig) (SeedResult, error) {
	sched, err := ilb.NewScheduler(policy)
	if err != nil {
		return SeedResult{}, fmt.Errorf("create scheduler: %w", err)
	}
	rng := chacha(seed)
	fleet := simFleet()
	pools := simPools()
	pol := sched.Policy()
	gamma := ilb.Quantize(pol.EWMADecay)
	peakGamma := ilb.Quantize(pol.PeakDecay)
	disc := ilb.Quantize(pol.DiscountGamma)
	limits := pol.PSILimits
	safetyLimits := DefaultPolicy().PSILimits
	stats := Stats{Assigns: map[string]map[string]int{}}
	var stream []byte

	for step := int64(0); step < Steps; step++ {
		now := step * StepMs
		systems := allSystems(fleet)
		applyEnvironment(fleet, systems, rng, step, now)
		reapAndDecay(systems, step, disc)
		poolID, job := buildStepJob(fleet, rng, step)

		inputs := make([]ilb.SystemInput, 0, len(systems))
		for _, s := range systems {
			inputs = append(inputs, s.sys)
		}
		dec, schedErr := sched.Schedule(ilb.ScheduleInput{
			Job:     job,
			Rule:    ilb.RuleInput{AllowedIsolation: []string{"container", "vm"}},
			Pool:    pools[poolID],
			Systems: inputs,
			NowMs:   now,
		})
		if schedErr != nil {
			if ae, ok := schedErr.(*ilb.AdmissionError); ok {
				stats.Admissions++
				stream = appendDigestRecord(stream, 1, step, poolID, "!admission:"+ae.Reasons[0], 0, len(dec.Trace.Candidates), false)
			} else {
				stats.DeadSelectors++
				stream = appendDigestRecord(stream, 2, step, poolID, "!dead", 0, len(dec.Trace.Candidates), false)
			}
			continue
		}

		stats.Decisions++
		if dec.Trace.TierEscalation {
			stats.Escalations++
		}
		chosen := findSystem(systems, dec.Chosen.SystemID)
		if chosen == nil {
			return SeedResult{}, fmt.Errorf("scheduler returned foreign system %q at step %d", dec.Chosen.SystemID, step)
		}
		recordOutcome(chosen, &stats, limits, safetyLimits, rng, step, now, gamma, peakGamma)
		stream = appendDigestRecord(stream, 0, step, poolID, chosen.sys.ID, dec.Chosen.ScoreMicro, len(dec.Trace.Candidates), dec.Trace.TierEscalation)
	}
	sum := sha256.Sum256(stream)
	return SeedResult{
		Seed:   seed,
		Digest: hex.EncodeToString(sum[:]),
		Stats:  stats,
	}, nil
}

// RunAll executes all 10 deterministic seeds (0..9) for the given policy.
func RunAll(policy ilb.PolicyConfig) (SuiteResult, error) {
	seeds := make([]SeedResult, 0, SeedCount)
	for seed := byte(0); seed < SeedCount; seed++ {
		res, err := RunSeed(seed, policy)
		if err != nil {
			return SuiteResult{}, fmt.Errorf("seed %d: %w", seed, err)
		}
		seeds = append(seeds, res)
	}
	return SuiteResult{Seeds: seeds}, nil
}
