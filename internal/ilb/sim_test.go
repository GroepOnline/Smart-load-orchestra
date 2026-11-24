package ilb

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"math/rand/v2"
	"testing"
)

// The simulator drives the scheduler through 600 deterministic steps on 10
// ChaCha8 seeds. It hashes every decision record and asserts bit-identical
// replays, learning convergence, and the safety invariants. Hidden "true"
// latencies and error rates are sampled only to produce outcomes — scoring
// sees nothing but the learned trackers.

const (
	simSteps       = 600
	simStepMs      = 50
	simDegradeFrom = 200
	simDegradeTill = 400
	simRecoverTill = 600
)

// goldenDigests pins the SHA-256 of each seed's full decision stream. The
// gate is cross-architecture: the same seeds must reproduce these exact
// digests on native amd64 and arm64, which is only possible when every score
// and rank is bit-identical.
//
// Regenerated after the epoch-zero outcome correction (LearnState.HasOutcome,
// state.go/scorer.go): the previous LastOutcomeMs==0 cold sentinel conflated
// "outcome applied at nowMs=0" with "tracker cold", discarding real latency
// and cost data for anything first sampled at epoch zero. Attribution (per
// seed, first diverging step): seeds 2,3,7,8,9 diverge at step 2, where a
// step-0-sampled system's inflated cold-optimistic score no longer outranks
// its pool peers; seeds 0,1,4,5,6 keep the same choice until step 6, when the
// corrected (lower, truthful) latency/cost factors of the same epoch-zero
// system change its score_micro. Sole-cause proof: reverting only
// LearnState.hasOutcome() to the old sentinel reproduces every old digest
// bit-exactly; the error_streak filter rewrite is algebraically equivalent on
// monotone clocks (unsigned elapsedBeyond ≡ old signed comparison plus a
// clock-rewind guard). Spec basis: AGENTS.md §4.1 — cold trackers score
// optimistically, warm trackers score their quantized EWMA state via the
// single-rounding detmath pipeline.
var goldenDigests = [10]string{
	"5bd74c4c760d641f0c92fd8d806aa05a0451a57f7897e7cb921800428580571f", // step 2 state / step 6 score, epoch-zero
	"ac61c53f9b5e60bcd3bf1008cbe6c0a431dc262649ebf1aa14c9bf4e1fb1a110", // step 2 state / step 6 score, epoch-zero
	"9358eb220b0585439379fa0e8112c38a96a0220345d12b69c74c531b3d49d295", // step 2 rank flip, epoch-zero
	"f532a3167db427419627ae5430d6fb80f9f70084c704fccc75acea73cbc2f92e", // step 2 rank flip, epoch-zero
	"7da9f781d8ac549a91441ec3c06d4c9e054a2aa393c175505c53d031044531e5", // step 2 state / step 6 score, epoch-zero
	"3a08cfe0727854d13c336b85d77b3c795b60393467e56ff8a5b2f77e77838275", // step 2 state / step 6 score, epoch-zero
	"bcf2016a2a19e00f289ffe84d23da9fcd1dd2191aa729058dfa2e58110df4ad5", // step 2 state / step 6 score, epoch-zero
	"69b148895afda7f506e164cd43999d675fdb13f6e1188ad6fe0496d1dbedd03f", // step 2 rank flip, epoch-zero
	"63d908984127729aaf82035ed20caea6c89b6c0e34c126db0c0f63ddb95251be", // step 2 rank flip, epoch-zero
	"a3f5cf081893d68ac2d3a9a530596dac1d6e90bd004fa02beb3ca197d93c3c91", // step 2 rank flip, epoch-zero
}

type simSystem struct {
	sys   SystemInput
	latMs float64
	errP  float64
	ends  []int64
	saved bool
	sLat  float64
	sErr  float64
}

type simStats struct {
	assigns        map[string]map[string]int // phase -> system -> count
	deadSelectors  int
	admissions     int
	escalations    int
	offlineAssigns int
	psiAssigns     int
	decisions      int
}

type simResult struct {
	digest string
	stats  simStats
}

func chacha(seed byte) *rand.Rand {
	var key [32]byte
	key[0] = seed
	key[31] = 0xa3
	return rand.New(rand.NewChaCha8(key))
}

func simPolicy() PolicyConfig {
	return PolicyConfig{
		EWMADecay:     0.85,
		PeakDecay:     0.95,
		UCB1Mu:        0.7,
		DiscountGamma: 0.97,
		Weights: Weights{
			Fit: 0.5, Load: 1, Pressure: 1.5, Latency: 2, Health: 1, Cost: 0.5,
		},
		PSILimits:               PSILimits{CPUAvg10: 80_000_000, MemoryAvg10: 85_000_000, IOAvg10: 90_000_000},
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
			sys: SystemInput{
				ID:                 id,
				PoolID:             pool,
				Tier:               tier,
				Status:             StatusOnline,
				Resources:          Resources{CPUMillis: 8000, MemoryBytes: 16 << 30, DiskBytes: 200 << 30},
				MaxConcurrency:     conc,
				SupportedIsolation: []string{"container", "vm"},
				HandoffModes:       []string{HandoffJITEphemeral, HandoffExternalCI, HandoffBurst, HandoffCD},
				Capabilities:       []string{"docker"},
				PSI:                PSI{CPUAvg10: 30_000_000, MemoryAvg10: 40_000_000, IOAvg10: 10_000_000},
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

func simPools() map[string]PoolInput {
	return map[string]PoolInput{
		"polp_h": {ID: "polp_h", Tiers: []PoolTier{
			{Tier: 1, Placement: PlacementSpread},
			{Tier: 2, Placement: PlacementBinpack},
		}},
		"polp_d": {ID: "polp_d", Tiers: []PoolTier{
			{Tier: 1, Placement: PlacementSpread},
		}},
	}
}

func simPhase(step int) string {
	switch {
	case step < simDegradeFrom:
		return "warmup"
	case step < simDegradeTill:
		return "degraded"
	default:
		return "recovered"
	}
}

func runSim(seed byte) simResult {
	rng := chacha(seed)
	fleet := simFleet()
	pools := simPools()
	sched, err := NewScheduler(simPolicy())
	if err != nil {
		panic(err)
	}
	gamma := Quantize(sched.policy.EWMADecay)
	peakGamma := Quantize(sched.policy.PeakDecay)
	disc := Quantize(sched.policy.DiscountGamma)
	limits := sched.policy.PSILimits
	stats := simStats{assigns: map[string]map[string]int{}}
	var stream []byte
	put := func(tag byte, step int64, poolID, sysID string, scoreMicro int64, candidates int, escalated bool) {
		stream = binary.LittleEndian.AppendUint64(stream, uint64(tag))
		stream = binary.LittleEndian.AppendUint64(stream, uint64(step))
		stream = binary.LittleEndian.AppendUint16(stream, uint16(len(poolID)))
		stream = append(stream, poolID...)
		stream = binary.LittleEndian.AppendUint16(stream, uint16(len(sysID)))
		stream = append(stream, sysID...)
		stream = binary.LittleEndian.AppendUint64(stream, uint64(scoreMicro))
		stream = binary.LittleEndian.AppendUint64(stream, uint64(candidates))
		if escalated {
			stream = append(stream, 1)
		} else {
			stream = append(stream, 0)
		}
	}
	all := func() []*simSystem {
		var out []*simSystem
		for _, pool := range []string{"polp_h", "polp_d"} {
			out = append(out, fleet[pool]...)
		}
		return out
	}

	for step := int64(0); step < simSteps; step++ {
		now := step * simStepMs
		// Scripted environment: degradation window, draining windows, PSI spikes.
		d2 := fleet["polp_d"][1]
		if step == simDegradeFrom && !d2.saved {
			d2.saved, d2.sLat, d2.sErr = true, d2.latMs, d2.errP
			d2.latMs, d2.errP = 340, 0.30
		}
		if step == simDegradeTill && d2.saved {
			d2.latMs, d2.errP = d2.sLat, d2.sErr
		}
		for _, s := range all() {
			s.sys.Status = StatusOnline
			// PSI random walk: +-2% per step, clamped under the limits.
			delta := rng.Int64N(4_000_000) - 2_000_000
			s.sys.PSI.CPUAvg10 += delta
			if s.sys.PSI.CPUAvg10 < 5_000_000 {
				s.sys.PSI.CPUAvg10 = 5_000_000
			}
			if s.sys.PSI.CPUAvg10 > 70_000_000 {
				s.sys.PSI.CPUAvg10 = 70_000_000
			}
			s.sys.PSI.MemoryAvg10 = s.sys.PSI.CPUAvg10 + 10_000_000
			s.sys.PSI.IOAvg10 = s.sys.PSI.CPUAvg10 / 3
			s.sys.PSI.AsOfMs = now
		}
		if step >= 150 && step < 160 {
			fleet["polp_h"][0].sys.PSI.CPUAvg10 = 95_000_000 // over the CPU limit
		}
		if step >= 300 && step < 305 {
			fleet["polp_d"][0].sys.PSI.MemoryAvg10 = 95_000_000 // over the memory limit
		}
		if step >= 500 && step < 510 {
			for _, s := range fleet["polp_h"][:3] {
				s.sys.Status = "draining"
			}
		}
		if step >= 555 && step < 558 {
			for _, s := range all() {
				s.sys.Status = "draining"
			}
		}
		if step >= 250 && step < 260 {
			d2.sys.Status = "draining"
		}
		// Reap completed attempts and discount every arm for this round.
		for _, s := range all() {
			keep := s.ends[:0]
			for _, end := range s.ends {
				if end > step {
					keep = append(keep, end)
				}
			}
			s.ends = keep
			s.sys.InFlight = int64(len(s.ends))
			s.sys.Learn.AssignmentsMicro = DecayCounts(s.sys.Learn.AssignmentsMicro, disc)
		}
		// Job arrival: alternate pools; scripted cron bursts break admission.
		poolID := "polp_h"
		if step%2 == 1 {
			poolID = "polp_d"
		}
		job := JobInput{
			ID:                fmt.Sprintf("job_s%d", step),
			PoolID:            poolID,
			SourceClass:       "webhook",
			HandoffMode:       HandoffJITEphemeral,
			RequiredIsolation: "container",
			Resources: Resources{
				CPUMillis:   1000 + rng.Int64N(3)*1000,
				MemoryBytes: (1 + rng.Int64N(2)) << 30,
			},
			BudgetRef:      []string{"bud_x", "bud_y", ""}[step%3],
			EstimatedUnits: 50 + rng.Int64N(350),
		}
		switch step % 17 {
		case 3:
			job.HandoffMode = HandoffExternalCI
		case 7:
			job.HandoffMode = HandoffBurst
		case 11:
			job.HandoffMode = HandoffCD
		}
		if step >= 300 && step < 340 && step%6 == 0 {
			job.SourceClass = "cron"
			job.SourceInflight = 5 // above the cron cap of 4
		}
		if job.HandoffMode == HandoffBurst {
			for _, s := range fleet[poolID] {
				s.sys.BurstStartsRecent = rng.Int64N(120)
			}
		}
		var systems []SystemInput
		for _, s := range all() {
			systems = append(systems, s.sys)
		}
		dec, err := sched.Schedule(ScheduleInput{
			Job:     job,
			Rule:    RuleInput{AllowedIsolation: []string{"container", "vm"}},
			Pool:    pools[poolID],
			Systems: systems,
			NowMs:   now,
		})
		switch {
		case err != nil:
			if ae, ok := err.(*AdmissionError); ok {
				stats.admissions++
				put(1, step, poolID, "!admission:"+ae.Reasons[0], 0, len(dec.Trace.Candidates), false)
			} else {
				stats.deadSelectors++
				put(2, step, poolID, "!dead", 0, len(dec.Trace.Candidates), false)
			}
		default:
			stats.decisions++
			if dec.Trace.TierEscalation {
				stats.escalations++
			}
			var chosen *simSystem
			for _, s := range all() {
				if s.sys.ID == dec.Chosen.SystemID {
					chosen = s
				}
			}
			if chosen == nil {
				panic("scheduler returned a foreign system")
			}
			if chosen.sys.Status != StatusOnline {
				stats.offlineAssigns++
			}
			if chosen.sys.PSI.CPUAvg10 > limits.CPUAvg10 ||
				chosen.sys.PSI.MemoryAvg10 > limits.MemoryAvg10 ||
				chosen.sys.PSI.IOAvg10 > limits.IOAvg10 {
				stats.psiAssigns++
			}
			// Outcome: hidden truth sampled by the seed only.
			lat := mul(chosen.latMs, 0.9+mul(0.2, rng.Float64()))
			latMs := int64(lat)
			failed := rng.Float64() < chosen.errP
			cost := int64(lat * 10_000)
			chosen.sys.Learn = UpdateOnAssign(chosen.sys.Learn)
			chosen.sys.Learn = UpdateOnOutcome(chosen.sys.Learn, latMs, cost, failed, gamma, peakGamma, now)
			dur := latMs/simStepMs + 1
			chosen.ends = append(chosen.ends, step+dur)
			phase := simPhase(int(step))
			if stats.assigns[phase] == nil {
				stats.assigns[phase] = map[string]int{}
			}
			stats.assigns[phase][chosen.sys.ID]++
			put(0, step, poolID, chosen.sys.ID, dec.Chosen.ScoreMicro, len(dec.Trace.Candidates), dec.Trace.TierEscalation)
		}
	}
	sum := sha256.Sum256(stream)
	return simResult{digest: hex.EncodeToString(sum[:]), stats: stats}
}

func TestSimulatorDeterminism(t *testing.T) {
	t.Run("golden", func(t *testing.T) {
		for seed := byte(0); seed < 10; seed++ {
			first := runSim(seed)
			second := runSim(seed)
			if first.digest != second.digest {
				t.Fatalf("seed %d not self-consistent: %s != %s", seed, first.digest, second.digest)
			}
			t.Logf("seed %d digest %s", seed, first.digest)
			if want := goldenDigests[seed]; want == "" || first.digest != want {
				t.Errorf("seed %d digest %s, want golden %s", seed, first.digest, want)
			}
		}
	})
}

func TestSimulatorLearningAndSafety(t *testing.T) {
	for seed := byte(0); seed < 10; seed++ {
		t.Run(fmt.Sprintf("seed_%d", seed), func(t *testing.T) {
			res := runSim(seed)
			st := res.stats
			if st.decisions == 0 {
				t.Fatal("no successful decisions")
			}
			if st.offlineAssigns != 0 || st.psiAssigns != 0 {
				t.Fatalf("safety violated: offline=%d psi=%d", st.offlineAssigns, st.psiAssigns)
			}
			if st.deadSelectors == 0 {
				t.Fatal("dead-selector window never triggered")
			}
			if st.admissions == 0 {
				t.Fatal("cron-volume guard never rejected")
			}
			if st.escalations == 0 {
				t.Fatal("tier cascade never escalated")
			}
			degraded := st.assigns["degraded"]
			recovered := st.assigns["recovered"]
			warm := st.assigns["warmup"]
			// The degraded system must win strictly fewer assignments than its
			// healthy sibling competing for the same pool_d job stream.
			if degraded["sys_d2"] >= degraded["sys_d1"] {
				t.Fatalf("degraded d2=%d not strictly fewer than d1=%d",
					degraded["sys_d2"], degraded["sys_d1"])
			}
			// Recovery re-entry happens only through exploration: after healing,
			// d2 must be sampled again at least once.
			if recovered["sys_d2"] == 0 {
				t.Fatal("recovered d2 never re-entered via UCB1 exploration")
			}
			// Healthy pool stays busy everywhere.
			if warm["sys_h1"] == 0 || warm["sys_h2"] == 0 || warm["sys_h3"] == 0 {
				t.Fatalf("warmup starved a healthy system: %v", warm)
			}
			// The tier-2 system picked up work during the tier-1 draining window.
			totalB1 := warm["sys_b1"] + degraded["sys_b1"] + recovered["sys_b1"]
			if totalB1 == 0 {
				t.Fatal("tier-2 sys_b1 never served during escalation window")
			}
			// Degraded d2 must still get SOME traffic (exploration, not starvation).
			if degraded["sys_d2"] == 0 {
				t.Fatal("degraded d2 starved completely — UCB1 exploration broken")
			}
			t.Logf("seed %d: degraded=%v recovered=%v escalations=%d dead=%d adm=%d",
				seed, degraded, recovered, st.escalations, st.deadSelectors, st.admissions)
		})
	}
}
