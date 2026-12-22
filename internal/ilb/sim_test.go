package ilb_test

import (
	"fmt"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/ilbsim"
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

func TestSimulatorDeterminism(t *testing.T) {
	policy := ilbsim.DefaultPolicy()
	t.Run("golden", func(t *testing.T) {
		for seed := byte(0); seed < ilbsim.SeedCount; seed++ {
			first, err := ilbsim.RunSeed(seed, policy)
			if err != nil {
				t.Fatalf("seed %d first run failed: %v", seed, err)
			}
			second, err := ilbsim.RunSeed(seed, policy)
			if err != nil {
				t.Fatalf("seed %d second run failed: %v", seed, err)
			}
			if first.Digest != second.Digest {
				t.Fatalf("seed %d not self-consistent: %s != %s", seed, first.Digest, second.Digest)
			}
			t.Logf("seed %d digest %s", seed, first.Digest)
			if want := goldenDigests[seed]; want == "" || first.Digest != want {
				t.Errorf("seed %d digest %s, want golden %s", seed, first.Digest, want)
			}
		}
	})
}

func TestSimulatorLearningAndSafety(t *testing.T) {
	policy := ilbsim.DefaultPolicy()
	for seed := byte(0); seed < ilbsim.SeedCount; seed++ {
		t.Run(fmt.Sprintf("seed_%d", seed), func(t *testing.T) {
			res, err := ilbsim.RunSeed(seed, policy)
			if err != nil {
				t.Fatalf("seed %d run failed: %v", seed, err)
			}
			st := res.Stats
			if st.Decisions == 0 {
				t.Fatal("no successful decisions")
			}
			if st.OfflineAssigns != 0 || st.PSIAssigns != 0 {
				t.Fatalf("safety violated: offline=%d psi=%d", st.OfflineAssigns, st.PSIAssigns)
			}
			if st.DeadSelectors == 0 {
				t.Fatal("dead-selector window never triggered")
			}
			if st.Admissions == 0 {
				t.Fatal("cron-volume guard never rejected")
			}
			if st.Escalations == 0 {
				t.Fatal("tier cascade never escalated")
			}
			degraded := st.Assigns["degraded"]
			recovered := st.Assigns["recovered"]
			warm := st.Assigns["warmup"]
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
			if violations := ilbsim.CheckSeed(res); len(violations) != 0 {
				t.Fatalf("ilbsim.CheckSeed reported unexpected violations: %v", violations)
			}
			t.Logf("seed %d: degraded=%v recovered=%v escalations=%d dead=%d adm=%d",
				seed, degraded, recovered, st.Escalations, st.DeadSelectors, st.Admissions)
		})
	}
}
