package ilbsim

import "fmt"

// CheckSeed evaluates all safety and learning invariants on a single seed
// result and returns a list of human-readable violation descriptions. An empty
// slice means every invariant passed.
func CheckSeed(res SeedResult) []string {
	st := res.Stats
	var violations []string
	if st.Decisions == 0 {
		violations = append(violations, "no successful decisions")
	}
	if st.OfflineAssigns != 0 || st.PSIAssigns != 0 {
		violations = append(violations, fmt.Sprintf("safety violated: offline=%d psi=%d", st.OfflineAssigns, st.PSIAssigns))
	}
	if st.DeadSelectors == 0 {
		violations = append(violations, "dead-selector window never triggered")
	}
	if st.Admissions == 0 {
		violations = append(violations, "cron-volume guard never rejected")
	}
	if st.Escalations == 0 {
		violations = append(violations, "tier cascade never escalated")
	}
	return append(violations, checkLearningPhase(st)...)
}

func checkLearningPhase(st Stats) []string {
	var violations []string
	degraded := st.Assigns["degraded"]
	recovered := st.Assigns["recovered"]
	warm := st.Assigns["warmup"]
	if degraded["sys_d2"] >= degraded["sys_d1"] {
		violations = append(violations, fmt.Sprintf("degraded d2=%d not strictly fewer than d1=%d", degraded["sys_d2"], degraded["sys_d1"]))
	}
	if recovered["sys_d2"] == 0 {
		violations = append(violations, "recovered d2 never re-entered via UCB1 exploration")
	}
	if warm["sys_h1"] == 0 || warm["sys_h2"] == 0 || warm["sys_h3"] == 0 {
		violations = append(violations, fmt.Sprintf("warmup starved a healthy system: %v", warm))
	}
	totalB1 := warm["sys_b1"] + degraded["sys_b1"] + recovered["sys_b1"]
	if totalB1 == 0 {
		violations = append(violations, "tier-2 sys_b1 never served during escalation window")
	}
	if degraded["sys_d2"] == 0 {
		violations = append(violations, "degraded d2 starved completely — UCB1 exploration broken")
	}
	return violations
}

// CheckSuite evaluates CheckSeed across every seed in a SuiteResult and prefixes
// each violation with its seed index.
func CheckSuite(suite SuiteResult) []string {
	var violations []string
	for _, res := range suite.Seeds {
		for _, v := range CheckSeed(res) {
			violations = append(violations, fmt.Sprintf("seed %d: %s", res.Seed, v))
		}
	}
	return violations
}
