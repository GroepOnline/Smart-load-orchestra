package ilbopt

import (
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilboptcore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilbsim"
)

// Type aliases forwarded from internal/ilboptcore.
type (
	ObjectiveWeights = ilboptcore.ObjectiveWeights
	ObjectiveScaling = ilboptcore.ObjectiveScaling
	ObjectiveConfig  = ilboptcore.ObjectiveConfig
	Metrics          = ilboptcore.Metrics
)

// DefaultObjectiveWeights returns the Class-C default multi-objective weights.
func DefaultObjectiveWeights() ObjectiveWeights { return ilboptcore.DefaultObjectiveWeights() }

// DefaultObjectiveScaling returns the Class-C default objective normalization constants.
func DefaultObjectiveScaling() ObjectiveScaling { return ilboptcore.DefaultObjectiveScaling() }

// DefaultObjectiveConfig returns the Class-C default objective configuration.
func DefaultObjectiveConfig() ObjectiveConfig { return ilboptcore.DefaultObjectiveConfig() }

// MetricsFromStats builds objective Metrics from a single seed's Stats.
func MetricsFromStats(st ilbsim.Stats) Metrics {
	o, decisions := st.Outcomes, st.Outcomes.Count
	if decisions <= 0 {
		decisions = st.Decisions
	}
	return Metrics{
		MeanLatencyMs: o.MeanLatencyMs, P95LatencyMs: float64(o.P95LatencyMs),
		FailureRate: o.FailureRate, DegradedRatio: st.DegradedRatio(), TotalCost: o.TotalCost, Decisions: decisions,
	}
}

// MetricsFromSuite builds objective Metrics from a SuiteResult's aggregated telemetry.
func MetricsFromSuite(suite ilbsim.SuiteResult) Metrics {
	tel := suite.Telemetry()
	decisions := tel.TotalOutcomes
	if decisions <= 0 {
		for _, s := range suite.Seeds {
			decisions += s.Stats.Decisions
		}
	}
	return Metrics{
		MeanLatencyMs: tel.MeanLatencyMs, P95LatencyMs: tel.P95LatencyMs, FailureRate: tel.FailureRate,
		DegradedRatio: tel.MeanDegradedRatio, TotalCost: tel.TotalCost, Decisions: decisions,
	}
}

// ScoreWithConfig computes a deterministic, lower-is-better composite objective score.
func ScoreWithConfig(m Metrics, obj ObjectiveConfig) float64 {
	return ilboptcore.ScoreWithConfig(m, obj)
}

// Score computes a deterministic objective score using w and default Class-C scaling.
func Score(m Metrics, w ObjectiveWeights) float64 { return ilboptcore.Score(m, w) }
