package ilbsim

import (
	"io"

	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilbreplay"
	"github.com/GroepOnline/Smart-load-orchestra/internal/replayschema"
)

// Replay schema constants forwarded from internal/replayschema.
const (
	ReplaySchemaVersion  = replayschema.ReplaySchemaVersion
	ReplayKindSnapshot   = replayschema.ReplayKindSnapshot
	ReplayKindPSI        = replayschema.ReplayKindPSI
	ReplayKindJobArrival = replayschema.ReplayKindJobArrival
	ReplayKindOutcome    = replayschema.ReplayKindOutcome
)

// Replay wire and bundle types forwarded from internal/replayschema and internal/ilbreplay.
type (
	ReplayPool           = replayschema.ReplayPool
	ReplaySystem         = replayschema.ReplaySystem
	ReplaySnapshot       = replayschema.ReplaySnapshot
	ReplayPSIObservation = replayschema.ReplayPSIObservation
	ReplayJobArrival     = replayschema.ReplayJobArrival
	ReplayOutcome        = replayschema.ReplayOutcome
	ReplayRecord         = replayschema.ReplayRecord
	ReplayBundle         = ilbreplay.Bundle
)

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
	DegradedRatio  float64          `json:"degraded_ratio,omitempty"`
	Outcomes       OutcomeTelemetry `json:"outcomes"`
	Violations     []string         `json:"violations,omitempty"`
}

// SafetyViolations returns the total number of offline and PSI safety breaches.
func (r ReplayResult) SafetyViolations() int { return r.OfflineAssigns + r.PSIAssigns }

// LoadReplayBundle parses, validates, and sorts a JSONL replay bundle from r.
func LoadReplayBundle(r io.Reader) (ReplayBundle, error) { return ilbreplay.LoadBundle(r) }

// LoadReplayBundleFile opens and parses a JSONL replay bundle from path.
func LoadReplayBundleFile(path string) (ReplayBundle, error) { return ilbreplay.LoadBundleFile(path) }

// RunReplay replays a validated production telemetry bundle against policy and
// returns a deterministic SHA-256 decision stream digest, safety counts, and outcomes.
func RunReplay(policy ilb.PolicyConfig, bundle ReplayBundle) (ReplayResult, error) {
	res, err := ilbreplay.Run(policy, bundle, ilbreplay.RunOptions{ComputeDigest: true})
	if err != nil {
		return ReplayResult{}, err
	}
	return ReplayResult{
		Records: res.Records, Digest: res.Digest, Decisions: res.Decisions, Admissions: res.Admissions,
		DeadSelectors: res.DeadSelectors, Escalations: res.Escalations, OfflineAssigns: res.OfflineAssigns,
		PSIAssigns: res.PSIAssigns, DegradedRatio: res.DegradedRatio, Violations: res.Violations,
		Outcomes: OutcomeTelemetry{
			Count: res.Outcomes.Count, Failures: res.Outcomes.Failures, TotalLatencyMs: res.Outcomes.TotalLatencyMs,
			TotalCost: res.Outcomes.TotalCost, MeanLatencyMs: res.Outcomes.MeanLatencyMs,
			P95LatencyMs: res.Outcomes.P95LatencyMs, FailureRate: res.Outcomes.FailureRate,
		},
	}, nil
}
