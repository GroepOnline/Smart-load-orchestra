package ilbpolicy

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"slices"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
)

// SLOGuardrails defines regression thresholds enforced by the leased SLO watchdog.
type SLOGuardrails struct {
	Enabled                     bool    `json:"enabled"`
	MaxErrorRatePct             float64 `json:"max_error_rate_pct,omitempty"`
	MaxFailoverRatePct          float64 `json:"max_failover_rate_pct,omitempty"`
	MaxErrors                   int64   `json:"max_errors,omitempty"`
	MaxPSIBreaches              int64   `json:"max_psi_breaches,omitempty"`
	MinSamples                  int64   `json:"min_samples,omitempty"`
	SoakWindowSec               int64   `json:"soak_window_sec,omitempty"`
	MaxExecFailureRatePct       float64 `json:"max_exec_failure_rate_pct,omitempty"`
	MaxExecTimeoutRatePct       float64 `json:"max_exec_timeout_rate_pct,omitempty"`
	MaxExecInfraErrorRatePct    float64 `json:"max_exec_infra_error_rate_pct,omitempty"`
	MaxExecLatencyBreachRatePct float64 `json:"max_exec_latency_breach_rate_pct,omitempty"`
	MaxExecLatencyMS            int64   `json:"max_exec_latency_ms,omitempty"`
}

// ShadowStats captures cluster-aggregated side-by-side shadow scheduler telemetry.
type ShadowStats struct {
	Observations          int64     `json:"observations"`
	Divergences           int64     `json:"divergences"`
	Errors                int64     `json:"errors"`
	Panics                int64     `json:"panics"`
	OfflineAssigns        int64     `json:"offline_assigns"`
	PSIAssigns            int64     `json:"psi_assigns"`
	SafetyViolations      int64     `json:"safety_violations"`
	StagedAt              time.Time `json:"staged_at"`
	MinObservations       int64     `json:"min_observations"`
	MinObservationWindowS int64     `json:"min_observation_window_sec"`
	ReadyToPromote        bool      `json:"ready_to_promote"`
}

// CanaryStats captures cluster-aggregated live canary or soak telemetry from Valkey.
type CanaryStats struct {
	Observations     int64      `json:"observations"`
	Errors           int64      `json:"errors"`
	Panics           int64      `json:"panics"`
	Failovers        int64      `json:"failovers"`
	OfflineAssigns   int64      `json:"offline_assigns"`
	PSIAssigns       int64      `json:"psi_assigns"`
	SafetyViolations int64      `json:"safety_violations"`
	ErrorRatePct     float64    `json:"error_rate_pct"`
	FailoverRatePct  float64    `json:"failover_rate_pct"`
	StartedAt        *time.Time `json:"started_at,omitempty"`
}

// SyncStatus reports local replica synchronization state against Valkey.
type SyncStatus struct {
	StateRevision   int64      `json:"state_revision"`
	LastSyncedAt    *time.Time `json:"last_synced_at,omitempty"`
	SyncSource      string     `json:"sync_source,omitempty"`
	PubSubConnected bool       `json:"pubsub_connected"`
}

// AutoresearchStatus records durable Valkey metadata for the latest ILB autoresearch pass.
type AutoresearchStatus struct {
	LastRunAt       *time.Time `json:"last_run_at,omitempty"`
	TriggerSource   string     `json:"trigger_source,omitempty"`
	Outcome         string     `json:"outcome,omitempty"`
	ExportedRecords int        `json:"exported_records"`
	IterationsRun   int        `json:"iterations_run"`
	BaselineScore   float64    `json:"baseline_score"`
	BestScore       float64    `json:"best_score"`
	ShadowDigest    string     `json:"shadow_digest,omitempty"`
	SkippedReason   string     `json:"skipped_reason,omitempty"`
	Error           string     `json:"error,omitempty"`
}

// PolicyStatus describes the active, previous, shadow, and canary ILB schedulers.
type PolicyStatus struct {
	PolicyRevision     int64               `json:"policy_revision"`
	ActiveRevision     int64               `json:"active_revision"`
	ActiveDigest       string              `json:"active_digest"`
	ActivePolicy       ilb.PolicyConfig    `json:"active_policy"`
	PromotedAt         *time.Time          `json:"promoted_at,omitempty"`
	HasPrevious        bool                `json:"has_previous"`
	PreviousDigest     string              `json:"previous_digest,omitempty"`
	HasShadow          bool                `json:"has_shadow"`
	ShadowRevision     int64               `json:"shadow_revision,omitempty"`
	ShadowDigest       string              `json:"shadow_digest,omitempty"`
	ShadowPolicy       *ilb.PolicyConfig   `json:"shadow_policy,omitempty"`
	ShadowStats        *ShadowStats        `json:"shadow_stats,omitempty"`
	CanaryWeightPct    int                 `json:"canary_weight_pct"`
	CanaryStats        *CanaryStats        `json:"canary_stats,omitempty"`
	ActiveStats        *CanaryStats        `json:"active_stats,omitempty"`
	SLOGuardrails      SLOGuardrails       `json:"slo_guardrails"`
	LastRollbackReason string              `json:"last_rollback_reason,omitempty"`
	LastRollbackAt     *time.Time          `json:"last_rollback_at,omitempty"`
	SyncStatus         SyncStatus          `json:"sync_status"`
	AutoresearchStatus *AutoresearchStatus `json:"autoresearch_status,omitempty"`
}

// RunAutoresearchRequest carries optional parameters for an on-demand ILB autoresearch pass.
type RunAutoresearchRequest struct {
	DryRun bool `json:"dry_run,omitempty"`
}

// RunAutoresearchResponse summarizes the synchronous result of one on-demand ILB autoresearch pass.
type RunAutoresearchResponse struct {
	DryRun          bool      `json:"dry_run"`
	TriggerSource   string    `json:"trigger_source"`
	Outcome         string    `json:"outcome"`
	ExportedRecords int       `json:"exported_records"`
	IterationsRun   int       `json:"iterations_run"`
	KeptCount       int       `json:"kept_count"`
	BaselineScore   float64   `json:"baseline_score"`
	BestScore       float64   `json:"best_score"`
	ScoreDelta      float64   `json:"score_delta"`
	Staged          bool      `json:"staged"`
	ShadowDigest    string    `json:"shadow_digest,omitempty"`
	CandidateDigest string    `json:"candidate_digest,omitempty"`
	SkippedReason   string    `json:"skipped_reason,omitempty"`
	Error           string    `json:"error,omitempty"`
	CompletedAt     time.Time `json:"completed_at"`
	PolicyRevision  int64     `json:"policy_revision"`
}

// StageShadowRequest stages a candidate ILB PolicyConfig for live shadow evaluation.
type StageShadowRequest struct {
	Policy                ilb.PolicyConfig `json:"policy"`
	MinObservations       int64            `json:"min_observations,omitempty"`
	MinObservationWindowS int64            `json:"min_observation_window_sec,omitempty"`
}

// ConfigureCanaryRequest updates the deterministic weighted canary split and optional guardrails.
type ConfigureCanaryRequest struct {
	CanaryWeightPct int            `json:"canary_weight_pct"`
	SLOGuardrails   *SLOGuardrails `json:"slo_guardrails,omitempty"`
}

// UpdateSLOGuardrailsRequest updates SLO watchdog regression thresholds.
type UpdateSLOGuardrailsRequest struct {
	SLOGuardrails SLOGuardrails `json:"slo_guardrails"`
}

// PromoteShadowRequest optionally overrides minimum gate thresholds at promotion time.
type PromoteShadowRequest struct {
	MinObservations       int64 `json:"min_observations,omitempty"`
	MinObservationWindowS int64 `json:"min_observation_window_sec,omitempty"`
}

// Digest computes the deterministic SHA-256 hex digest of an ILB PolicyConfig.
func Digest(pol ilb.PolicyConfig) string {
	raw, err := json.Marshal(pol)
	if err != nil {
		return ""
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

// CloneScheduleInput deep-clones mutable slices in ilb.ScheduleInput for shadow evaluation.
func CloneScheduleInput(in ilb.ScheduleInput) ilb.ScheduleInput {
	cp := in
	cp.Job.RequiredToolchains = slices.Clone(in.Job.RequiredToolchains)
	cp.Rule.AllowedIsolation = slices.Clone(in.Rule.AllowedIsolation)
	cp.Pool.Tiers = slices.Clone(in.Pool.Tiers)
	cp.Systems = make([]ilb.SystemInput, len(in.Systems))
	for i := range in.Systems {
		sys := in.Systems[i]
		sys.SupportedIsolation = slices.Clone(sys.SupportedIsolation)
		sys.HandoffModes = slices.Clone(sys.HandoffModes)
		sys.Capabilities = slices.Clone(sys.Capabilities)
		sys.ToolchainCapabilities = slices.Clone(sys.ToolchainCapabilities)
		cp.Systems[i] = sys
	}
	return cp
}

func exceedsPSILimits(psi ilb.PSI, limits ilb.PSILimits) bool {
	return (limits.CPUAvg10 > 0 && psi.CPUAvg10 > limits.CPUAvg10) ||
		(limits.MemoryAvg10 > 0 && psi.MemoryAvg10 > limits.MemoryAvg10) ||
		(limits.IOAvg10 > 0 && psi.IOAvg10 > limits.IOAvg10)
}

// CheckShadowSafety reports whether a shadow decision assigned an offline or PSI-breached system.
func CheckShadowSafety(limits ilb.PSILimits, systems []ilb.SystemInput, dec ilb.Decision, schedErr error) (offline, psi bool) {
	if schedErr != nil || dec.Chosen.SystemID == "" {
		return false, false
	}
	for i := range systems {
		if systems[i].ID != dec.Chosen.SystemID {
			continue
		}
		if systems[i].Status != ilb.StatusOnline {
			offline = true
		}
		if exceedsPSILimits(systems[i].PSI, limits) {
			psi = true
		}
		return offline, psi
	}
	return false, false
}
