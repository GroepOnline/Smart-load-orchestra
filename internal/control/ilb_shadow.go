package control

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"log/slog"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
)

const (
	defaultILBPolicySyncInterval = 5 * time.Second
	defaultILBWatchdogInterval   = 5 * time.Second
	ilbTelemetryWriteTimeout     = 250 * time.Millisecond
	ilbTelemetryMaxInflight      = 64
	ilbStartupHydrateTimeout     = 5 * time.Second

	ilbPolicyRoleActive = "active"
	ilbPolicyRoleCanary = "canary"
)

type ilbTelemetryLimiter struct {
	inflight atomic.Int32
}

type ilbSyncTracker struct {
	mu              sync.Mutex
	lastSyncedAt    time.Time
	syncSource      string
	pubsubConnected atomic.Bool
}

type ilbRolloutEpochs struct {
	active   int64
	previous int64
	shadow   int64
	next     int64
}

type ilbSchedulerState struct {
	policyRevision     int64
	stateRevision      int64
	epochs             ilbRolloutEpochs
	active             ilb.Scheduler
	activeRevision     int64
	activeDigest       string
	promotedAt         time.Time
	previous           *ilb.Scheduler
	previousRev        int64
	previousDigest     string
	shadow             *ilb.Scheduler
	shadowRevision     int64
	shadowDigest       string
	shadowStagedAt     time.Time
	shadowMinObs       int64
	shadowMinWin       time.Duration
	canaryWeightPct    int
	canaryStartedAt    time.Time
	sloGuardrails      ILBSLOGuardrails
	lastRollbackReason string
	lastRollbackAt     time.Time
}

// ILBSLOGuardrails defines regression thresholds enforced by the leased SLO watchdog.
type ILBSLOGuardrails struct {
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

// ILBShadowStats captures cluster-aggregated side-by-side shadow scheduler telemetry.
type ILBShadowStats struct {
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

// ILBCanaryStats captures cluster-aggregated live canary or soak telemetry from Valkey.
type ILBCanaryStats struct {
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

// ILBSyncStatus reports local replica synchronization state against Valkey.
type ILBSyncStatus struct {
	StateRevision   int64      `json:"state_revision"`
	LastSyncedAt    *time.Time `json:"last_synced_at,omitempty"`
	SyncSource      string     `json:"sync_source,omitempty"`
	PubSubConnected bool       `json:"pubsub_connected"`
}

// ILBPolicyStatus describes the active, previous, shadow, and canary ILB schedulers.
type ILBPolicyStatus struct {
	PolicyRevision     int64             `json:"policy_revision"`
	ActiveRevision     int64             `json:"active_revision"`
	ActiveDigest       string            `json:"active_digest"`
	ActivePolicy       ilb.PolicyConfig  `json:"active_policy"`
	PromotedAt         *time.Time        `json:"promoted_at,omitempty"`
	HasPrevious        bool              `json:"has_previous"`
	PreviousDigest     string            `json:"previous_digest,omitempty"`
	HasShadow          bool              `json:"has_shadow"`
	ShadowRevision     int64             `json:"shadow_revision,omitempty"`
	ShadowDigest       string            `json:"shadow_digest,omitempty"`
	ShadowPolicy       *ilb.PolicyConfig `json:"shadow_policy,omitempty"`
	ShadowStats        *ILBShadowStats   `json:"shadow_stats,omitempty"`
	CanaryWeightPct    int               `json:"canary_weight_pct"`
	CanaryStats        *ILBCanaryStats   `json:"canary_stats,omitempty"`
	ActiveStats        *ILBCanaryStats   `json:"active_stats,omitempty"`
	SLOGuardrails      ILBSLOGuardrails  `json:"slo_guardrails"`
	LastRollbackReason string            `json:"last_rollback_reason,omitempty"`
	LastRollbackAt     *time.Time        `json:"last_rollback_at,omitempty"`
	SyncStatus         ILBSyncStatus     `json:"sync_status"`
}

// StageShadowILBPolicyRequest stages a candidate ILB PolicyConfig for live shadow evaluation.
type StageShadowILBPolicyRequest struct {
	Policy                ilb.PolicyConfig `json:"policy"`
	MinObservations       int64            `json:"min_observations,omitempty"`
	MinObservationWindowS int64            `json:"min_observation_window_sec,omitempty"`
}

// ConfigureILBCanaryRequest updates the deterministic weighted canary split and optional guardrails.
type ConfigureILBCanaryRequest struct {
	CanaryWeightPct int               `json:"canary_weight_pct"`
	SLOGuardrails   *ILBSLOGuardrails `json:"slo_guardrails,omitempty"`
}

// UpdateILBSLOGuardrailsRequest updates SLO watchdog regression thresholds.
type UpdateILBSLOGuardrailsRequest struct {
	SLOGuardrails ILBSLOGuardrails `json:"slo_guardrails"`
}

// PromoteShadowILBPolicyRequest optionally overrides minimum gate thresholds at promotion time
// (cannot weaken below staged requirements).
type PromoteShadowILBPolicyRequest struct {
	MinObservations       int64 `json:"min_observations,omitempty"`
	MinObservationWindowS int64 `json:"min_observation_window_sec,omitempty"`
}

func ilbPolicyDigest(pol ilb.PolicyConfig) string {
	raw, err := json.Marshal(pol)
	if err != nil {
		return ""
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func (s *ilbPolicyService) activeScheduler() ilb.Scheduler {
	return s.ilbState.Load().active
}

func ilbSyncInterval(cfg Config) time.Duration {
	if cfg.ILBPolicySyncInterval > 0 {
		return cfg.ILBPolicySyncInterval
	}
	return defaultILBPolicySyncInterval
}

// ILBWatchdogInterval returns the configured or default SLO watchdog cadence.
func (s *ilbPolicyService) ILBWatchdogInterval() time.Duration {
	if s.svc.cfg.ILBWatchdogInterval > 0 {
		return s.svc.cfg.ILBWatchdogInterval
	}
	return defaultILBWatchdogInterval
}

// recordILBCounters performs a bounded, non-blocking Valkey hash counter update
// so transient telemetry failures never stall or fail live job placement.
func (s *ilbPolicyService) recordILBCounters(ctx context.Context, digest string, epoch int64, deltas map[string]int64) {
	if digest == "" || epoch < 0 || len(deltas) == 0 {
		return
	}
	if s.ilbMetric.inflight.Add(1) > ilbTelemetryMaxInflight {
		s.ilbMetric.inflight.Add(-1)
		return
	}
	defer s.ilbMetric.inflight.Add(-1)
	writeCtx, cancel := context.WithTimeout(ctx, ilbTelemetryWriteTimeout)
	defer cancel()
	if err := s.svc.deps.Aux.IncrILBCounters(writeCtx, digest, epoch, deltas); err != nil {
		slog.WarnContext(ctx, "control: ILB Valkey counter update failed (non-fatal)", "digest", digest, "epoch", epoch, "error", err)
	}
}

func (s *ilbPolicyService) loadILBCounters(ctx context.Context, digest string, epoch int64) (map[string]int64, error) {
	if digest == "" {
		return map[string]int64{}, nil
	}
	readCtx, cancel := context.WithTimeout(ctx, ilbTelemetryWriteTimeout)
	defer cancel()
	counts, err := s.svc.deps.Aux.LoadILBCounters(readCtx, digest, epoch)
	if err != nil {
		slog.WarnContext(ctx, "control: load ILB Valkey counters failed", "digest", digest, "epoch", epoch, "error", err)
		return nil, err
	}
	return counts, nil
}

func cloneScheduleInputForShadow(in ilb.ScheduleInput) ilb.ScheduleInput {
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

func shadowExceedsPSILimits(psi ilb.PSI, limits ilb.PSILimits) bool {
	return (limits.CPUAvg10 > 0 && psi.CPUAvg10 > limits.CPUAvg10) ||
		(limits.MemoryAvg10 > 0 && psi.MemoryAvg10 > limits.MemoryAvg10) ||
		(limits.IOAvg10 > 0 && psi.IOAvg10 > limits.IOAvg10)
}

func checkShadowSafety(limits ilb.PSILimits, systems []ilb.SystemInput, dec ilb.Decision, schedErr error) (offline, psi bool) {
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
		if shadowExceedsPSILimits(systems[i].PSI, limits) {
			psi = true
		}
		return offline, psi
	}
	return false, false
}

// evaluateShadow executes the staged shadow scheduler side by side with live
// placement. It is strictly fail-closed: panics, errors, or telemetry failures
// are captured in cluster-wide Valkey counters and never block or mutate live placement.
func (s *ilbPolicyService) evaluateShadow(ctx context.Context, state *ilbSchedulerState, in ilb.ScheduleInput, liveDec ilb.Decision, liveErr error) {
	if state == nil || state.shadow == nil {
		return
	}
	shadowSched := *state.shadow
	shadowIn := cloneScheduleInputForShadow(in)
	deltas := map[string]int64{"observations": 1}

	var (
		shadowDec ilb.Decision
		shadowErr error
		panicked  bool
	)
	func() {
		defer func() {
			if rec := recover(); rec != nil {
				panicked = true
				deltas["panics"] = 1
				slog.WarnContext(ctx, "control: shadow scheduler panicked (isolated from live placement)", "panic", rec)
			}
		}()
		shadowDec, shadowErr = shadowSched.Schedule(shadowIn)
	}()

	if panicked {
		s.recordILBCounters(ctx, state.shadowDigest, state.epochs.shadow, deltas)
		return
	}

	diverged := (liveErr == nil) != (shadowErr == nil) || (liveErr == nil && shadowErr == nil && shadowDec.Chosen.SystemID != liveDec.Chosen.SystemID)
	offlineBreach, psiBreach := checkShadowSafety(shadowSched.Policy().PSILimits, shadowIn.Systems, shadowDec, shadowErr)
	if shadowErr != nil {
		deltas["errors"] = 1
	}
	if diverged {
		deltas["divergences"] = 1
	}
	if offlineBreach {
		deltas["offline_assigns"] = 1
	}
	if psiBreach {
		deltas["psi_assigns"] = 1
	}
	s.recordILBCounters(ctx, state.shadowDigest, state.epochs.shadow, deltas)

	_ = s.svc.emitEvent(ctx, "ilb.shadow_evaluated", in.Job.ID, nil, nil, map[string]any{
		"job_id":           in.Job.ID,
		"pool_id":          in.Pool.ID,
		"live_system_id":   liveDec.Chosen.SystemID,
		"shadow_system_id": shadowDec.Chosen.SystemID,
		"shadow_digest":    state.shadowDigest,
		"diverged":         diverged,
		"shadow_error":     shadowErr != nil,
		"offline_breach":   offlineBreach,
		"psi_breach":       psiBreach,
	})
}
