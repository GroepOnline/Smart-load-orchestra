package control

import (
	"context"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/control/ilbpolicy"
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

type ilbTelemetryLimiter struct{ inflight atomic.Int32 }

type ilbSyncTracker struct {
	mu              sync.Mutex
	lastSyncedAt    time.Time
	syncSource      string
	pubsubConnected atomic.Bool
}

func (t *ilbSyncTracker) record(now time.Time, source string) {
	t.mu.Lock()
	t.lastSyncedAt = now
	t.syncSource = source
	t.mu.Unlock()
}

func (t *ilbSyncTracker) snapshot(stateRev int64) ILBSyncStatus {
	t.mu.Lock()
	syncedAt, source := t.lastSyncedAt, t.syncSource
	t.mu.Unlock()
	out := ILBSyncStatus{StateRevision: stateRev, SyncSource: source, PubSubConnected: t.pubsubConnected.Load()}
	if !syncedAt.IsZero() {
		out.LastSyncedAt = &syncedAt
	}
	return out
}

type ilbRolloutEpochs struct {
	active, previous, shadow, next int64
}

type ilbSchedulerState struct {
	policyRevision, stateRevision int64
	epochs                        ilbRolloutEpochs
	active                        ilb.Scheduler
	activeRevision                int64
	activeDigest                  string
	promotedAt                    time.Time
	previous                      *ilb.Scheduler
	previousRev                   int64
	previousDigest                string
	shadow                        *ilb.Scheduler
	shadowRevision                int64
	shadowDigest                  string
	shadowStagedAt                time.Time
	shadowMinObs                  int64
	shadowMinWin                  time.Duration
	canaryWeightPct               int
	canaryStartedAt               time.Time
	sloGuardrails                 ILBSLOGuardrails
	lastRollbackReason            string
	lastRollbackAt                time.Time
	autoresearchStatus            *ILBAutoresearchStatus
}

// Type aliases re-exported from internal/control/ilbpolicy to preserve the
// control package facade without duplicating definitions.
type (
	ILBSLOGuardrails              = ilbpolicy.SLOGuardrails
	ILBShadowStats                = ilbpolicy.ShadowStats
	ILBCanaryStats                = ilbpolicy.CanaryStats
	ILBSyncStatus                 = ilbpolicy.SyncStatus
	ILBAutoresearchStatus         = ilbpolicy.AutoresearchStatus
	ILBPolicyStatus               = ilbpolicy.PolicyStatus
	RunILBAutoresearchRequest     = ilbpolicy.RunAutoresearchRequest
	RunILBAutoresearchResponse    = ilbpolicy.RunAutoresearchResponse
	StageShadowILBPolicyRequest   = ilbpolicy.StageShadowRequest
	ConfigureILBCanaryRequest     = ilbpolicy.ConfigureCanaryRequest
	UpdateILBSLOGuardrailsRequest = ilbpolicy.UpdateSLOGuardrailsRequest
	PromoteShadowILBPolicyRequest = ilbpolicy.PromoteShadowRequest
	ILBReplayExportParams         = ilbpolicy.ReplayExportParams
	ILBReplayExporter             = ilbpolicy.ReplayExporter
	ILBReplayExporterFunc         = ilbpolicy.ReplayExporterFunc
	ILBOptimizeRequest            = ilbpolicy.OptimizeRequest
	ILBOptimizeResult             = ilbpolicy.OptimizeResult
	ILBPolicyOptimizer            = ilbpolicy.PolicyOptimizer
	ILBPolicyOptimizerFunc        = ilbpolicy.PolicyOptimizerFunc
	ILBWeightsFileConfig          = ilbpolicy.WeightsFileConfig
	ILBPSILimitsFileConfig        = ilbpolicy.PSILimitsFileConfig
	ILBPolicyFileConfig           = ilbpolicy.PolicyFileConfig
	ILBAutoresearchFileConfig     = ilbpolicy.AutoresearchFileConfig
	ILBAutoresearchConfig         = ilbpolicy.AutoresearchConfig
	ILBAutoresearchPassResult     = ilbpolicy.AutoresearchPassResult
)

var (
	errReplayBundleTooLarge = ilbpolicy.ErrReplayBundleTooLarge
	// ErrILBPolicyOptimizerNotConfigured is returned when ILB autoresearch lacks an optimizer adapter.
	ErrILBPolicyOptimizerNotConfigured = ilbpolicy.ErrPolicyOptimizerNotConfigured
	// ErrILBReplayExporterNotConfigured is returned when ILB autoresearch lacks a replay exporter adapter.
	ErrILBReplayExporterNotConfigured = ilbpolicy.ErrReplayExporterNotConfigured
)

func ilbPolicyDigest(pol ilb.PolicyConfig) string { return ilbpolicy.Digest(pol) }

func (s *ilbPolicyService) activeScheduler() ilb.Scheduler { return s.ilbState.Load().active }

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

// evaluateShadow executes the staged shadow scheduler side by side with live placement.
func (s *ilbPolicyService) evaluateShadow(ctx context.Context, state *ilbSchedulerState, in ilb.ScheduleInput, liveDec ilb.Decision, liveErr error) {
	if state == nil || state.shadow == nil {
		return
	}
	res := ilbpolicy.EvalShadow(ctx, *state.shadow, in, liveDec, liveErr)
	s.recordILBCounters(ctx, state.shadowDigest, state.epochs.shadow, res.Deltas)
	if res.Panicked {
		return
	}
	_ = s.svc.emitEvent(ctx, "ilb.shadow_evaluated", in.Job.ID, nil, nil, map[string]any{
		"job_id": in.Job.ID, "pool_id": in.Pool.ID, "live_system_id": liveDec.Chosen.SystemID,
		"shadow_system_id": res.ShadowSystemID, "shadow_digest": state.shadowDigest,
		"diverged": res.Diverged, "shadow_error": res.ShadowError, "offline_breach": res.OfflineBreach, "psi_breach": res.PSIBreach,
	})
}
