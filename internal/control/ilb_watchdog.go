package control

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/control/ilbpolicy"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/workerlease"
)

const (
	autoresearchLeaseSafetyMargin  = 5 * time.Second
	autoresearchLeaseReleaseWindow = 2 * time.Second
)

func validateSLOGuardrails(g ILBSLOGuardrails) error {
	if msg := ilbpolicy.ValidateSLOGuardrails(g); msg != "" {
		return badRequest(msg, nil)
	}
	return nil
}

func buildCanaryStats(counts map[string]int64, prefix string, startedAt time.Time) *ILBCanaryStats {
	return ilbpolicy.BuildCanaryStats(counts, prefix, startedAt)
}

func evaluateSLOBreach(role string, counts map[string]int64, g ILBSLOGuardrails) string {
	return ilbpolicy.EvaluateSLOBreach(role, counts, g)
}

// EvaluateILBSLOWatchdog inspects cluster-aggregated Valkey telemetry for an
// active canary or a post-promotion soak window and executes a CAS-guarded
// rollback automatically when configured SLO thresholds are breached.
func (s *ilbPolicyService) EvaluateILBSLOWatchdog(ctx context.Context) (bool, string, error) {
	if err := s.ReconcileILBPolicy(ctx); err != nil {
		return false, "", err
	}
	st := s.ilbState.Load()
	if st == nil || !st.sloGuardrails.Enabled {
		return false, "", nil
	}
	if st.shadow != nil && st.canaryWeightPct > 0 {
		if rolledBack, reason, err := evaluateRoleWatchdog(ctx, s, "canary", st.shadowDigest, st.epochs.shadow, true, st.sloGuardrails); err != nil || rolledBack {
			return rolledBack, reason, err
		}
	}
	if st.previous != nil && !st.promotedAt.IsZero() && st.sloGuardrails.SoakWindowSec > 0 {
		soakWindow := time.Duration(st.sloGuardrails.SoakWindowSec) * time.Second
		if s.svc.nowUTC().Sub(st.promotedAt) <= soakWindow {
			return evaluateRoleWatchdog(ctx, s, "active", st.activeDigest, st.epochs.active, false, st.sloGuardrails)
		}
	}
	return false, "", nil
}

func evaluateRoleWatchdog(ctx context.Context, s *ilbPolicyService, role, digest string, epoch int64, canaryOnly bool, g ILBSLOGuardrails) (bool, string, error) {
	counts, err := s.loadILBCounters(ctx, digest, epoch)
	if err != nil {
		return false, "", err
	}
	reason := evaluateSLOBreach(role, counts, g)
	if reason == "" {
		return false, "", nil
	}
	if err := triggerAutoRollback(ctx, s, canaryOnly, reason); err != nil {
		return false, "", err
	}
	return true, reason, nil
}

func triggerAutoRollback(ctx context.Context, s *ilbPolicyService, canaryOnly bool, reason string) error {
	_, curRev, err := s.svc.loadActivePolicy(ctx)
	if err != nil {
		return err
	}
	etag := fmt.Sprintf(`"rev-%d"`, curRev)
	_, _, err = s.rollbackILBPolicyInternal(ctx, MutateOptions{
		Precondition: Precondition{IfMatch: &etag},
	}, true, canaryOnly, reason)
	return err
}

// ILBAutoresearchEnabled reports whether the leased autoresearch worker is enabled.
func (s *ilbPolicyService) ILBAutoresearchEnabled() bool {
	return s.svc.cfg.ILBAutoresearch.Enabled
}

// ILBAutoresearchInterval returns the configured or default autoresearch cadence.
func (s *ilbPolicyService) ILBAutoresearchInterval() time.Duration {
	return s.svc.cfg.ILBAutoresearch.Effective().Interval
}

// RunILBAutoresearchPass exports recent anonymized telemetry into a memory-capped
// replay bundle, invokes the configured ILBPolicyOptimizer within the pass time
// budget, verifies zero safety violations, and stages any winning candidate via
// CAS into shadow mode (never auto-promoting directly to active).
func (s *ilbPolicyService) RunILBAutoresearchPass(ctx context.Context, exporter ILBReplayExporter) (ILBAutoresearchPassResult, error) {
	recordScheduled := func(res ILBAutoresearchPassResult, passErr error) {
		recordILBAutoresearchStatus(ctx, s, ilbpolicy.BuildAutoresearchStatus(s.svc.nowUTC(), ilbpolicy.AutoresearchTriggerScheduled, res, passErr, false))
	}
	exporter = resolveILBReplayExporter(s, exporter)
	if exporter == nil {
		res := ILBAutoresearchPassResult{SkippedReason: "replay exporter not configured"}
		if s.svc.cfg.ILBAutoresearch.Enabled {
			recordScheduled(res, ErrILBReplayExporterNotConfigured)
			return res, ErrILBReplayExporterNotConfigured
		}
		return res, nil
	}
	optimizer := s.svc.deps.ILBPolicyOptimizer
	if optimizer == nil {
		res := ILBAutoresearchPassResult{SkippedReason: "policy optimizer not configured"}
		recordScheduled(res, ErrILBPolicyOptimizerNotConfigured)
		return res, ErrILBPolicyOptimizerNotConfigured
	}
	if err := s.ReconcileILBPolicy(ctx); err != nil {
		recordScheduled(ILBAutoresearchPassResult{}, err)
		return ILBAutoresearchPassResult{}, err
	}
	st := s.ilbState.Load()
	if st == nil {
		res := ILBAutoresearchPassResult{SkippedReason: "ilb state unavailable"}
		recordScheduled(res, nil)
		return res, nil
	}
	if st.shadow != nil {
		res := ILBAutoresearchPassResult{SkippedReason: "shadow policy already staged"}
		recordScheduled(res, nil)
		return res, nil
	}
	_, baseRev, err := s.svc.loadActivePolicy(ctx)
	if err != nil {
		recordScheduled(ILBAutoresearchPassResult{}, err)
		return ILBAutoresearchPassResult{}, err
	}
	res, passErr := ilbpolicy.RunAutoresearchPass(ctx, ilbpolicy.AutoresearchPassInput{
		Config:       s.svc.cfg.ILBAutoresearch,
		Exporter:     exporter,
		Optimizer:    optimizer,
		Now:          s.svc.nowUTC(),
		ActivePolicy: st.active.Policy(),
		ActiveDigest: st.activeDigest,
		BaseRev:      baseRev,
		StageShadow: func(ctx context.Context, rev int64, candidate ilb.PolicyConfig, cfg ILBAutoresearchConfig) (string, error) {
			etag := fmt.Sprintf(`"rev-%d"`, rev)
			staged, _, stageErr := s.StageShadowILBPolicy(ctx, MutateOptions{
				Precondition: Precondition{IfMatch: &etag},
			}, StageShadowILBPolicyRequest{
				Policy:                candidate,
				MinObservations:       cfg.MinObservations,
				MinObservationWindowS: cfg.MinObservationWindowS,
			})
			if stageErr != nil {
				return "", stageErr
			}
			return staged.ShadowDigest, nil
		},
	})
	recordScheduled(res, passErr)
	return res, passErr
}

// SetILBReplayExporter overrides the default replay exporter used by scheduled
// and on-demand ILB autoresearch passes.
func (s *ilbPolicyService) SetILBReplayExporter(exporter ILBReplayExporter) {
	if exporter == nil {
		s.replayExporter.Store(nil)
		return
	}
	s.replayExporter.Store(&ilbReplayExporterHolder{exporter: exporter})
}

func resolveILBReplayExporter(s *ilbPolicyService, override ILBReplayExporter) ILBReplayExporter {
	if override != nil {
		return override
	}
	if holder := s.replayExporter.Load(); holder != nil && holder.exporter != nil {
		return holder.exporter
	}
	return s.svc.deps.ILBReplayExporter
}

func recordILBAutoresearchStatus(ctx context.Context, s *ilbPolicyService, status ILBAutoresearchStatus) {
	writeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), ilbStartupHydrateTimeout)
	defer cancel()
	s.ilbMu.Lock()
	defer s.ilbMu.Unlock()
	for range 2 {
		if err := s.syncILBStateLocked(writeCtx, "autoresearch"); err != nil {
			slog.WarnContext(ctx, "control: sync ILB state before recording autoresearch status failed", "error", err)
			return
		}
		cur := s.ilbState.Load()
		if cur == nil {
			return
		}
		next := *cur
		next.autoresearchStatus = ilbpolicy.CloneAutoresearchStatus(&status)
		if err := s.persistILBStateLocked(writeCtx, &next); err != nil {
			if ce, ok := AsControlError(err); ok && (ce.Code == ErrCodePreconditionFailed || ce.Code == ErrCodeStateConflict) {
				continue
			}
			slog.WarnContext(ctx, "control: persist ILB autoresearch status failed", "error", err)
			return
		}
		s.ilbState.Store(&next)
		s.ilbSync.record(s.svc.nowUTC(), "autoresearch")
		return
	}
}

func acquireAutoresearchLease(ctx context.Context, s *ilbPolicyService, ttl time.Duration) (func(), error) {
	holderID := workerlease.NewHolderID("ilb-autoresearch-manual")
	fence, err := s.svc.deps.Leases.AcquireNext(ctx, workerlease.KeyControlILBAutoresearch, holderID, s.svc.nowUTC().Add(ttl))
	if err != nil {
		if errors.Is(err, redisstore.ErrLeaseHeld) || errors.Is(err, redisstore.ErrFenceMismatch) || errors.Is(err, redisstore.ErrAlreadyExists) || errors.Is(err, domain.ErrFenceMismatch) {
			return nil, conflict(ErrCodeStateConflict, "another ILB autoresearch pass is already in progress", err)
		}
		return nil, translateError(err)
	}
	return func() {
		releaseCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), autoresearchLeaseReleaseWindow)
		defer cancel()
		if relErr := s.svc.deps.Leases.Release(releaseCtx, workerlease.KeyControlILBAutoresearch, holderID, fence); relErr != nil && !errors.Is(relErr, domain.ErrLeaseExpired) {
			slog.WarnContext(ctx, "control: release ILB autoresearch lease failed", "error", relErr)
		}
	}, nil
}

func prepareAutoresearchTrigger(ctx context.Context, s *ilbPolicyService, opts MutateOptions, req RunILBAutoresearchRequest) (bool, int64, ILBReplayExporter, ILBPolicyOptimizer, error) {
	dryRun := opts.DryRun || req.DryRun
	var wantRev int64
	if !dryRun {
		pre, err := parsePrecondition(opts.Precondition, false)
		if err != nil {
			return false, 0, nil, nil, err
		}
		wantRev = pre.revision
	}
	exporter := resolveILBReplayExporter(s, nil)
	if exporter == nil {
		return false, 0, nil, nil, newControlError(503, ErrCodeServiceUnavailable, "Service Unavailable", "ILB replay exporter is not configured", ErrILBReplayExporterNotConfigured)
	}
	optimizer := s.svc.deps.ILBPolicyOptimizer
	if optimizer == nil {
		return false, 0, nil, nil, newControlError(503, ErrCodeServiceUnavailable, "Service Unavailable", "ILB policy optimizer is not configured", ErrILBPolicyOptimizerNotConfigured)
	}
	_, baseRev, err := s.svc.loadActivePolicy(ctx)
	if err != nil {
		return false, 0, nil, nil, err
	}
	if !dryRun && baseRev != wantRev {
		return false, 0, nil, nil, preconditionFailed(fmt.Sprintf("policy revision %d != %d", baseRev, wantRev), nil)
	}
	return dryRun, baseRev, exporter, optimizer, nil
}

// TriggerILBAutoresearch executes one synchronous, bounded ILB autoresearch
// pass coordinated via workerlease.KeyControlILBAutoresearch.
func (s *ilbPolicyService) TriggerILBAutoresearch(ctx context.Context, opts MutateOptions, req RunILBAutoresearchRequest) (RunILBAutoresearchResponse, int64, error) {
	dryRun, baseRev, exporter, optimizer, err := prepareAutoresearchTrigger(ctx, s, opts, req)
	if err != nil {
		return RunILBAutoresearchResponse{}, 0, err
	}
	releaseLease, err := acquireAutoresearchLease(ctx, s, s.svc.cfg.ILBAutoresearch.Effective().TimeBudget+autoresearchLeaseSafetyMargin)
	if err != nil {
		return RunILBAutoresearchResponse{}, 0, err
	}
	defer releaseLease()
	if err := s.ReconcileILBPolicy(ctx); err != nil {
		return RunILBAutoresearchResponse{}, 0, translateError(err)
	}
	st := s.ilbState.Load()
	if st == nil {
		return RunILBAutoresearchResponse{}, 0, newControlError(503, ErrCodeServiceUnavailable, "Service Unavailable", "ILB policy state unavailable", nil)
	}
	res := ILBAutoresearchPassResult{SkippedReason: "shadow policy already staged"}
	var passErr error
	if dryRun || st.shadow == nil {
		stageShadow := func(stageCtx context.Context, rev int64, candidate ilb.PolicyConfig, effCfg ILBAutoresearchConfig) (string, error) {
			etag := fmt.Sprintf(`"rev-%d"`, rev)
			stageOpts := MutateOptions{Precondition: Precondition{IfMatch: &etag}, Reviewer: opts.Reviewer, Actor: opts.Actor, Scopes: opts.Scopes}
			stageReq := StageShadowILBPolicyRequest{Policy: candidate, MinObservations: effCfg.MinObservations, MinObservationWindowS: effCfg.MinObservationWindowS}
			staged, _, stageErr := s.StageShadowILBPolicy(stageCtx, stageOpts, stageReq)
			return staged.ShadowDigest, stageErr
		}
		res, passErr = ilbpolicy.RunAutoresearchPass(ctx, ilbpolicy.AutoresearchPassInput{
			Config: s.svc.cfg.ILBAutoresearch, Exporter: exporter, Optimizer: optimizer,
			Now: s.svc.nowUTC(), ActivePolicy: st.active.Policy(), ActiveDigest: st.activeDigest, BaseRev: baseRev, DryRun: dryRun, StageShadow: stageShadow,
		})
	}
	completedAt := s.svc.nowUTC()
	status := ilbpolicy.BuildAutoresearchStatus(completedAt, ilbpolicy.AutoresearchTriggerManual, res, passErr, dryRun)
	if !dryRun {
		recordILBAutoresearchStatus(ctx, s, status)
	}
	latestRev := baseRev
	if _, rev, revErr := s.svc.loadActivePolicy(ctx); revErr == nil {
		latestRev = rev
	}
	return ilbpolicy.BuildRunAutoresearchResponse(completedAt, status, res, dryRun, latestRev), latestRev, nil
}
