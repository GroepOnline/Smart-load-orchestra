package control

import (
	"context"
	"fmt"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/control/ilbpolicy"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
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
	if exporter == nil {
		exporter = s.svc.deps.ILBReplayExporter
	}
	if exporter == nil {
		res := ILBAutoresearchPassResult{SkippedReason: "replay exporter not configured"}
		if s.svc.cfg.ILBAutoresearch.Enabled {
			return res, ErrILBReplayExporterNotConfigured
		}
		return res, nil
	}
	optimizer := s.svc.deps.ILBPolicyOptimizer
	if optimizer == nil {
		return ILBAutoresearchPassResult{SkippedReason: "policy optimizer not configured"}, ErrILBPolicyOptimizerNotConfigured
	}
	if err := s.ReconcileILBPolicy(ctx); err != nil {
		return ILBAutoresearchPassResult{}, err
	}
	st := s.ilbState.Load()
	if st == nil {
		return ILBAutoresearchPassResult{SkippedReason: "ilb state unavailable"}, nil
	}
	if st.shadow != nil {
		return ILBAutoresearchPassResult{SkippedReason: "shadow policy already staged"}, nil
	}
	_, baseRev, err := s.svc.loadActivePolicy(ctx)
	if err != nil {
		return ILBAutoresearchPassResult{}, err
	}
	return ilbpolicy.RunAutoresearchPass(ctx, ilbpolicy.AutoresearchPassInput{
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
}
