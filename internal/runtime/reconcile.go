package runtime

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/clock"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/observability"
)

const (
	// Class A bounded startup timeout for the four-phase orphan reconciliation pass
	// when the caller does not supply an explicit deadline or timeout.
	// source: https://docs.docker.com/reference/api/engine/
	// checked: 2026-12-31
	defaultStartupReconcileTimeout = 30 * time.Second
)

// BoundaryReport summarizes orphan reconciliation outcomes for a single
// execution boundary.
type BoundaryReport struct {
	Boundary string
	Reaped   int
	Skipped  int
	Failed   int
	Err      error
}

// ReconcileReport summarizes one full four-boundary startup orphan
// reconciliation pass.
type ReconcileReport struct {
	StartedAt  time.Time
	Duration   time.Duration
	Containers BoundaryReport
	Cgroups    BoundaryReport
	Secrets    BoundaryReport
	Workspaces BoundaryReport
}

// Boundaries returns the four boundary reports in execution dependency order.
func (r ReconcileReport) Boundaries() [4]BoundaryReport {
	return [4]BoundaryReport{
		r.Containers,
		r.Cgroups,
		r.Secrets,
		r.Workspaces,
	}
}

// TotalReaped returns the total number of orphaned resources reaped across all
// four boundaries.
func (r ReconcileReport) TotalReaped() int {
	return r.Containers.Reaped + r.Cgroups.Reaped + r.Secrets.Reaped + r.Workspaces.Reaped
}

// TotalSkipped returns the total number of active or protected resources
// skipped across all four boundaries.
func (r ReconcileReport) TotalSkipped() int {
	return r.Containers.Skipped + r.Cgroups.Skipped + r.Secrets.Skipped + r.Workspaces.Skipped
}

// TotalFailed returns the total number of errors recorded across all four
// boundaries.
func (r ReconcileReport) TotalFailed() int {
	return r.Containers.Failed + r.Cgroups.Failed + r.Secrets.Failed + r.Workspaces.Failed
}

// Err returns the combined error across all four boundaries, or nil when all
// phases succeeded.
func (r ReconcileReport) Err() error {
	return errors.Join(r.Containers.Err, r.Cgroups.Err, r.Secrets.Err, r.Workspaces.Err)
}

// ContainerOrphanSweeper sweeps orphaned OCI containers during phase 1 of
// startup reconciliation. *MobyRootlessDriver implements it.
type ContainerOrphanSweeper interface {
	SweepOrphanContainers(ctx context.Context) (BoundaryReport, error)
}

// CgroupOrphanSweeper sweeps orphaned cgroup v2 leaf directories during phase 2
// of startup reconciliation. *CgroupV2Manager implements it.
type CgroupOrphanSweeper interface {
	SweepOrphanLeaves() (BoundaryReport, error)
}

// WorkspaceOrphanSweeper sweeps orphaned attempt workspace directories during
// phase 4 of startup reconciliation. *ExactRepoMaterializer implements it.
type WorkspaceOrphanSweeper interface {
	SweepOrphanWorkspacesReport() (BoundaryReport, error)
}

// StartupReconcilerConfig configures the four-boundary startup orphan
// reconciler. Nil sweepers and disabled secret sweeping are cleanly skipped.
type StartupReconcilerConfig struct {
	Containers      ContainerOrphanSweeper
	Cgroups         CgroupOrphanSweeper
	SweepSecrets    bool
	SecretTmpfsRoot string
	Workspaces      WorkspaceOrphanSweeper
	Timeout         time.Duration
	Clock           domain.Clock
	Logger          *slog.Logger
	Metrics         *observability.OrphanReconcileMetrics
}

// StartupReconciler coordinates ordered crash recovery across all four runner
// boundaries before attempt intake:
//  1. Moby containers (stops surviving container processes)
//  2. Cgroup v2 leaves (kills surviving namespace processes and removes leaves)
//  3. Secret directories (zeroes plaintext secret files and removes dirs)
//  4. Attempt workspaces (removes abandoned checkout trees)
type StartupReconciler struct {
	cfg StartupReconcilerConfig
}

// NewStartupReconciler returns a StartupReconciler configured by cfg.
func NewStartupReconciler(cfg StartupReconcilerConfig) *StartupReconciler {
	return &StartupReconciler{cfg: cfg}
}

// ProbeSandboxWithTimeout probes reg with an optional bounded timeout.
func ProbeSandboxWithTimeout(ctx context.Context, reg *SandboxRegistry, timeout time.Duration) error {
	if reg == nil {
		return nil
	}
	probeCtx, cancel := ctx, func() {}
	if timeout > 0 {
		probeCtx, cancel = context.WithTimeout(ctx, timeout)
	}
	defer cancel()
	return reg.Probe(probeCtx)
}

// RunStartupReconcile wires sandbox, materializer, secret tmpfs, and
// observability inputs into a StartupReconciler and executes it inside a traced
// observability worker when obs is non-nil.
func RunStartupReconcile(
	ctx context.Context,
	sandboxReg *SandboxRegistry,
	materializer *ExactRepoMaterializer,
	sweepSecrets bool,
	secretTmpfsRoot string,
	clk domain.Clock,
	obs *observability.Runtime,
) ReconcileReport {
	cfg := StartupReconcilerConfig{
		SweepSecrets:    sweepSecrets,
		SecretTmpfsRoot: secretTmpfsRoot,
		Clock:           clk,
	}
	if sandboxReg != nil {
		if moby := sandboxReg.MobyDriver(); moby != nil {
			cfg.Containers = moby
		}
		if cg := sandboxReg.CgroupManager(); cg != nil {
			cfg.Cgroups = cg
		}
	}
	if materializer != nil {
		cfg.Workspaces = materializer
	}
	if obs != nil {
		cfg.Logger = obs.Logger
		cfg.Metrics = obs.OrphanReconcile
	}
	reconciler := NewStartupReconciler(cfg)
	if obs == nil {
		return reconciler.Reconcile(ctx)
	}
	var report ReconcileReport
	_ = obs.RunTracedWorker(ctx, "runner_startup_reconcile", "runner.startup_reconcile", func(wCtx context.Context) error {
		report = reconciler.Reconcile(wCtx)
		if err := report.Err(); err != nil {
			observability.CaptureError(wCtx, err)
		}
		return nil
	})
	return report
}

func (r *StartupReconciler) now() time.Time {
	if r != nil && r.cfg.Clock != nil {
		return r.cfg.Clock.Now().UTC()
	}
	return clock.NowUTC()
}

func (r *StartupReconciler) boundedContext(ctx context.Context) (context.Context, context.CancelFunc) {
	if ctx == nil {
		ctx = context.Background()
	}
	timeout := r.cfg.Timeout
	if timeout <= 0 {
		if _, hasDeadline := ctx.Deadline(); hasDeadline {
			return ctx, func() {}
		}
		timeout = defaultStartupReconcileTimeout
	}
	return context.WithTimeout(ctx, timeout)
}

// Reconcile executes all four cleanup boundaries in strict dependency order,
// continuing past per-boundary failures, and records metrics, structured logs,
// and Sentry breadcrumbs.
func (r *StartupReconciler) Reconcile(ctx context.Context) ReconcileReport {
	started := r.now()
	report := ReconcileReport{
		StartedAt:  started,
		Containers: BoundaryReport{Boundary: observability.OrphanBoundaryContainers},
		Cgroups:    BoundaryReport{Boundary: observability.OrphanBoundaryCgroups},
		Secrets:    BoundaryReport{Boundary: observability.OrphanBoundarySecrets},
		Workspaces: BoundaryReport{Boundary: observability.OrphanBoundaryWorkspaces},
	}
	if r == nil {
		return report
	}

	sweepCtx, cancel := r.boundedContext(ctx)
	defer cancel()

	// Phase 1: Moby containers (must stop container processes before file deletion).
	if r.cfg.Containers != nil {
		report.Containers = r.runContainersPhase(sweepCtx)
	}

	// Phase 2: Cgroup v2 leaves (must kill surviving tasks before file deletion).
	if r.cfg.Cgroups != nil {
		report.Cgroups = r.runPhaseWithContext(sweepCtx, observability.OrphanBoundaryCgroups, r.cfg.Cgroups.SweepOrphanLeaves)
	}

	// Phase 3: Plaintext secret directories on tmpfs.
	if r.cfg.SweepSecrets {
		report.Secrets = r.runPhaseWithContext(sweepCtx, observability.OrphanBoundarySecrets, func() (BoundaryReport, error) {
			return SweepOrphanSecretDirs(r.cfg.SecretTmpfsRoot)
		})
	}

	// Phase 4: Attempt workspaces.
	if r.cfg.Workspaces != nil {
		report.Workspaces = r.runPhaseWithContext(sweepCtx, observability.OrphanBoundaryWorkspaces, r.cfg.Workspaces.SweepOrphanWorkspacesReport)
	}

	report.Duration = max(r.now().Sub(started), 0)
	r.recordTelemetry(ctx, report)
	return report
}

func (r *StartupReconciler) runContainersPhase(ctx context.Context) BoundaryReport {
	if err := ctx.Err(); err != nil {
		return BoundaryReport{
			Boundary: observability.OrphanBoundaryContainers,
			Failed:   1,
			Err:      err,
		}
	}
	res, err := r.cfg.Containers.SweepOrphanContainers(ctx)
	if res.Boundary == "" {
		res.Boundary = observability.OrphanBoundaryContainers
	}
	if err != nil && res.Err == nil {
		res.Err = err
	}
	if res.Err != nil && res.Failed == 0 {
		res.Failed = 1
	}
	return res
}

func (r *StartupReconciler) runPhaseWithContext(ctx context.Context, boundary string, fn func() (BoundaryReport, error)) BoundaryReport {
	if err := ctx.Err(); err != nil {
		return BoundaryReport{
			Boundary: boundary,
			Failed:   1,
			Err:      err,
		}
	}
	res, err := fn()
	if res.Boundary == "" {
		res.Boundary = boundary
	}
	if err != nil && res.Err == nil {
		res.Err = err
	}
	if res.Err != nil && res.Failed == 0 {
		res.Failed = 1
	}
	return res
}

func (r *StartupReconciler) recordTelemetry(ctx context.Context, report ReconcileReport) {
	if r.cfg.Metrics != nil {
		for _, b := range report.Boundaries() {
			r.cfg.Metrics.RecordBoundary(b.Boundary, b.Reaped, b.Failed)
		}
		r.cfg.Metrics.RecordDuration(report.Duration)
	}

	observability.AddBreadcrumb(ctx, "reconcile", "startup orphan reconciliation completed", map[string]any{
		"containers_reaped":  report.Containers.Reaped,
		"containers_skipped": report.Containers.Skipped,
		"containers_failed":  report.Containers.Failed,
		"cgroups_reaped":     report.Cgroups.Reaped,
		"cgroups_skipped":    report.Cgroups.Skipped,
		"cgroups_failed":     report.Cgroups.Failed,
		"secrets_reaped":     report.Secrets.Reaped,
		"secrets_skipped":    report.Secrets.Skipped,
		"secrets_failed":     report.Secrets.Failed,
		"workspaces_reaped":  report.Workspaces.Reaped,
		"workspaces_skipped": report.Workspaces.Skipped,
		"workspaces_failed":  report.Workspaces.Failed,
		"duration_ms":        report.Duration.Milliseconds(),
	})

	if r.cfg.Logger == nil {
		return
	}
	level := slog.LevelInfo
	if report.TotalFailed() > 0 {
		level = slog.LevelWarn
	}
	attrs := []slog.Attr{
		slog.Int("reaped_total", report.TotalReaped()),
		slog.Int("skipped_total", report.TotalSkipped()),
		slog.Int("failed_total", report.TotalFailed()),
		slog.Duration("duration", report.Duration),
		slog.Int("containers_reaped", report.Containers.Reaped),
		slog.Int("containers_skipped", report.Containers.Skipped),
		slog.Int("containers_failed", report.Containers.Failed),
		slog.Int("cgroups_reaped", report.Cgroups.Reaped),
		slog.Int("cgroups_skipped", report.Cgroups.Skipped),
		slog.Int("cgroups_failed", report.Cgroups.Failed),
		slog.Int("secrets_reaped", report.Secrets.Reaped),
		slog.Int("secrets_skipped", report.Secrets.Skipped),
		slog.Int("secrets_failed", report.Secrets.Failed),
		slog.Int("workspaces_reaped", report.Workspaces.Reaped),
		slog.Int("workspaces_skipped", report.Workspaces.Skipped),
		slog.Int("workspaces_failed", report.Workspaces.Failed),
	}
	if err := report.Err(); err != nil {
		attrs = append(attrs, slog.String("error", err.Error()))
	}
	r.cfg.Logger.LogAttrs(ctx, level, "startup orphan reconciliation completed", attrs...)
}
