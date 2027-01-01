package serverapp

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"time"

	controlsvc "github.com/GroepOnline/Smart-load-orchestra/internal/control"
	"github.com/GroepOnline/Smart-load-orchestra/internal/observability"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/retention"
	"github.com/GroepOnline/Smart-load-orchestra/internal/telemetryapi"
	"github.com/GroepOnline/Smart-load-orchestra/internal/webhook"
	"github.com/GroepOnline/Smart-load-orchestra/internal/workerlease"
)

// backgroundWorkerGroup coordinates a set of named background goroutines under
// a shared derived context so shutdown can cancel and await all workers within
// a bounded drain deadline.
type backgroundWorkerGroup struct {
	ctx     context.Context
	cancel  context.CancelFunc
	wg      sync.WaitGroup
	logger  *slog.Logger
	tracker *observability.ErrorTracker

	mu     sync.Mutex
	closed bool
	nextID uint64
	active map[uint64]string
}

func newBackgroundWorkerGroup(parent context.Context) *backgroundWorkerGroup {
	if parent == nil {
		parent = context.Background()
	}
	ctx, cancel := context.WithCancel(parent)
	return &backgroundWorkerGroup{
		ctx:    ctx,
		cancel: cancel,
		active: make(map[uint64]string),
	}
}

func (g *backgroundWorkerGroup) setObservability(logger *slog.Logger, tracker *observability.ErrorTracker) {
	if g == nil {
		return
	}
	g.logger = logger
	g.tracker = tracker
}

// Go starts fn in a tracked goroutine using the group's derived context,
// wrapped with Sentry hub scoping and panic recovery.
func (g *backgroundWorkerGroup) Go(name string, fn func(context.Context)) {
	if g == nil || fn == nil {
		return
	}
	workerName := strings.TrimSpace(name)
	if workerName == "" {
		workerName = "worker"
	}
	g.mu.Lock()
	if g.closed {
		g.mu.Unlock()
		return
	}
	g.nextID++
	id := g.nextID
	g.active[id] = workerName
	g.wg.Add(1)
	g.mu.Unlock()
	go func() {
		defer func() {
			g.mu.Lock()
			delete(g.active, id)
			g.mu.Unlock()
			g.wg.Done()
		}()
		observability.RunWorker(g.ctx, g.tracker, g.logger, workerName, fn)
	}()
}

// Shutdown cancels the worker context and waits for all tracked goroutines to
// exit or for drain to expire.
func (g *backgroundWorkerGroup) Shutdown(drain context.Context) error {
	if g == nil {
		return nil
	}
	if drain == nil {
		drain = context.Background()
	}
	g.mu.Lock()
	g.closed = true
	g.mu.Unlock()
	g.cancel()

	done := make(chan struct{})
	go func() {
		g.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		return nil
	default:
	}

	select {
	case <-done:
		return nil
	case <-drain.Done():
		active := g.activeWorkerNames()
		if len(active) == 0 {
			return fmt.Errorf("background worker shutdown timed out: %w", drain.Err())
		}
		return fmt.Errorf("background worker shutdown timed out with active workers [%s]: %w", strings.Join(active, ", "), drain.Err())
	}
}

func (g *backgroundWorkerGroup) activeWorkerNames() []string {
	g.mu.Lock()
	defer g.mu.Unlock()
	if len(g.active) == 0 {
		return nil
	}
	names := make([]string, 0, len(g.active))
	for _, name := range g.active {
		names = append(names, name)
	}
	slices.Sort(names)
	return names
}

func (g *backgroundWorkerGroup) shutdownWithDrain(parent context.Context, timeout time.Duration, logger *slog.Logger, errOut *error) {
	drain, cancel := drainContext(parent, timeout)
	defer cancel()
	var prevErr error
	if errOut != nil {
		prevErr = *errOut
	}
	err := shutdownWorkerGroup(drain, g, logger, prevErr)
	if errOut != nil {
		*errOut = err
	}
}

func shutdownWorkerGroup(drain context.Context, g *backgroundWorkerGroup, logger *slog.Logger, prevErr error) error {
	if err := g.Shutdown(drain); err != nil {
		if logger != nil {
			logger.Error("background worker shutdown failed", "error", err, "active_workers", g.activeWorkerNames())
		}
		if g != nil && g.tracker != nil {
			errCtx, _ := g.tracker.ContextWithWorkerHub(drain, "background_worker_shutdown")
			observability.AddBreadcrumb(errCtx, "worker", "background worker shutdown timed out", map[string]any{"active_workers": g.activeWorkerNames()})
			observability.CaptureError(errCtx, err)
		}
		return errors.Join(prevErr, err)
	}
	return prevErr
}

func startLegacyMigrationWorker(ctx context.Context, cfg controlPlaneFile, pin redisstore.SlotClientProvider, logger *slog.Logger, tracker *observability.ErrorTracker) (*legacyWorkflowConcurrencyMigration, *backgroundWorkerGroup) {
	migration := &legacyWorkflowConcurrencyMigration{}
	workers := newBackgroundWorkerGroup(ctx)
	workers.setObservability(logger, tracker)
	workers.Go("legacy_workflow_concurrency_migration", func(workerCtx context.Context) {
		migration.run(workerCtx, cfg, pin, logger)
	})
	return migration, workers
}

func startServeMaintenanceWorkers(ctx context.Context, logger *slog.Logger, tracker *observability.ErrorTracker, handlers planeHandlers) *backgroundWorkerGroup {
	workers := newBackgroundWorkerGroup(ctx)
	workers.setObservability(logger, tracker)
	var migCheck func() error
	if handlers.controlMigration != nil {
		migCheck = handlers.controlMigration.incompleteErr
	}
	startMutationJournalMaintenance(workers, logger, handlers)
	if c := handlers.eventTriggerConsumer; c != nil {
		c.Configure(logger, migCheck)
		workers.Go("event_trigger_stream_consumer", func(ctx context.Context) { _ = c.Run(ctx) })
	}
	startControlBacklogDispatcher(workers, logger, handlers)
	startScheduleTickerMaintenance(workers, logger, handlers)
	startILBPolicyWorkers(workers, logger, handlers)
	startNodeReaperMaintenance(workers, logger, handlers)
	startSnapshotPushMaintenance(workers, logger, handlers)
	if s := handlers.retentionSweeper; s != nil && (handlers.control != nil || handlers.controlService != nil || (handlers.node == nil && handlers.telemetry == nil)) && s.Ready(logger) {
		s.Configure(logger, migCheck)
		s.SetFenceGuard(workerlease.NewFenceGuard(handlers.workerLeaseStore, handlers.workerLeaseMetrics, logger, "retention_maintenance"))
		runLeasedPeriodicWorker(workers, "retention_maintenance", workerlease.KeyControlRetention, s.Interval(), handlers.workerLeaseWindow, handlers.workerLeaseStore, logger, s.RunPass, handlers.workerLeaseMetrics)
	}
	return workers
}

func initSharedPlaneStores(handlers *planeHandlers, cfg controlPlaneFile, pin redisstore.SlotClientProvider, controlMounted bool) error {
	if handlers == nil || pin == nil {
		return nil
	}
	clock := systemClock{}
	writePin := redisstore.Pin{Local: cfg.WaitAOF.Local, Replicas: cfg.WaitAOF.Replicas, Timeout: time.Duration(cfg.WaitAOF.TimeoutMS) * time.Millisecond}
	leases, err := redisstore.NewExclusiveLeaseStore(pin, clock, writePin)
	if err != nil {
		return err
	}
	entities, err := redisstore.NewEntityStore(pin, clock, writePin)
	if err != nil {
		return err
	}
	seqAlloc, err := webhook.NewValkeySequenceAllocator(pin, writePin)
	if err != nil {
		return err
	}
	handlers.workerLeaseStore = leases
	handlers.workerLeaseWindow = time.Duration(*cfg.ScheduleLeaseTTLMS) * time.Millisecond
	handlers.snapshotEntityStore = entities
	handlers.snapshotSeqAllocator = seqAlloc
	handlers.controlMaxPageLimit = cfg.MaxPageLimit
	if controlMounted {
		handlers.retentionSweeper = retention.NewSweeper(entities, pin, writePin, cfg.Retention.WorkerConfig(), handlers.retentionMetrics, clock)
	}
	return nil
}

func resolveWorkerLeaseWindow(_ time.Duration, configured time.Duration) time.Duration {
	if configured >= time.Millisecond {
		return configured
	}
	return time.Duration(defaultScheduleLeaseWindowMS) * time.Millisecond
}

func runLeasedPeriodicWorker(workers *backgroundWorkerGroup, name, leaseKey string, interval, leaseWindow time.Duration, leaseStore workerlease.LeaseStore, logger *slog.Logger, pass func(context.Context), metrics ...*workerlease.Metrics) {
	runLeasedEventWorker(workers, name, leaseKey, interval, nil, leaseWindow, leaseStore, logger, pass, metrics...)
}

func runPeriodicWorker(ctx context.Context, interval time.Duration, pass func(context.Context)) {
	workerlease.RunEventLoop(ctx, interval, nil, pass)
}

func deferForControlMigration(migration *legacyWorkflowConcurrencyMigration, logger *slog.Logger, worker string) bool {
	if migration == nil {
		return false
	}
	if err := migration.incompleteErr(); err != nil {
		if logger != nil {
			logger.Warn(worker+" deferred until legacy workflow concurrency migration completes", "error", err)
		}
		return true
	}
	return false
}

type guardedMaintenanceStep struct {
	failMsg string
	run     func(context.Context) error
}

func runGuardedMaintenanceSteps(ctx context.Context, validateFence func(context.Context) error, logger *slog.Logger, steps []guardedMaintenanceStep) {
	for _, step := range steps {
		if !workerlease.CheckGuard(ctx, validateFence) {
			return
		}
		if err := step.run(ctx); err != nil {
			logger.Warn(step.failMsg, "error", err)
		}
	}
}

func startMutationJournalMaintenance(workers *backgroundWorkerGroup, logger *slog.Logger, handlers planeHandlers) {
	svc := handlers.controlService
	if svc == nil || workers == nil {
		return
	}
	interval := handlers.controlMaintenanceInterval
	batch := handlers.controlMaintenanceBatchSize
	if interval < time.Millisecond || batch < 1 {
		logger.Error("mutation journal maintenance disabled by invalid runtime config", "interval", interval, "batch_size", batch)
		return
	}
	validateFence := workerlease.NewFenceGuard(handlers.workerLeaseStore, handlers.workerLeaseMetrics, logger, "mutation_journal_maintenance")
	steps := []guardedMaintenanceStep{
		{failMsg: "mutation journal publish pass failed", run: func(ctx context.Context) error { _, err := svc.PublishMutationJournals(ctx, batch); return err }},
		{failMsg: "mutation journal reap pass failed", run: func(ctx context.Context) error { _, err := svc.ReapMutationJournals(ctx, batch); return err }},
		{failMsg: "workflow concurrency reconciliation pass failed", run: func(ctx context.Context) error { _, err := svc.ReconcileWorkflowConcurrency(ctx, batch); return err }},
		{failMsg: "matrix group reconciliation pass failed", run: func(ctx context.Context) error { _, err := svc.ReconcileMatrixGroups(ctx, batch); return err }},
		{failMsg: "job dependency reconciliation pass failed", run: func(ctx context.Context) error { _, err := svc.ReconcileJobDependencies(ctx, batch); return err }},
		{failMsg: "job retry sweep pass failed", run: func(ctx context.Context) error { _, err := svc.SweepDueRetries(ctx, batch); return err }},
	}
	runOnce := func(ctx context.Context) {
		if deferForControlMigration(handlers.controlMigration, logger, "control maintenance") {
			return
		}
		runGuardedMaintenanceSteps(ctx, validateFence, logger, steps)
	}
	runLeasedPeriodicWorker(workers, "mutation_journal_maintenance", workerlease.KeyControlMaintenance, interval, handlers.workerLeaseWindow, handlers.workerLeaseStore, logger, runOnce, handlers.workerLeaseMetrics)
}

func startNodeReaperMaintenance(workers *backgroundWorkerGroup, logger *slog.Logger, handlers planeHandlers) {
	svc := handlers.nodeService
	if svc == nil || workers == nil {
		return
	}
	interval := handlers.nodeReaperInterval
	batch := handlers.nodeReaperBatchSize
	if interval < time.Millisecond || batch < 1 {
		logger.Error("node reaper disabled by invalid runtime config", "interval", interval, "batch_size", batch)
		return
	}
	validateFence := workerlease.NewFenceGuard(handlers.workerLeaseStore, handlers.workerLeaseMetrics, logger, "node_reaper_maintenance")
	runOnce := func(ctx context.Context) {
		if deferForControlMigration(handlers.controlMigration, logger, "node maintenance") {
			return
		}
		if !workerlease.CheckGuard(ctx, validateFence) {
			return
		}
		if _, err := svc.ReapExpiredLeases(ctx); err != nil {
			logger.Warn("node lease reaper pass failed", "error", err)
		}
		if !workerlease.CheckGuard(ctx, validateFence) {
			return
		}
		if _, err := svc.ReconcileBudgetActions(ctx, interval); err != nil {
			logger.Warn("node budget action pass failed", "error", err)
		}
	}
	runLeasedPeriodicWorker(workers, "node_reaper_maintenance", workerlease.KeyNodeReaper, interval, handlers.workerLeaseWindow, handlers.workerLeaseStore, logger, runOnce, handlers.workerLeaseMetrics)
}

func startControlBacklogDispatcher(workers *backgroundWorkerGroup, logger *slog.Logger, handlers planeHandlers) {
	svc := handlers.controlService
	if svc == nil || workers == nil {
		return
	}
	interval := max(handlers.controlMaintenanceInterval, 5*time.Second)
	if handlers.controlMaintenanceInterval >= time.Millisecond {
		interval = handlers.controlMaintenanceInterval
	}
	validateFence := workerlease.NewFenceGuard(handlers.workerLeaseStore, handlers.workerLeaseMetrics, logger, "control_backlog_dispatcher")
	workers.Go("control_backlog_wake_sync", svc.RunBacklogWakeSync)
	runLeasedEventWorker(workers, "control_backlog_dispatcher", workerlease.KeyControlBacklog, interval, svc.BacklogWakeChan(), handlers.workerLeaseWindow, handlers.workerLeaseStore, logger, func(ctx context.Context) {
		if handlers.controlMigration != nil && handlers.controlMigration.incompleteErr() != nil {
			return
		}
		if !workerlease.CheckGuard(ctx, validateFence) {
			return
		}
		if _, err := svc.DrainBacklog(ctx); err != nil && logger != nil {
			logger.Warn("control backlog drain pass failed", "error", err)
		}
	}, handlers.workerLeaseMetrics)
}

func runLeasedEventWorker(workers *backgroundWorkerGroup, name, leaseKey string, fallbackInterval time.Duration, wakeCh <-chan struct{}, leaseWindow time.Duration, leaseStore workerlease.LeaseStore, logger *slog.Logger, pass func(context.Context), metrics ...*workerlease.Metrics) {
	if workers == nil || pass == nil || fallbackInterval < time.Millisecond {
		return
	}
	if leaseStore == nil {
		workers.Go(name, func(ctx context.Context) {
			if wakeCh == nil {
				runPeriodicWorker(ctx, fallbackInterval, pass)
				return
			}
			workerlease.RunEventLoop(ctx, fallbackInterval, wakeCh, pass)
		})
		return
	}
	coord, err := workerlease.New(leaseStore, workerlease.Config{
		Key: leaseKey, HolderID: workerlease.NewHolderID("chef-server"),
		LeaseWindow: resolveWorkerLeaseWindow(fallbackInterval, leaseWindow), Clock: systemClock{}, Logger: logger,
		Metrics: workerlease.FirstMetrics(metrics...),
	})
	if err != nil {
		if logger != nil {
			logger.Error("worker lease initialization failed", "worker", name, "lease_key", leaseKey, "error", err)
		}
		return
	}
	workers.Go(name, func(ctx context.Context) { coord.RunEventLoop(ctx, fallbackInterval, wakeCh, pass) })
}

func startILBPolicyWorkers(workers *backgroundWorkerGroup, logger *slog.Logger, handlers planeHandlers) {
	svc := handlers.controlService
	if svc == nil || workers == nil {
		return
	}
	workers.Go("ilb_policy_sync", func(ctx context.Context) {
		svc.RunILBPolicySync(ctx)
	})
	validateFence := workerlease.NewFenceGuard(handlers.workerLeaseStore, handlers.workerLeaseMetrics, logger, "ilb_slo_watchdog")
	runWatchdog := func(ctx context.Context) {
		if deferForControlMigration(handlers.controlMigration, logger, "ilb slo watchdog") {
			return
		}
		if !workerlease.CheckGuard(ctx, validateFence) {
			return
		}
		rolledBack, reason, err := svc.EvaluateILBSLOWatchdog(ctx)
		if err != nil {
			logger.Warn("ilb slo watchdog pass failed", "error", err)
			return
		}
		if rolledBack {
			logger.Warn("ilb slo watchdog executed automatic rollback", "reason", reason)
		}
	}
	runLeasedPeriodicWorker(workers, "ilb_slo_watchdog", workerlease.KeyControlILBWatchdog, svc.ILBWatchdogInterval(), handlers.workerLeaseWindow, handlers.workerLeaseStore, logger, runWatchdog, handlers.workerLeaseMetrics)
	startILBAutoresearchWorker(workers, logger, handlers)
}

func startILBAutoresearchWorker(workers *backgroundWorkerGroup, logger *slog.Logger, handlers planeHandlers) {
	svc := handlers.controlService
	if svc == nil || workers == nil || !svc.ILBAutoresearchEnabled() {
		return
	}
	var exporter controlsvc.ILBReplayExporter
	if telemetrySvc := handlers.telemetryService; telemetrySvc != nil {
		exporter = controlsvc.ILBReplayExporterFunc(func(ctx context.Context, w io.Writer, params controlsvc.ILBReplayExportParams) (int, error) {
			summary, err := telemetrySvc.ExportReplayBundle(ctx, w, telemetryapi.ReplayExportFilter{
				SinceMs: params.SinceMs, UntilMs: params.UntilMs, MaxEvents: params.MaxEvents,
			})
			return summary.Total, err
		})
	}
	validateFence := workerlease.NewFenceGuard(handlers.workerLeaseStore, handlers.workerLeaseMetrics, logger, "ilb_autoresearch")
	runAutoresearch := func(ctx context.Context) {
		if deferForControlMigration(handlers.controlMigration, logger, "ilb autoresearch") {
			return
		}
		if !workerlease.CheckGuard(ctx, validateFence) {
			return
		}
		res, err := svc.RunILBAutoresearchPass(ctx, exporter)
		if err != nil {
			logger.Warn("ilb autoresearch pass failed", "error", err)
			return
		}
		if res.Staged {
			logger.Info("ilb autoresearch staged verified shadow policy",
				"shadow_digest", res.ShadowDigest, "exported_records", res.ExportedRecords,
				"iterations", res.IterationsRun, "baseline_score", res.BaselineScore, "best_score", res.BestScore)
		}
	}
	runLeasedPeriodicWorker(workers, "ilb_autoresearch", workerlease.KeyControlILBAutoresearch, svc.ILBAutoresearchInterval(), handlers.workerLeaseWindow, handlers.workerLeaseStore, logger, runAutoresearch, handlers.workerLeaseMetrics)
}
