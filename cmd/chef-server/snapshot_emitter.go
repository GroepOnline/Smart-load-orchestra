package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	controlsvc "github.com/GroepOnline/Smart-load-orchestra/internal/control"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	telemetryhttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/telemetry"
	"github.com/GroepOnline/Smart-load-orchestra/internal/telemetryapi"
	"github.com/GroepOnline/Smart-load-orchestra/internal/webhook"
)

const snapshotPushProvider = "orchestra"

var (
	errSnapshotCollectorUnavailable = errors.New("snapshot collector requires control and telemetry services")
	errSnapshotOverviewMissing      = errors.New("snapshot collector observed empty snapshot_cursor")
)

// fleetSnapshot matches the payload shape expected by ChefStatus
// orchestra-projection.ts and boundOrchestraPayload.
type fleetSnapshot struct {
	Overview  telemetryhttp.Overview        `json:"overview"`
	Systems   []domain.System               `json:"systems"`
	Pools     []domain.Pool                 `json:"pools"`
	Jobs      []domain.Job                  `json:"jobs"`
	Insights  []telemetryhttp.DecisionTrace `json:"insights"`
	Attempts  []telemetryhttp.ActiveAttempt `json:"attempts"`
	Total     int                           `json:"total"`
	Truncated bool                          `json:"truncated"`
}

type fleetControlReader interface {
	ListSystems(ctx context.Context, cursor string, limit int) (controlsvc.ListPage[domain.System], error)
	ListPools(ctx context.Context, cursor string, limit int) (controlsvc.ListPage[domain.Pool], error)
	ListJobs(ctx context.Context, filter controlsvc.JobListFilter, cursor string, limit int) (controlsvc.ListPage[domain.Job], error)
}

type fleetTelemetryReader interface {
	Overview(ctx context.Context) (telemetryhttp.Overview, error)
	ListILBInsights(ctx context.Context, cursor *string) ([]telemetryhttp.DecisionTrace, *string, error)
	ListAttempts(ctx context.Context, cursor *string) ([]telemetryhttp.ActiveAttempt, *string, error)
}

type telemetrySnapshotReader struct {
	svc *telemetryapi.Service
}

func (r telemetrySnapshotReader) Overview(ctx context.Context) (telemetryhttp.Overview, error) {
	return r.svc.Overview(ctx)
}

func (r telemetrySnapshotReader) ListILBInsights(ctx context.Context, cursor *string) ([]telemetryhttp.DecisionTrace, *string, error) {
	p, err := r.svc.ListILBInsights(ctx, cursor)
	if err != nil {
		return nil, nil, err
	}
	return p.Items, p.Next, nil
}

func (r telemetrySnapshotReader) ListAttempts(ctx context.Context, cursor *string) ([]telemetryhttp.ActiveAttempt, *string, error) {
	p, err := r.svc.ListAttempts(ctx, cursor)
	if err != nil {
		return nil, nil, err
	}
	return p.Items, p.Next, nil
}

type fleetSnapshotCollector struct {
	control   fleetControlReader
	telemetry fleetTelemetryReader
	migration *legacyWorkflowConcurrencyMigration
	maxItems  int
	pageLimit int
}

func newFleetSnapshotCollector(
	control fleetControlReader,
	telemetry fleetTelemetryReader,
	migration *legacyWorkflowConcurrencyMigration,
	maxItems int,
	pageLimit int,
) *fleetSnapshotCollector {
	if pageLimit < 1 {
		pageLimit = 1
	}
	if maxItems < 1 {
		maxItems = pageLimit
	}
	return &fleetSnapshotCollector{
		control:   control,
		telemetry: telemetry,
		migration: migration,
		maxItems:  maxItems,
		pageLimit: min(maxItems, pageLimit),
	}
}

func (c *fleetSnapshotCollector) Collect(ctx context.Context) (any, error) {
	if c == nil || c.control == nil || c.telemetry == nil {
		return nil, errSnapshotCollectorUnavailable
	}
	if c.migration != nil {
		if err := c.migration.incompleteErr(); err != nil {
			return nil, fmt.Errorf("snapshot collector deferred during migration: %w", err)
		}
	}
	var snap fleetSnapshot
	if err := c.collectTelemetry(ctx, &snap); err != nil {
		return nil, err
	}
	if err := c.collectControl(ctx, &snap); err != nil {
		return nil, err
	}
	return snap, nil
}

func (c *fleetSnapshotCollector) collectTelemetry(ctx context.Context, snap *fleetSnapshot) error {
	overview, err := c.telemetry.Overview(ctx)
	if err != nil {
		return fmt.Errorf("collect overview: %w", err)
	}
	if overview.SnapshotCursor == "" {
		return errSnapshotOverviewMissing
	}
	insights, insightTotal, insightTrunc, err := collectTelemetryPages(ctx, c.maxItems, c.telemetry.ListILBInsights)
	if err != nil {
		return fmt.Errorf("collect insights: %w", err)
	}
	attempts, attemptTotal, attemptTrunc, err := collectTelemetryPages(ctx, c.maxItems, c.telemetry.ListAttempts)
	if err != nil {
		return fmt.Errorf("collect attempts: %w", err)
	}
	snap.Overview = overview
	snap.Insights = insights
	snap.Attempts = attempts
	snap.Total += insightTotal + attemptTotal
	snap.Truncated = snap.Truncated || insightTrunc || attemptTrunc
	return nil
}

func (c *fleetSnapshotCollector) collectControl(ctx context.Context, snap *fleetSnapshot) error {
	systems, sysTotal, sysTrunc, err := collectControlPages(ctx, c.maxItems, c.pageLimit, c.control.ListSystems)
	if err != nil {
		return fmt.Errorf("collect systems: %w", err)
	}
	pools, poolTotal, poolTrunc, err := collectControlPages(ctx, c.maxItems, c.pageLimit, c.control.ListPools)
	if err != nil {
		return fmt.Errorf("collect pools: %w", err)
	}
	jobs, jobTotal, jobTrunc, err := collectControlPages(ctx, c.maxItems, c.pageLimit, func(callCtx context.Context, cursor string, limit int) (controlsvc.ListPage[domain.Job], error) {
		return c.control.ListJobs(callCtx, controlsvc.JobListFilter{}, cursor, limit)
	})
	if err != nil {
		return fmt.Errorf("collect jobs: %w", err)
	}
	snap.Systems = systems
	snap.Pools = pools
	snap.Jobs = jobs
	snap.Total += sysTotal + poolTotal + jobTotal
	snap.Truncated = snap.Truncated || sysTrunc || poolTrunc || jobTrunc
	return nil
}

func collectControlPages[T any](
	ctx context.Context,
	maxItems int,
	pageLimit int,
	fetch func(context.Context, string, int) (controlsvc.ListPage[T], error),
) ([]T, int, bool, error) {
	items := make([]T, 0)
	cursor := ""
	seen := map[string]struct{}{"": {}}
	maxPages := max(maxItems, 1)
	total := 0
	for pages := 0; pages < maxPages; pages++ {
		if err := ctx.Err(); err != nil {
			return nil, 0, false, err
		}
		page, err := fetch(ctx, cursor, pageLimit)
		if err != nil {
			return nil, 0, false, err
		}
		total += len(page.Items)
		remaining := maxItems - len(items)
		if remaining > 0 {
			if len(page.Items) > remaining {
				items = append(items, page.Items[:remaining]...)
				return items, total, true, nil
			}
			items = append(items, page.Items...)
		}
		if page.NextCursor == "" {
			return items, total, false, nil
		}
		if len(items) >= maxItems {
			return items, total, true, nil
		}
		if _, dup := seen[page.NextCursor]; dup {
			return nil, 0, false, fmt.Errorf("pagination cursor did not advance")
		}
		seen[page.NextCursor] = struct{}{}
		cursor = page.NextCursor
	}
	return nil, 0, false, fmt.Errorf("pagination exceeded page limit")
}

func collectTelemetryPages[T any](
	ctx context.Context,
	maxItems int,
	fetch func(context.Context, *string) ([]T, *string, error),
) ([]T, int, bool, error) {
	items := make([]T, 0)
	var cursor *string
	seen := make(map[string]struct{})
	maxPages := max(maxItems, 1)
	total := 0
	for pages := 0; pages < maxPages; pages++ {
		if err := ctx.Err(); err != nil {
			return nil, 0, false, err
		}
		pageItems, next, err := fetch(ctx, cursor)
		if err != nil {
			return nil, 0, false, err
		}
		total += len(pageItems)
		remaining := maxItems - len(items)
		if remaining > 0 {
			if len(pageItems) > remaining {
				items = append(items, pageItems[:remaining]...)
				return items, total, true, nil
			}
			items = append(items, pageItems...)
		}
		if next == nil || *next == "" {
			return items, total, false, nil
		}
		if len(items) >= maxItems {
			return items, total, true, nil
		}
		if _, dup := seen[*next]; dup {
			return nil, 0, false, fmt.Errorf("pagination cursor did not advance")
		}
		seen[*next] = struct{}{}
		nextCopy := *next
		cursor = &nextCopy
	}
	return nil, 0, false, fmt.Errorf("pagination exceeded page limit")
}

func newSnapshotEmitterFromConfig(cfg snapshotPushConfig) (*webhook.SnapshotEmitter, error) {
	if !cfg.Enabled {
		return webhook.NewSnapshotEmitter(webhook.SnapshotEmitterConfig{Enabled: false})
	}
	return webhook.NewSnapshotEmitter(webhook.SnapshotEmitterConfig{
		Enabled:               true,
		Endpoint:              cfg.Endpoint,
		Provider:              snapshotPushProvider,
		ScopeKey:              cfg.ScopeKey,
		SecretFiles:           cfg.SecretFiles,
		Secrets:               cfg.Secrets,
		FreshnessSeconds:      cfg.FreshnessSeconds,
		Timeout:               cfg.Timeout,
		MaxAttempts:           cfg.MaxAttempts,
		RetryPolicy:           cfg.RetryPolicy,
		Version:               version,
		AllowInsecureLoopback: cfg.AllowInsecureLoopback,
	})
}

func wireSnapshotPush(handlers *planeHandlers, cfg snapshotPushConfig) error {
	if handlers == nil || handlers.snapshotEmitter != nil || !cfg.Enabled {
		return nil
	}
	if handlers.snapshotCollector == nil {
		if handlers.controlService == nil || handlers.telemetryService == nil {
			return errSnapshotCollectorUnavailable
		}
		if handlers.controlMaxPageLimit < 1 {
			return fmt.Errorf("snapshot collector requires positive control max_page_limit")
		}
	}
	emitter, err := newSnapshotEmitterFromConfig(cfg)
	if err != nil {
		return err
	}
	handlers.snapshotEmitter = emitter
	handlers.snapshotPushInterval = cfg.Interval
	if handlers.snapshotCollector == nil {
		maxItems := cfg.MaxItems
		if maxItems < 1 {
			maxItems = handlers.controlMaxPageLimit
		}
		collector := newFleetSnapshotCollector(
			handlers.controlService,
			telemetrySnapshotReader{svc: handlers.telemetryService},
			handlers.controlMigration,
			maxItems,
			handlers.controlMaxPageLimit,
		)
		handlers.snapshotCollector = collector.Collect
	}
	return nil
}

func startSnapshotPushMaintenance(workers *backgroundWorkerGroup, logger *slog.Logger, handlers planeHandlers) {
	emitter := handlers.snapshotEmitter
	if workers == nil || emitter == nil || !emitter.Enabled() {
		return
	}
	interval := handlers.snapshotPushInterval
	collect := handlers.snapshotCollector
	if interval < time.Millisecond || collect == nil {
		if logger != nil {
			logger.Error("snapshot push worker disabled by invalid runtime config", "interval", interval, "collector_configured", collect != nil)
		}
		return
	}
	runOnce := func(ctx context.Context) {
		res, err := emitter.PushFromCollector(ctx, collect)
		if err != nil {
			if ctx.Err() != nil && errors.Is(err, ctx.Err()) {
				return
			}
			if logger != nil {
				logger.Warn("snapshot push pass failed", "error", err, "status_code", res.StatusCode, "sequence_id", res.SequenceID, "attempts", res.Attempts)
			}
			return
		}
		if logger != nil && !res.Skipped {
			logger.Debug("snapshot push delivered", "status_code", res.StatusCode, "sequence_id", res.SequenceID, "message_id", res.MessageID, "attempts", res.Attempts)
		}
	}
	workers.Go("snapshot_push", func(ctx context.Context) {
		runPeriodicWorker(ctx, interval, runOnce)
	})
}
