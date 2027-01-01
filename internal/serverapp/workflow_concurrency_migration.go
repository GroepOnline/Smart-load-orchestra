package serverapp

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/problem"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

type legacyWorkflowConcurrencyMigration struct {
	mu       sync.RWMutex
	complete bool
	lastErr  error
	report   redisstore.JobConcurrencyMigrationReport
}

func (m *legacyWorkflowConcurrencyMigration) incompleteErr() error {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.complete {
		return nil
	}
	if m.lastErr != nil {
		return fmt.Errorf("workflow_concurrency_migration_incomplete: %w", m.lastErr)
	}
	return errors.New("workflow_concurrency_migration_incomplete: migration pending")
}

func (m *legacyWorkflowConcurrencyMigration) succeed(report redisstore.JobConcurrencyMigrationReport) {
	m.mu.Lock()
	m.complete = true
	m.lastErr = nil
	m.report = report
	m.mu.Unlock()
}

func (m *legacyWorkflowConcurrencyMigration) fail(err error) {
	m.mu.Lock()
	m.lastErr = err
	m.mu.Unlock()
}

func (m *legacyWorkflowConcurrencyMigration) run(ctx context.Context, cfg controlPlaneFile, pin redisstore.SlotClientProvider, logger *slog.Logger) {
	for {
		report, err := migrateLegacyWorkflowConcurrencyWithConfig(ctx, cfg, pin)
		if err == nil {
			m.succeed(report)
			logger.LogAttrs(ctx, slog.LevelInfo, "legacy workflow concurrency migration complete",
				slog.Int("scanned_jobs", report.ScannedJobs),
				slog.Int("occupancy_keys", report.OccupancyKeys),
				slog.Int("migrated_groups", report.MigratedGroups),
				slog.Int("migrated_legacy_keys", report.MigratedLegacyKeys),
			)
			return
		}
		m.fail(err)
		logger.Warn("legacy workflow concurrency migration incomplete", "error", err)
		timer := time.NewTimer(time.Duration(cfg.WorkflowConcurrencyMigrationRetryMS) * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

func (m *legacyWorkflowConcurrencyMigration) wrap(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := m.incompleteErr(); err != nil {
			problem.WriteForRequest(w, r, problem.Problem{
				Status: http.StatusServiceUnavailable,
				Title:  http.StatusText(http.StatusServiceUnavailable),
				Detail: "workflow_concurrency_migration_incomplete",
				Code:   "ERR_SERVICE_UNAVAILABLE",
			})
			return
		}
		next.ServeHTTP(w, r)
	})
}

func migrateLegacyWorkflowConcurrencyWithConfig(ctx context.Context, cfg controlPlaneFile, pin redisstore.SlotClientProvider) (redisstore.JobConcurrencyMigrationReport, error) {
	var report redisstore.JobConcurrencyMigrationReport
	if pin == nil {
		return report, fmt.Errorf("control plane requires a Valkey durability pin")
	}
	writePin := redisstore.Pin{Local: cfg.WaitAOF.Local, Replicas: cfg.WaitAOF.Replicas, Timeout: time.Duration(cfg.WaitAOF.TimeoutMS) * time.Millisecond}
	entities, err := redisstore.NewEntityStore(pin, systemClock{}, writePin)
	if err != nil {
		return report, err
	}
	report, err = entities.MigrateLegacyJobConcurrency(ctx, cfg.WorkflowConcurrencyMigrationScanBatchSize)
	if err != nil {
		return report, err
	}
	if err := entities.BackfillControlPlaneSecondaryIndexes(ctx, cfg.WorkflowConcurrencyMigrationScanBatchSize); err != nil {
		return report, err
	}
	return report, nil
}
