package main

import (
	"context"
	"fmt"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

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
	if _, err := entities.BackfillJobSecondaryIndexes(ctx, cfg.WorkflowConcurrencyMigrationScanBatchSize); err != nil {
		return report, err
	}
	if _, err := entities.BackfillRegistrationStatusIndexes(ctx, cfg.WorkflowConcurrencyMigrationScanBatchSize); err != nil {
		return report, err
	}
	return report, nil
}

func migrateLegacyWorkflowConcurrency(ctx context.Context, configPath string, pin redisstore.SlotClientProvider) (redisstore.JobConcurrencyMigrationReport, error) {
	cfg, err := loadControlPlaneFile(configPath)
	if err != nil {
		return redisstore.JobConcurrencyMigrationReport{}, err
	}
	return migrateLegacyWorkflowConcurrencyWithConfig(ctx, cfg, pin)
}
