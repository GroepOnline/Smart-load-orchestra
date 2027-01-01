package redisstore

import (
	"context"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore/drainindex"
)

// SystemDrainingIndexMigrationReport summarizes one idempotent backfill pass for {tenant:ctl-system}:idx:draining.
type SystemDrainingIndexMigrationReport = drainindex.SystemDrainingIndexMigrationReport

// PoolSystemLeasesMigrationReport summarizes one idempotent backfill pass for {pool:<pid>}:sys:<sid>:leases.
type PoolSystemLeasesMigrationReport = drainindex.PoolSystemLeasesMigrationReport

func (s *poolBacklogStore) drainOps() drainindex.Ops {
	return drainindex.Ops{
		Cmdable: s.store.pin.Cmdable, Scan: s.store.Scan, ChunkLimit: maxJobBatchLoadChunk, ErrBadInput: ErrBadInput,
		RunPrune: func(ctx context.Context, k []string, a []any) error {
			_, e := s.store.pin.Run(ctx, ControlSystemDrainingIndexPrune, k, a, s.store.writePin)
			return translateControl(e)
		},
		BackfillCompleted:    func(ctx context.Context, k string) (bool, error) { return poolIndexBackfillCompleted(ctx, s.store, k) },
		MarkBackfillComplete: func(ctx context.Context, k string) error { return markPoolIndexBackfillComplete(ctx, s.store, k) },
		CheckSystemID:        func(id string) error { return checkID("system", id) },
		SystemEntityKey:      func(id string) (string, error) { return EntitySlotKey(domain.KindSystem, id) },
		DrainingIndexKey:     SystemDrainingIndexKey, DrainingBackfillKey: SystemDrainingIndexBackfillCompleteKey,
		PoolLeasesKey: PoolLeasesKey, PoolSystemLeasesKey: PoolSystemLeasesKey, PoolAttemptKey: PoolAttemptKey, PoolSysLeasesBackfillKey: PoolSystemLeasesBackfillCompleteKey,
	}
}
func (s *poolBacklogStore) SyncSystemDrainingIndex(ctx context.Context, id string, st domain.SystemStatus, dl *time.Time) error {
	return drainindex.SyncSystemDrainingIndex(ctx, s.drainOps(), id, st, dl)
}
func (s *poolBacklogStore) ListDueDrainingSystemIDs(ctx context.Context, now time.Time, off, lim int) ([]string, error) {
	return drainindex.ListDueDrainingSystemIDs(ctx, s.drainOps(), now, off, lim)
}
func (s *poolBacklogStore) PruneSystemDrainingIDs(ctx context.Context, ids ...string) error {
	return drainindex.PruneSystemDrainingIDs(ctx, s.drainOps(), ids...)
}
func (s *poolBacklogStore) SystemDrainingIndexBackfillCompleted(ctx context.Context) (bool, error) {
	return drainindex.SystemDrainingIndexBackfillCompleted(ctx, s.drainOps(), &s.drainingBackfillReady)
}
func (s *poolBacklogStore) BackfillSystemDrainingIndex(ctx context.Context, lim int) (SystemDrainingIndexMigrationReport, error) {
	return drainindex.BackfillSystemDrainingIndex(ctx, s.drainOps(), &s.drainingBackfillReady, lim)
}
func (s *poolBacklogStore) BackfillPoolSystemLeasesIndex(ctx context.Context, p string, lim int) (PoolSystemLeasesMigrationReport, error) {
	return drainindex.BackfillPoolSystemLeasesIndex(ctx, s.drainOps(), p, lim)
}
func (s *poolBacklogStore) BackfillPoolSystemLeasesIndexes(ctx context.Context, lim int) (PoolSystemLeasesMigrationReport, error) {
	return drainindex.BackfillPoolSystemLeasesIndexes(ctx, s.drainOps(), lim)
}

// BackfillControlPlaneSecondaryIndexes populates all control-plane secondary indexes in bounded scan batches.
func (s *EntityStore) BackfillControlPlaneSecondaryIndexes(ctx context.Context, batchSize int) error {
	steps := []func() error{
		func() error { _, err := s.BackfillJobSecondaryIndexes(ctx, batchSize); return err },
		func() error { _, err := s.BackfillRegistrationStatusIndexes(ctx, batchSize); return err },
		func() error { _, err := s.BackfillPoolIndexes(ctx, batchSize); return err },
		func() error { _, err := s.BackfillSystemDrainingIndex(ctx, batchSize); return err },
		func() error { _, err := s.BackfillPoolSystemLeasesIndexes(ctx, batchSize); return err },
		func() error { _, err := s.BackfillApprovalSecondaryIndexes(ctx, batchSize); return err },
		func() error { _, err := s.BackfillTenantQuotaIndexes(ctx, batchSize); return err },
		func() error { _, err := s.BackfillEventSecondaryIndexes(ctx, batchSize); return err },
		func() error { _, err := s.BackfillEventTriggerIndexes(ctx, batchSize); return err },
		func() error { _, err := s.BackfillAttemptJobIndexes(ctx, batchSize); return err },
		func() error { _, err := s.BackfillAttemptActiveIndex(ctx, batchSize); return err },
		func() error { _, err := s.BackfillDecisionTraceCreatedIndex(ctx, batchSize); return err },
	}
	for _, step := range steps {
		if err := step(); err != nil {
			return err
		}
	}
	return nil
}
