package reaperdrainindex

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

// IndexReader abstracts the same-slot {tenant:ctl-system}:idx:draining index
// reads and atomic stale-entry pruning used by the drain reaper.
type IndexReader interface {
	SystemDrainingIndexBackfillCompleted(ctx context.Context) (bool, error)
	ListDueDrainingSystemIDs(ctx context.Context, now time.Time, offset, limit int) ([]string, error)
	LoadSystemsBatch(ctx context.Context, ids []string) ([]redisstore.LoadedEntity, error)
	PruneSystemDrainingIDs(ctx context.Context, systemIDs ...string) error
}

// ScanFunc scans one page of canonical system entities during pre-backfill fallback.
type ScanFunc func(ctx context.Context, cursor string, limit int) ([]json.RawMessage, string, error)

// ReapFunc reaps active leases for one due draining system.
type ReapFunc func(ctx context.Context, sys domain.System) (int64, error)

// Run executes one drain-reaper pass. When idx is non-nil and its startup
// backfill marker is present, it queries only due systems from the draining
// index; otherwise it falls back to scanning canonical system entities.
func Run(ctx context.Context, now time.Time, pageLimit int, idx IndexReader, scan ScanFunc, reapOne ReapFunc) (int64, error) {
	if idx != nil {
		ready, err := idx.SystemDrainingIndexBackfillCompleted(ctx)
		if err != nil {
			return 0, fmt.Errorf("nodeapi: check draining system index backfill: %w", err)
		}
		if ready {
			return runIndexed(ctx, idx, now, max(pageLimit, 1), reapOne)
		}
	}
	return runScan(ctx, now, pageLimit, scan, reapOne)
}

func runIndexed(ctx context.Context, idx IndexReader, now time.Time, pageLimit int, reapOne ReapFunc) (int64, error) {
	var (
		total    int64
		passErr  error
		staleIDs []string
	)
	for offset := 0; ; {
		ids, err := idx.ListDueDrainingSystemIDs(ctx, now, offset, pageLimit)
		if err != nil {
			passErr = errors.Join(passErr, fmt.Errorf("nodeapi: list due draining systems: %w", err))
			break
		}
		if len(ids) == 0 {
			break
		}
		pageTotal, pageStale, pageErr := reapBatch(ctx, idx, ids, now, reapOne)
		total += pageTotal
		staleIDs = append(staleIDs, pageStale...)
		passErr = errors.Join(passErr, pageErr)
		if len(ids) < pageLimit {
			break
		}
		offset += len(ids)
	}
	if len(staleIDs) > 0 {
		// Best-effort lazy pruning: stale members are already skipped, so a
		// transient prune failure must not fail the reaper pass.
		_ = idx.PruneSystemDrainingIDs(ctx, staleIDs...)
	}
	return total, passErr
}

func reapBatch(ctx context.Context, idx IndexReader, ids []string, now time.Time, reapOne ReapFunc) (int64, []string, error) {
	loaded, err := idx.LoadSystemsBatch(ctx, ids)
	if err != nil {
		return 0, nil, fmt.Errorf("nodeapi: load due draining systems: %w", err)
	}
	if len(loaded) != len(ids) {
		return 0, nil, fmt.Errorf("nodeapi: unexpected draining system batch count %d for %d ids", len(loaded), len(ids))
	}
	var (
		total    int64
		staleIDs []string
		batchErr error
	)
	for i, entry := range loaded {
		id := ids[i]
		if !entry.Found {
			staleIDs = append(staleIDs, id)
			continue
		}
		var sys domain.System
		if decErr := json.Unmarshal(entry.Payload, &sys); decErr != nil {
			batchErr = errors.Join(batchErr, fmt.Errorf("nodeapi: decode system for drain reaper: %w", decErr))
			continue
		}
		if sys.Status != domain.SystemDraining || sys.DrainDeadlineAt == nil {
			staleIDs = append(staleIDs, id)
			continue
		}
		if now.Before(*sys.DrainDeadlineAt) || sys.PoolID == "" || sys.ID == "" {
			continue
		}
		reaped, reapErr := reapOne(ctx, sys)
		total += reaped
		batchErr = errors.Join(batchErr, reapErr)
	}
	return total, staleIDs, batchErr
}

func runScan(ctx context.Context, now time.Time, pageLimit int, scan ScanFunc, reapOne ReapFunc) (int64, error) {
	var (
		total   int64
		passErr error
	)
	cursor := ""
	for {
		items, next, err := scan(ctx, cursor, pageLimit)
		if err != nil {
			passErr = errors.Join(passErr, fmt.Errorf("nodeapi: scan systems for drain reaper: %w", err))
			break
		}
		for _, raw := range items {
			var sys domain.System
			if err := json.Unmarshal(raw, &sys); err != nil {
				passErr = errors.Join(passErr, fmt.Errorf("nodeapi: decode system for drain reaper: %w", err))
				continue
			}
			if sys.Status != domain.SystemDraining || sys.DrainDeadlineAt == nil || now.Before(*sys.DrainDeadlineAt) || sys.PoolID == "" || sys.ID == "" {
				continue
			}
			reaped, err := reapOne(ctx, sys)
			total += reaped
			passErr = errors.Join(passErr, err)
		}
		if next == "" {
			break
		}
		cursor = next
	}
	return total, passErr
}
