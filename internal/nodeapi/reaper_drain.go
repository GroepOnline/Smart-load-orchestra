package nodeapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

type drainingSystemIndexStore interface {
	IsSystemDrainingIndexReady(ctx context.Context) (bool, error)
	ListDueDrainingSystemIDs(ctx context.Context, now time.Time, offset int64, limit int) ([]string, error)
	LoadSystemsBatch(ctx context.Context, ids []string) ([]redisstore.LoadedEntity, error)
	PruneDrainingSystemIDs(ctx context.Context, systemIDs ...string) error
}

func (s *drainReconciliationService) reapDrainingSystemLeases(ctx context.Context) (int64, error) {
	now := s.svc.deps.Clock.Now().UTC()
	if idxStore, ok := s.svc.deps.Entities.(drainingSystemIndexStore); ok {
		ready := s.drainingIndexReady.Load()
		if !ready {
			var err error
			ready, err = idxStore.IsSystemDrainingIndexReady(ctx)
			if err != nil {
				return 0, fmt.Errorf("nodeapi: check draining system index readiness: %w", err)
			}
			if ready {
				s.drainingIndexReady.Store(true)
			}
		}
		if ready {
			return s.reapDrainingSystemLeasesIndexed(ctx, idxStore, now)
		}
	}
	return s.reapDrainingSystemLeasesScan(ctx, now)
}

func (s *drainReconciliationService) reapDrainingSystemLeasesIndexed(ctx context.Context, idxStore drainingSystemIndexStore, now time.Time) (int64, error) {
	var (
		total    int64
		passErr  error
		staleIDs []string
		offset   int64
	)
	pageSize := max(s.svc.cfg.ChannelPageLimit, 64)
	for {
		dueIDs, err := idxStore.ListDueDrainingSystemIDs(ctx, now, offset, pageSize)
		if err != nil {
			passErr = errors.Join(passErr, fmt.Errorf("nodeapi: list due draining systems: %w", err))
			break
		}
		if len(dueIDs) == 0 {
			break
		}
		pageTotal, pageStale, pageErr := s.reapDueDrainingSystemBatch(ctx, idxStore, dueIDs, now)
		total += pageTotal
		staleIDs = append(staleIDs, pageStale...)
		passErr = errors.Join(passErr, pageErr)
		if len(dueIDs) < pageSize {
			break
		}
		offset += int64(len(dueIDs))
	}
	if len(staleIDs) > 0 {
		if err := idxStore.PruneDrainingSystemIDs(ctx, staleIDs...); err != nil {
			passErr = errors.Join(passErr, fmt.Errorf("nodeapi: prune stale draining systems: %w", err))
		}
	}
	return total, passErr
}

func (s *drainReconciliationService) reapDueDrainingSystemBatch(ctx context.Context, idxStore drainingSystemIndexStore, dueIDs []string, now time.Time) (int64, []string, error) {
	loaded, err := idxStore.LoadSystemsBatch(ctx, dueIDs)
	if err != nil {
		return 0, nil, fmt.Errorf("nodeapi: load due draining systems: %w", err)
	}
	if len(loaded) != len(dueIDs) {
		return 0, nil, fmt.Errorf("nodeapi: unexpected batch draining system load count %d for %d ids", len(loaded), len(dueIDs))
	}
	var (
		total   int64
		stale   []string
		pageErr error
	)
	for i, entry := range loaded {
		id := dueIDs[i]
		if !entry.Found {
			stale = append(stale, id)
			continue
		}
		var sys domain.System
		if err := json.Unmarshal(entry.Payload, &sys); err != nil {
			pageErr = errors.Join(pageErr, fmt.Errorf("nodeapi: decode system for drain reaper: %w", err))
			continue
		}
		if sys.Status != domain.SystemDraining || sys.DrainDeadlineAt == nil {
			stale = append(stale, id)
			continue
		}
		reapedCount, reapErr := s.reapOneDrainingSystem(ctx, sys, now)
		total += reapedCount
		pageErr = errors.Join(pageErr, reapErr)
	}
	return total, stale, pageErr
}

func (s *drainReconciliationService) reapDrainingSystemLeasesScan(ctx context.Context, now time.Time) (int64, error) {
	var (
		total   int64
		passErr error
	)
	cursor := ""
	for {
		items, next, err := s.svc.deps.Entities.Scan(ctx, domain.KindSystem, cursor, s.svc.cfg.ChannelPageLimit)
		if err != nil {
			passErr = errors.Join(passErr, fmt.Errorf("nodeapi: scan systems for drain reaper: %w", err))
			break
		}
		pageTotal, pageErr := s.reapDrainingSystemPage(ctx, items, now)
		total += pageTotal
		passErr = errors.Join(passErr, pageErr)
		if next == "" {
			break
		}
		cursor = next
	}
	return total, passErr
}

func (s *drainReconciliationService) reapDrainingSystemPage(ctx context.Context, items []json.RawMessage, now time.Time) (int64, error) {
	var (
		total   int64
		pageErr error
	)
	for _, raw := range items {
		var sys domain.System
		if err := json.Unmarshal(raw, &sys); err != nil {
			pageErr = errors.Join(pageErr, fmt.Errorf("nodeapi: decode system for drain reaper: %w", err))
			continue
		}
		reapedCount, reapErr := s.reapOneDrainingSystem(ctx, sys, now)
		total += reapedCount
		pageErr = errors.Join(pageErr, reapErr)
	}
	return total, pageErr
}

func (s *drainReconciliationService) reapOneDrainingSystem(ctx context.Context, sys domain.System, now time.Time) (int64, error) {
	if sys.Status != domain.SystemDraining || sys.DrainDeadlineAt == nil || now.Before(*sys.DrainDeadlineAt) || sys.PoolID == "" || sys.ID == "" {
		return 0, nil
	}
	reaped, err := s.svc.deps.Store.ReapDrainingSystemLeases(ctx, sys.PoolID, sys.ID, s.svc.cfg.ReaperBatchSize, s.svc.cfg.WritePin)
	if err != nil {
		return 0, fmt.Errorf("nodeapi: reap draining system %q in pool %q: %w", sys.ID, sys.PoolID, err)
	}
	if len(reaped) == 0 {
		return 0, nil
	}
	var passErr error
	if err := s.reconcileDrainReapedAttempts(ctx, sys.PoolID, reaped); err != nil {
		passErr = errors.Join(passErr, err)
	}
	s.svc.wakePoolCapacity(ctx, sys.PoolID)
	return int64(len(reaped)), passErr
}

func (s *drainReconciliationService) reconcileDrainReapedAttempts(ctx context.Context, poolID string, reaped []string) error {
	reads := s.svc.readReapedAttemptsBatch(ctx, poolID, reaped)
	s.svc.pruneReapedOffersBatch(ctx, poolID, reads)
	var passErr error
	for i, attemptID := range reaped {
		if reads[i].err != nil {
			passErr = errors.Join(passErr, fmt.Errorf("nodeapi: read drain-reaped attempt %q: %w", attemptID, reads[i].err))
			s.svc.revokeAttemptCredentials(ctx, Attempt{ID: attemptID, PoolID: poolID}, "drain_deadline_exceeded")
			continue
		}
		att := reads[i].att
		s.svc.revokeAttemptCredentials(ctx, att, "drain_deadline_exceeded")
		var attemptErr error
		if err := s.svc.releaseAttemptBudget(ctx, att); err != nil {
			attemptErr = errors.Join(attemptErr, fmt.Errorf("nodeapi: release drain-reaped attempt %q budget: %w", attemptID, err))
		}
		if err := s.reconcileOneDrainReapedAttempt(ctx, att); err != nil {
			attemptErr = errors.Join(attemptErr, err)
		}
		if attemptErr != nil {
			passErr = errors.Join(passErr, attemptErr)
			continue
		}
		if err := s.ackDrainReapedAction(ctx, poolID, att); err != nil {
			passErr = errors.Join(passErr, fmt.Errorf("nodeapi: ack drain-reaped action %q: %w", attemptID, err))
		}
	}
	return passErr
}

func (s *drainReconciliationService) reconcileOneDrainReapedAttempt(ctx context.Context, att Attempt) error {
	if terminalAttemptState(att.State) {
		return s.svc.reconcileTerminalAttempt(ctx, att)
	}
	if _, err := s.svc.reconcileCanonicalAttemptLifecycle(ctx, att); err != nil {
		return err
	}
	return s.svc.requeueDrainReapedJob(ctx, att)
}

func (s *drainReconciliationService) ackDrainReapedAction(ctx context.Context, poolID string, att Attempt) error {
	if att.budgetAction == "" && !terminalAttemptState(att.State) {
		_, err := s.svc.deps.Store.AckLifecycleAction(ctx, poolID, att.ID, string(att.State), s.svc.cfg.WritePin)
		return err
	}
	return s.svc.deps.Store.AckBudgetAction(ctx, poolID, att.ID, s.svc.cfg.WritePin)
}
