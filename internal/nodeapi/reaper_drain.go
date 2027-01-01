package nodeapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func (s *drainReconciliationService) reapDrainingSystemLeases(ctx context.Context) (int64, error) {
	var (
		total   int64
		passErr error
	)
	now := s.svc.deps.Clock.Now().UTC()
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
		if sys.Status != domain.SystemDraining || sys.DrainDeadlineAt == nil || now.Before(*sys.DrainDeadlineAt) || sys.PoolID == "" || sys.ID == "" {
			continue
		}
		reaped, err := s.svc.deps.Store.ReapDrainingSystemLeases(ctx, sys.PoolID, sys.ID, s.svc.cfg.ReaperBatchSize, s.svc.cfg.WritePin)
		if err != nil {
			pageErr = errors.Join(pageErr, fmt.Errorf("nodeapi: reap draining system %q in pool %q: %w", sys.ID, sys.PoolID, err))
			continue
		}
		if len(reaped) == 0 {
			continue
		}
		total += int64(len(reaped))
		if err := s.reconcileDrainReapedAttempts(ctx, sys.PoolID, reaped); err != nil {
			pageErr = errors.Join(pageErr, err)
		}
		s.svc.wakePoolCapacity(ctx, sys.PoolID)
	}
	return total, pageErr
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
