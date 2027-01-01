package nodeapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

type reaperEntityID struct {
	ID string `json:"id"`
}

// ReapExpiredLeases runs the durable failover boundary for every configured
// pool and expires stale budget reservations. Expired claimed/running attempts
// become reconciling with a fresh fence generation; they are never blindly
// returned to queued. Failures are aggregated with errors.Join so a single
// malformed or failing entity cannot starve remaining pools or budgets.
func (s *reconciliationService) ReapExpiredLeases(ctx context.Context) (int64, error) {
	poolTotal, poolErr := s.svc.reapExpiredPoolLeases(ctx)
	drainTotal, drainErr := s.svc.reapDrainingSystemLeases(ctx)
	budgetTotal, budgetErr := s.svc.reapExpiredBudgetReservations(ctx)
	return poolTotal + drainTotal + budgetTotal, errors.Join(poolErr, drainErr, budgetErr)
}

func (s *reconciliationService) reapExpiredPoolLeases(ctx context.Context) (int64, error) {
	var (
		total   int64
		passErr error
	)
	cursor := ""
	for {
		items, next, err := s.svc.deps.Entities.Scan(ctx, domain.KindPool, cursor, s.svc.cfg.ChannelPageLimit)
		if err != nil {
			passErr = errors.Join(passErr, fmt.Errorf("nodeapi: scan pools for reaper: %w", err))
			break
		}
		pageTotal, pageErr := s.reapExpiredPoolPage(ctx, items)
		total += pageTotal
		passErr = errors.Join(passErr, pageErr)
		if next == "" {
			break
		}
		cursor = next
	}
	return total, passErr
}

func (s *reconciliationService) reapExpiredPoolPage(ctx context.Context, items []json.RawMessage) (int64, error) {
	var (
		total   int64
		pageErr error
	)
	poolIDs := make([]string, 0, len(items))
	for _, raw := range items {
		var entity reaperEntityID
		if err := json.Unmarshal(raw, &entity); err != nil {
			pageErr = errors.Join(pageErr, fmt.Errorf("nodeapi: decode pool for reaper: %w", err))
			continue
		}
		poolIDs = append(poolIDs, entity.ID)
	}
	expiredIDs, probeErr := s.svc.deps.Store.FilterPoolsWithExpiredLeases(ctx, poolIDs)
	if probeErr != nil {
		pageErr = errors.Join(pageErr, wrapPoolProbeErrors(probeErr))
	}
	for _, poolID := range expiredIDs {
		reaped, err := s.svc.deps.Store.ReapExpiredLeases(ctx, poolID, s.svc.cfg.ReaperBatchSize, s.svc.cfg.WritePin)
		if err != nil {
			pageErr = errors.Join(pageErr, fmt.Errorf("nodeapi: reap pool %q: %w", poolID, err))
			continue
		}
		total += int64(len(reaped))
		if err := s.svc.releaseReapedAttemptBudgets(ctx, poolID, reaped); err != nil {
			pageErr = errors.Join(pageErr, err)
		}
		if len(reaped) > 0 {
			s.svc.wakePoolCapacity(ctx, poolID)
		}
	}
	return total, pageErr
}

func wrapPoolProbeErrors(err error) error {
	if err == nil {
		return nil
	}
	var wrapped error
	var appendErr func(error)
	appendErr = func(e error) {
		if e == nil {
			return
		}
		if joined, ok := e.(interface{ Unwrap() []error }); ok {
			for _, sub := range joined.Unwrap() {
				appendErr(sub)
			}
			return
		}
		if probeErr, ok := errors.AsType[*redisstore.PoolExpiryProbeError](e); ok {
			wrapped = errors.Join(wrapped, fmt.Errorf("nodeapi: reap pool %q: %w", probeErr.PoolID, probeErr))
			return
		}
		wrapped = errors.Join(wrapped, fmt.Errorf("nodeapi: probe pools for reaper: %w", e))
	}
	appendErr(err)
	return wrapped
}

// Budget reservations share the lease lifetime chosen at dispatch. When
// the holder disappears, expiring the lease must also expire the reserved
// units exactly once; settlement remains the only path that converts them
// into spend.
func (s *reconciliationService) reapExpiredBudgetReservations(ctx context.Context) (int64, error) {
	var (
		total   int64
		passErr error
	)
	cursor := ""
	for {
		items, next, err := s.svc.deps.Entities.Scan(ctx, domain.KindBudget, cursor, s.svc.cfg.ChannelPageLimit)
		if err != nil {
			passErr = errors.Join(passErr, fmt.Errorf("nodeapi: scan budgets for reaper: %w", err))
			break
		}
		pageTotal, pageErr := s.reapExpiredBudgetPage(ctx, items)
		total += pageTotal
		passErr = errors.Join(passErr, pageErr)
		if next == "" {
			break
		}
		cursor = next
	}
	return total, passErr
}

func (s *reconciliationService) reapExpiredBudgetPage(ctx context.Context, items []json.RawMessage) (int64, error) {
	var (
		total   int64
		pageErr error
	)
	budgetIDs := make([]string, 0, len(items))
	for _, raw := range items {
		var entity reaperEntityID
		if err := json.Unmarshal(raw, &entity); err != nil {
			pageErr = errors.Join(pageErr, fmt.Errorf("nodeapi: decode budget for reaper: %w", err))
			continue
		}
		budgetIDs = append(budgetIDs, entity.ID)
	}
	expiredIDs, probeErr := s.svc.deps.Store.FilterBudgetsWithExpiredReservations(ctx, budgetIDs)
	if probeErr != nil {
		pageErr = errors.Join(pageErr, wrapBudgetProbeErrors(probeErr))
	}
	for _, budgetID := range expiredIDs {
		released, err := s.svc.deps.Store.ReapExpiredReservations(ctx, budgetID, s.svc.cfg.ReaperBatchSize, s.svc.cfg.WritePin)
		if err != nil {
			pageErr = errors.Join(pageErr, fmt.Errorf("nodeapi: reap budget %q: %w", budgetID, err))
			continue
		}
		total += released
	}
	return total, pageErr
}

func wrapBudgetProbeErrors(err error) error {
	if err == nil {
		return nil
	}
	var wrapped error
	var appendErr func(error)
	appendErr = func(e error) {
		if e == nil {
			return
		}
		if joined, ok := e.(interface{ Unwrap() []error }); ok {
			for _, sub := range joined.Unwrap() {
				appendErr(sub)
			}
			return
		}
		if probeErr, ok := errors.AsType[*redisstore.BudgetExpiryProbeError](e); ok {
			wrapped = errors.Join(wrapped, fmt.Errorf("nodeapi: probe budget %q: %w", probeErr.BudgetID, probeErr))
			return
		}
		wrapped = errors.Join(wrapped, fmt.Errorf("nodeapi: probe budgets for reaper: %w", e))
	}
	appendErr(err)
	return wrapped
}

type reapedAttemptRead struct {
	att Attempt
	err error
}

func (s *reconciliationService) readReapedAttemptsBatch(ctx context.Context, poolID string, reaped []string) []reapedAttemptRead {
	results := make([]reapedAttemptRead, len(reaped))
	if len(reaped) == 1 {
		att, err := s.svc.readAttempt(ctx, poolID, reaped[0])
		results[0] = reapedAttemptRead{att: att, err: err}
		return results
	}
	validIndices := make([]int, 0, len(reaped))
	validKeys := make([]string, 0, len(reaped))
	for i, attemptID := range reaped {
		key, err := redisstore.PoolAttemptKey(poolID, attemptID)
		if err != nil {
			results[i].err = err
			continue
		}
		validIndices = append(validIndices, i)
		validKeys = append(validKeys, key)
	}
	if len(validKeys) == 0 {
		return results
	}
	c, err := s.svc.cmd(ctx, validKeys[0])
	if err != nil {
		for _, idx := range validIndices {
			results[idx].err = err
		}
		return results
	}
	pipe := c.Pipeline()
	cmds := make([]*redis.MapStringStringCmd, len(validKeys))
	for i, key := range validKeys {
		cmds[i] = pipe.HGetAll(ctx, key)
	}
	_, _ = pipe.Exec(ctx)
	for i, cmd := range cmds {
		idx := validIndices[i]
		fields, cmdErr := cmd.Result()
		if cmdErr != nil {
			results[idx].err = fmt.Errorf("nodeapi: read attempt: %w", cmdErr)
			continue
		}
		att, decErr := decodeAttemptFields(poolID, reaped[idx], fields)
		results[idx] = reapedAttemptRead{att: att, err: decErr}
	}
	return results
}

func (s *reconciliationService) pruneReapedOffersBatch(ctx context.Context, poolID string, results []reapedAttemptRead) {
	if len(results) == 1 {
		if results[0].err == nil {
			s.svc.pruneReapedOffer(ctx, poolID, results[0].att)
		}
		return
	}
	type offerGroup struct {
		key string
		ids []any
	}
	groupIdx := make(map[string]int)
	var groups []offerGroup
	for i := range results {
		if results[i].err != nil || results[i].att.SystemID == "" {
			continue
		}
		offersKey, err := redisstore.PoolSystemOffersKey(poolID, results[i].att.SystemID)
		if err != nil {
			continue
		}
		gi, ok := groupIdx[offersKey]
		if !ok {
			gi = len(groups)
			groupIdx[offersKey] = gi
			groups = append(groups, offerGroup{key: offersKey})
		}
		groups[gi].ids = append(groups[gi].ids, results[i].att.ID)
	}
	if len(groups) == 0 {
		return
	}
	c, err := s.svc.cmd(ctx, groups[0].key)
	if err != nil {
		return
	}
	if len(groups) == 1 {
		_ = c.ZRem(ctx, groups[0].key, groups[0].ids...).Err()
		return
	}
	pipe := c.Pipeline()
	for _, g := range groups {
		pipe.ZRem(ctx, g.key, g.ids...)
	}
	_, _ = pipe.Exec(ctx)
}

func (s *reconciliationService) releaseReapedAttemptBudgets(ctx context.Context, poolID string, reaped []string) error {
	if len(reaped) == 0 {
		return nil
	}
	reads := s.readReapedAttemptsBatch(ctx, poolID, reaped)
	s.pruneReapedOffersBatch(ctx, poolID, reads)
	var passErr error
	for i, attemptID := range reaped {
		if reads[i].err != nil {
			passErr = errors.Join(passErr, fmt.Errorf("nodeapi: read reaped attempt %q: %w", attemptID, reads[i].err))
			s.svc.revokeAttemptCredentials(ctx, Attempt{ID: attemptID, PoolID: poolID}, "lease_expired")
			continue
		}
		s.svc.revokeAttemptCredentials(ctx, reads[i].att, "lease_expired")
		if err := s.svc.releaseAttemptBudget(ctx, reads[i].att); err != nil {
			passErr = errors.Join(passErr, fmt.Errorf("nodeapi: release reaped attempt %q budget: %w", attemptID, err))
		}
	}
	return passErr
}
