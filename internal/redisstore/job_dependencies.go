package redisstore

import (
	"context"
	"fmt"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

// JobDepsWaitingIndexKey returns the same-slot sorted set tracking queued jobs
// that have upstream depends_on entries waiting for reconciliation.
func JobDepsWaitingIndexKey() string { return "{tenant:ctl-job}:idx:deps_waiting" }

// JobDepsDirtyIndexKey returns the same-slot sorted set tracking upstream job
// IDs that reached a terminal state or were deleted while having downstream
// dependents waiting for reconciliation.
func JobDepsDirtyIndexKey() string { return "{tenant:ctl-job}:idx:deps_dirty" }

// JobDepsDownstreamKey returns the same-slot sorted set tracking active waiting
// downstream job IDs that declare a depends_on edge on upstreamJobID.
func JobDepsDownstreamKey(upstreamJobID string) (string, error) {
	if err := checkID("job", upstreamJobID); err != nil {
		return "", err
	}
	base, err := TenantKey("ctl-job")
	if err != nil {
		return "", err
	}
	return base + ":dep:down:" + upstreamJobID, nil
}

// JobDepsLineageKey returns the same-slot sorted set tracking immutable retry
// lineage edges for downstream job IDs that declared a depends_on edge on
// upstreamJobID. Unlike JobDepsDownstreamKey (active waiters), lineage entries
// are retained after cancellation so subgraph retry can walk cancelled
// descendants without keeping them in the active-waiter index.
func JobDepsLineageKey(upstreamJobID string) (string, error) {
	if err := checkID("job", upstreamJobID); err != nil {
		return "", err
	}
	base, err := TenantKey("ctl-job")
	if err != nil {
		return "", err
	}
	return base + ":dep:lineage:" + upstreamJobID, nil
}

// RegisterJobDependencies atomically records reverse dependency edges for
// jobID and adds jobID to {tenant:ctl-job}:idx:deps_waiting while queued.
func (s *jobIndexStore) RegisterJobDependencies(ctx context.Context, jobID string, upstreamJobIDs []string) error {
	if len(upstreamJobIDs) == 0 {
		return nil
	}
	if len(upstreamJobIDs) > domain.MaxJobDependencies {
		return fmt.Errorf("%w: too many upstream dependencies (%d)", ErrBadInput, len(upstreamJobIDs))
	}
	idxKey, err := EntityIndexKey(domain.KindJob)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	entKey, err := EntitySlotKey(domain.KindJob, jobID)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	keys := []string{idxKey, entKey, JobDepsWaitingIndexKey()}
	lineageKeys := make([]string, 0, len(upstreamJobIDs))
	seen := make(map[string]struct{}, len(upstreamJobIDs))
	for _, upstreamID := range upstreamJobIDs {
		if upstreamID == "" || upstreamID == jobID {
			return fmt.Errorf("%w: invalid upstream dependency %q", ErrBadInput, upstreamID)
		}
		if _, dup := seen[upstreamID]; dup {
			return fmt.Errorf("%w: duplicate upstream dependency %q", ErrBadInput, upstreamID)
		}
		seen[upstreamID] = struct{}{}
		downKey, err := JobDepsDownstreamKey(upstreamID)
		if err != nil {
			return fmt.Errorf("%w: %w", ErrBadInput, err)
		}
		lineageKey, err := JobDepsLineageKey(upstreamID)
		if err != nil {
			return fmt.Errorf("%w: %w", ErrBadInput, err)
		}
		keys = append(keys, downKey)
		lineageKeys = append(lineageKeys, lineageKey)
	}
	keys = append(keys, lineageKeys...)
	_, err = s.store.pin.Run(ctx, ControlJobDepsRegister, keys, []any{jobID}, s.store.writePin)
	return translateControl(err)
}

// PruneWaitingDependentJob atomically removes jobID from
// {tenant:ctl-job}:idx:deps_waiting and any supplied upstream reverse-index
// keys ({tenant:ctl-job}:dep:down:<upstream_id>) when force is true or when the
// live job is missing or no longer queued.
func (s *jobIndexStore) PruneWaitingDependentJob(ctx context.Context, jobID string, upstreamJobIDs []string, force bool) (bool, error) {
	if len(upstreamJobIDs) > domain.MaxJobDependencies {
		return false, fmt.Errorf("%w: too many upstream dependencies (%d)", ErrBadInput, len(upstreamJobIDs))
	}
	idxKey, err := EntityIndexKey(domain.KindJob)
	if err != nil {
		return false, fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	entKey, err := EntitySlotKey(domain.KindJob, jobID)
	if err != nil {
		return false, fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	keys := []string{idxKey, entKey, JobDepsWaitingIndexKey()}
	seen := make(map[string]struct{}, len(upstreamJobIDs))
	for _, upstreamID := range upstreamJobIDs {
		if upstreamID == "" || upstreamID == jobID {
			return false, fmt.Errorf("%w: invalid upstream dependency %q", ErrBadInput, upstreamID)
		}
		if _, dup := seen[upstreamID]; dup {
			continue
		}
		seen[upstreamID] = struct{}{}
		downKey, err := JobDepsDownstreamKey(upstreamID)
		if err != nil {
			return false, fmt.Errorf("%w: %w", ErrBadInput, err)
		}
		keys = append(keys, downKey)
	}
	forceArg := "0"
	if force {
		forceArg = "1"
	}
	reply, err := s.store.pin.Run(ctx, ControlJobDepsPrune, keys, []any{jobID, forceArg}, s.store.writePin)
	if err != nil {
		return false, translateControl(err)
	}
	removed, ok := reply.(int64)
	if !ok {
		return false, fmt.Errorf("redisstore: malformed job deps prune reply %T %v", reply, reply)
	}
	return removed > 0, nil
}

// ScanWaitingDependentJobIDs returns up to limit queued dependent job IDs from
// {tenant:ctl-job}:idx:deps_waiting in lexicographical cursor order.
func (s *jobIndexStore) ScanWaitingDependentJobIDs(ctx context.Context, cursor string, limit int) ([]string, string, error) {
	if cursor != "" {
		if err := checkID("cursor", cursor); err != nil {
			return nil, "", fmt.Errorf("%w: %w", ErrBadInput, err)
		}
	}
	return s.store.scanLexMembers(ctx, JobDepsWaitingIndexKey(), cursor, limit)
}

// ListDependentJobIDs returns up to limit active waiting downstream job IDs
// that depend on upstreamJobID from {tenant:ctl-job}:dep:down:<upstreamJobID>.
func (s *jobIndexStore) ListDependentJobIDs(ctx context.Context, upstreamJobID, cursor string, limit int) ([]string, string, error) {
	if cursor != "" {
		if err := checkID("cursor", cursor); err != nil {
			return nil, "", fmt.Errorf("%w: %w", ErrBadInput, err)
		}
	}
	downKey, err := JobDepsDownstreamKey(upstreamJobID)
	if err != nil {
		return nil, "", fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	return s.store.scanLexMembers(ctx, downKey, cursor, limit)
}

// ListJobDependencyLineage returns up to limit downstream job IDs recorded in
// {tenant:ctl-job}:dep:lineage:<upstreamJobID> for subgraph retry discovery.
func (s *jobIndexStore) ListJobDependencyLineage(ctx context.Context, upstreamJobID, cursor string, limit int) ([]string, string, error) {
	if cursor != "" {
		if err := checkID("cursor", cursor); err != nil {
			return nil, "", fmt.Errorf("%w: %w", ErrBadInput, err)
		}
	}
	lineageKey, err := JobDepsLineageKey(upstreamJobID)
	if err != nil {
		return nil, "", fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	return s.store.scanLexMembers(ctx, lineageKey, cursor, limit)
}

// ScanDirtyDependencyUpstreamIDs returns up to limit dirty upstream job IDs
// from {tenant:ctl-job}:idx:deps_dirty in lexicographical cursor order.
func (s *jobIndexStore) ScanDirtyDependencyUpstreamIDs(ctx context.Context, cursor string, limit int) ([]string, string, error) {
	if cursor != "" {
		if err := checkID("cursor", cursor); err != nil {
			return nil, "", fmt.Errorf("%w: %w", ErrBadInput, err)
		}
	}
	return s.store.scanLexMembers(ctx, JobDepsDirtyIndexKey(), cursor, limit)
}

// ClearDirtyDependencyUpstreamIDs removes processed upstream job IDs from
// {tenant:ctl-job}:idx:deps_dirty.
func (s *jobIndexStore) ClearDirtyDependencyUpstreamIDs(ctx context.Context, upstreamJobIDs ...string) error {
	if len(upstreamJobIDs) == 0 {
		return nil
	}
	return s.store.pruneIndexMembers(ctx, JobDepsDirtyIndexKey(), upstreamJobIDs...)
}
