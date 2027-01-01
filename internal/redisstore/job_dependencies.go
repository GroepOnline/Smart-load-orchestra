package redisstore

import (
	"context"
	"fmt"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore/lexbatch"
)

// JobDependencyIndexKind selects which per-upstream reverse dependency index
// sorted set to scan in a batched pipeline request.
type JobDependencyIndexKind = lexbatch.IndexKind

const (
	JobDependencyIndexLineage    = lexbatch.IndexLineage
	JobDependencyIndexDownstream = lexbatch.IndexDownstream
)

// JobDependencyScanRequest specifies one ZRANGE BYLEX page scan against a same-slot reverse dependency index.
type JobDependencyScanRequest = lexbatch.ScanRequest

// JobDependencyScanPage holds the positional members and continuation cursor for one request.
type JobDependencyScanPage = lexbatch.Page

// JobDepsWaitingIndexKey returns the same-slot sorted set tracking queued jobs
// that have upstream depends_on entries waiting for reconciliation.
func JobDepsWaitingIndexKey() string { return "{tenant:ctl-job}:idx:deps_waiting" }

// JobDepsDirtyIndexKey returns the same-slot sorted set tracking upstream job
// IDs that reached a terminal state or were deleted while having downstream
// dependents waiting for reconciliation.
func JobDepsDirtyIndexKey() string { return "{tenant:ctl-job}:idx:deps_dirty" }

func jobDepKey(suffix, upstreamJobID string) (string, error) {
	if err := checkID("job", upstreamJobID); err != nil {
		return "", err
	}
	base, err := TenantKey("ctl-job")
	if err != nil {
		return "", err
	}
	return base + suffix + upstreamJobID, nil
}

// JobDepsDownstreamKey returns the same-slot sorted set tracking active waiting
// downstream job IDs that declare a depends_on edge on upstreamJobID.
func JobDepsDownstreamKey(upstreamJobID string) (string, error) {
	return jobDepKey(":dep:down:", upstreamJobID)
}

// JobDepsLineageKey returns the same-slot sorted set tracking immutable retry
// lineage edges for downstream job IDs that declared a depends_on edge on upstreamJobID.
func JobDepsLineageKey(upstreamJobID string) (string, error) {
	return jobDepKey(":dep:lineage:", upstreamJobID)
}

func jobDepBaseKeys(jobID string) ([]string, error) {
	idxKey, err := EntityIndexKey(domain.KindJob)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	entKey, err := EntitySlotKey(domain.KindJob, jobID)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	return []string{idxKey, entKey, JobDepsWaitingIndexKey()}, nil
}

// RegisterJobDependencies atomically records reverse dependency edges for
// jobID and adds jobID to {tenant:ctl-job}:idx:deps_waiting while queued.
func (s *jobDependencyStore) RegisterJobDependencies(ctx context.Context, jobID string, upstreamJobIDs []string) error {
	if len(upstreamJobIDs) == 0 {
		return nil
	}
	baseKeys, err := jobDepBaseKeys(jobID)
	if err != nil {
		return err
	}
	keys, err := lexbatch.BuildDependencyKeys(baseKeys, jobID, upstreamJobIDs, domain.MaxJobDependencies, true, true, JobDepsDownstreamKey, JobDepsLineageKey, ErrBadInput)
	if err != nil {
		return err
	}
	_, err = s.store.pin.Run(ctx, ControlJobDepsRegister, keys, []any{jobID}, s.store.writePin)
	return translateControl(err)
}

// PruneWaitingDependentJob atomically removes jobID from
// {tenant:ctl-job}:idx:deps_waiting and any supplied upstream reverse-index
// keys ({tenant:ctl-job}:dep:down:<upstream_id>) when force is true or when the
// live job is missing or no longer queued.
func (s *jobDependencyStore) PruneWaitingDependentJob(ctx context.Context, jobID string, upstreamJobIDs []string, force bool) (bool, error) {
	baseKeys, err := jobDepBaseKeys(jobID)
	if err != nil {
		return false, err
	}
	keys, err := lexbatch.BuildDependencyKeys(baseKeys, jobID, upstreamJobIDs, domain.MaxJobDependencies, false, false, JobDepsDownstreamKey, nil, ErrBadInput)
	if err != nil {
		return false, err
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

func (s *jobDependencyStore) scanDepKey(ctx context.Context, key, cursor string, limit int) ([]string, string, error) {
	if cursor != "" {
		if err := checkID("cursor", cursor); err != nil {
			return nil, "", fmt.Errorf("%w: %w", ErrBadInput, err)
		}
	}
	return s.store.scanLexMembers(ctx, key, cursor, limit)
}

// ScanWaitingDependentJobIDs returns up to limit queued dependent job IDs from
// {tenant:ctl-job}:idx:deps_waiting in lexicographical cursor order.
func (s *jobDependencyStore) ScanWaitingDependentJobIDs(ctx context.Context, cursor string, limit int) ([]string, string, error) {
	return s.scanDepKey(ctx, JobDepsWaitingIndexKey(), cursor, limit)
}

// ListDependentJobIDs returns up to limit active waiting downstream job IDs
// that depend on upstreamJobID from {tenant:ctl-job}:dep:down:<upstreamJobID>.
func (s *jobDependencyStore) ListDependentJobIDs(ctx context.Context, upstreamJobID, cursor string, limit int) ([]string, string, error) {
	downKey, err := JobDepsDownstreamKey(upstreamJobID)
	if err != nil {
		return nil, "", fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	return s.scanDepKey(ctx, downKey, cursor, limit)
}

// ListJobDependencyLineage returns up to limit downstream job IDs recorded in
// {tenant:ctl-job}:dep:lineage:<upstreamJobID> for subgraph retry discovery.
func (s *jobDependencyStore) ListJobDependencyLineage(ctx context.Context, upstreamJobID, cursor string, limit int) ([]string, string, error) {
	lineageKey, err := JobDepsLineageKey(upstreamJobID)
	if err != nil {
		return nil, "", fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	return s.scanDepKey(ctx, lineageKey, cursor, limit)
}

// ScanDirtyDependencyUpstreamIDs returns up to limit dirty upstream job IDs
// from {tenant:ctl-job}:idx:deps_dirty in lexicographical cursor order.
func (s *jobDependencyStore) ScanDirtyDependencyUpstreamIDs(ctx context.Context, cursor string, limit int) ([]string, string, error) {
	return s.scanDepKey(ctx, JobDepsDirtyIndexKey(), cursor, limit)
}

// ClearDirtyDependencyUpstreamIDs removes processed upstream job IDs from
// {tenant:ctl-job}:idx:deps_dirty.
func (s *jobDependencyStore) ClearDirtyDependencyUpstreamIDs(ctx context.Context, upstreamJobIDs ...string) error {
	if len(upstreamJobIDs) == 0 {
		return nil
	}
	return s.store.pruneIndexMembers(ctx, JobDepsDirtyIndexKey(), upstreamJobIDs...)
}

func resolveJobDependencyIndexKey(kind JobDependencyIndexKind, upstreamJobID string) (string, error) {
	switch kind {
	case JobDependencyIndexLineage:
		return JobDepsLineageKey(upstreamJobID)
	case JobDependencyIndexDownstream:
		return JobDepsDownstreamKey(upstreamJobID)
	default:
		return "", fmt.Errorf("%w: invalid job dependency index kind %d", ErrBadInput, kind)
	}
}

// ListJobDependencyIndexBatch executes same-slot pipelined ZRANGE BYLEX scans
// across multiple lineage and downstream dependency index keys in bounded chunks.
func (s *jobDependencyStore) ListJobDependencyIndexBatch(ctx context.Context, reqs []JobDependencyScanRequest) ([]JobDependencyScanPage, error) {
	if len(reqs) == 0 {
		return nil, nil
	}
	prepared, err := lexbatch.Prepare(reqs, resolveJobDependencyIndexKey, func(cur string) error {
		return checkID("cursor", cur)
	}, scanBatchCount, ErrBadInput)
	if err != nil {
		return nil, err
	}
	c, err := s.store.pin.Cmdable(ctx, prepared[0].Key)
	if err != nil {
		return nil, err
	}
	return lexbatch.Scan(ctx, c, prepared, maxJobBatchLoadChunk)
}
