package control

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

// IsEmpty reports whether no filter predicates are set.
func (f JobListFilter) IsEmpty() bool {
	return f.State == nil && f.TenantID == nil && f.RepositoryID == nil && f.PoolID == nil
}

// Validate checks every populated filter predicate before querying storage.
func (f JobListFilter) Validate() error {
	if f.State != nil && !f.State.Valid() {
		return badRequest(fmt.Sprintf("invalid job state %q", *f.State), nil)
	}
	if f.TenantID != nil {
		if strings.TrimSpace(*f.TenantID) == "" {
			return badRequest("tenant_id must not be empty", nil)
		}
		if _, err := redisstore.JobTenantIndexKey(*f.TenantID); err != nil {
			return badRequest("invalid tenant_id", err)
		}
	}
	if f.RepositoryID != nil {
		if _, err := redisstore.JobRepositoryIndexKey(*f.RepositoryID); err != nil {
			return badRequest("repository_id must be a positive integer", err)
		}
	}
	if f.PoolID != nil {
		if strings.TrimSpace(*f.PoolID) == "" {
			return badRequest("pool_id must not be empty", nil)
		}
		if _, err := redisstore.JobPoolIndexKey(*f.PoolID); err != nil {
			return badRequest("invalid pool_id", err)
		}
	}
	return nil
}

// populatedIndexes returns all populated secondary filter indexes in tie-break
// precedence order: repository_id > pool_id > tenant_id > state.
func (f JobListFilter) populatedIndexes() []redisstore.JobFilterIndex {
	indexes := make([]redisstore.JobFilterIndex, 0, 4)
	if f.RepositoryID != nil {
		indexes = append(indexes, redisstore.JobFilterIndex{Kind: redisstore.JobFilterRepository, RepositoryID: *f.RepositoryID})
	}
	if f.PoolID != nil {
		indexes = append(indexes, redisstore.JobFilterIndex{Kind: redisstore.JobFilterPool, PoolID: *f.PoolID})
	}
	if f.TenantID != nil {
		indexes = append(indexes, redisstore.JobFilterIndex{Kind: redisstore.JobFilterTenant, TenantID: *f.TenantID})
	}
	if f.State != nil {
		indexes = append(indexes, redisstore.JobFilterIndex{Kind: redisstore.JobFilterState, State: *f.State})
	}
	return indexes
}

// selectPrimaryJobIndex picks the secondary index to scan for a non-empty
// filter. Single-filter queries skip ZCARD to add zero extra round-trips.
// Multi-filter queries read all populated index cardinalities in one pipeline,
// short-circuiting with empty=true if any index has cardinality 0, and
// otherwise selecting the lowest-cardinality index (breaking ties with
// repository_id > pool_id > tenant_id > state).
func selectPrimaryJobIndex(ctx context.Context, aux AuxStore, filter JobListFilter) (redisstore.JobFilterIndex, bool, error) {
	indexes := filter.populatedIndexes()
	if len(indexes) == 1 {
		return indexes[0], false, nil
	}
	counts, err := aux.JobFilterIndexCardinalities(ctx, indexes)
	if err != nil {
		return redisstore.JobFilterIndex{}, false, translateError(err)
	}
	if len(counts) != len(indexes) {
		return redisstore.JobFilterIndex{}, false, fmt.Errorf("control: unexpected job filter cardinality count %d for %d indexes", len(counts), len(indexes))
	}
	bestIdx := 0
	bestCount := counts[0]
	for i, count := range counts {
		if count == 0 {
			return redisstore.JobFilterIndex{}, true, nil
		}
		if count < bestCount {
			bestIdx = i
			bestCount = count
		}
	}
	return indexes[bestIdx], false, nil
}

func (f JobListFilter) matches(job domain.Job) bool {
	if f.State != nil && job.State != *f.State {
		return false
	}
	if f.TenantID != nil && job.TenantID != *f.TenantID {
		return false
	}
	if f.RepositoryID != nil && (job.Impact == nil || job.Impact.RepositoryID != *f.RepositoryID) {
		return false
	}
	return f.PoolID == nil || job.PoolID == *f.PoolID
}

func matchesPrimaryJob(job domain.Job, idx redisstore.JobFilterIndex) bool {
	switch idx.Kind {
	case redisstore.JobFilterRepository:
		return job.Impact != nil && job.Impact.RepositoryID == idx.RepositoryID
	case redisstore.JobFilterPool:
		return job.PoolID == idx.PoolID
	case redisstore.JobFilterTenant:
		return job.TenantID == idx.TenantID
	case redisstore.JobFilterState:
		return job.State == idx.State
	default:
		return false
	}
}

func listJobs(ctx context.Context, s *Service, filter JobListFilter, cursor string, limit int) (ListPage[domain.Job], error) {
	if err := filter.Validate(); err != nil {
		return ListPage[domain.Job]{}, err
	}
	if filter.IsEmpty() {
		return listEntities[domain.Job](ctx, s, domain.KindJob, cursor, limit)
	}
	return listJobsFiltered(ctx, s, filter, cursor, limit)
}

func listJobsFiltered(ctx context.Context, s *Service, filter JobListFilter, cursor string, limit int) (ListPage[domain.Job], error) {
	var zero ListPage[domain.Job]
	n, err := s.normalizeLimit(limit)
	if err != nil {
		return zero, err
	}
	primary, empty, err := selectPrimaryJobIndex(ctx, s.deps.Aux, filter)
	if err != nil {
		return zero, err
	}
	if empty {
		return ListPage[domain.Job]{Items: []domain.Job{}}, nil
	}
	batchSize := max(n+1, 32)
	items := make([]domain.Job, 0, n)
	var staleIDs []string
	scanCursor := cursor
	seenCursors := map[string]bool{cursor: true}
	hasMore := false

	for !hasMore {
		ids, batchNext, err := s.deps.Aux.ListJobFilterIDs(ctx, primary, scanCursor, batchSize)
		if err != nil {
			return zero, translateError(err)
		}
		var batchStale []string
		items, batchStale, hasMore, err = collectFilteredJobBatch(ctx, s, filter, primary, ids, items, n)
		if err != nil {
			return zero, err
		}
		staleIDs = append(staleIDs, batchStale...)
		if hasMore || batchNext == "" {
			break
		}
		if seenCursors[batchNext] {
			return zero, conflict(ErrCodeStateConflict, "job filter index cursor did not make progress", nil)
		}
		seenCursors[batchNext] = true
		scanCursor = batchNext
	}

	if len(staleIDs) > 0 {
		// Best-effort lazy pruning: stale members are already excluded from the
		// response, so a transient prune failure must not fail the read.
		_ = s.deps.Aux.PruneJobFilterIDs(ctx, primary, staleIDs...)
	}
	var nextCursor string
	if hasMore && len(items) > 0 {
		nextCursor = items[len(items)-1].ID
	}
	return ListPage[domain.Job]{Items: items, NextCursor: nextCursor}, nil
}

func collectFilteredJobBatch(
	ctx context.Context,
	s *Service,
	filter JobListFilter,
	primary redisstore.JobFilterIndex,
	ids []string,
	items []domain.Job,
	limit int,
) ([]domain.Job, []string, bool, error) {
	if len(ids) == 0 {
		return items, nil, false, nil
	}
	for _, id := range ids {
		if err := domain.ValidateEntityID(domain.KindJob, id); err != nil {
			return nil, nil, false, badRequest(err.Error(), err)
		}
	}
	loaded, err := s.deps.Aux.LoadJobsBatch(ctx, ids)
	if err != nil {
		return nil, nil, false, translateError(err)
	}
	if len(loaded) != len(ids) {
		return nil, nil, false, fmt.Errorf("control: unexpected batch job load count %d for %d ids", len(loaded), len(ids))
	}
	var stale []string
	for i, entry := range loaded {
		id := ids[i]
		if !entry.Found {
			stale = append(stale, id)
			continue
		}
		var job domain.Job
		if err := json.Unmarshal(entry.Payload, &job); err != nil {
			return nil, nil, false, fmt.Errorf("control: decode %s %q: %w", domain.KindJob, id, err)
		}
		if !matchesPrimaryJob(job, primary) {
			stale = append(stale, id)
			continue
		}
		if !filter.matches(job) {
			continue
		}
		if len(items) < limit {
			items = append(items, job)
			continue
		}
		return items, stale, true, nil
	}
	return items, stale, false, nil
}
