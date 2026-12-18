package control

import (
	"context"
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

// primaryIndex selects the most selective secondary index for a non-empty filter:
// repository_id > pool_id > tenant_id > state.
func (f JobListFilter) primaryIndex() redisstore.JobFilterIndex {
	if f.RepositoryID != nil {
		return redisstore.JobFilterIndex{Kind: redisstore.JobFilterRepository, RepositoryID: *f.RepositoryID}
	}
	if f.PoolID != nil {
		return redisstore.JobFilterIndex{Kind: redisstore.JobFilterPool, PoolID: *f.PoolID}
	}
	if f.TenantID != nil {
		return redisstore.JobFilterIndex{Kind: redisstore.JobFilterTenant, TenantID: *f.TenantID}
	}
	return redisstore.JobFilterIndex{Kind: redisstore.JobFilterState, State: *f.State}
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
	if f.PoolID != nil && job.PoolID != *f.PoolID {
		return false
	}
	return true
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
	primary := filter.primaryIndex()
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
	var stale []string
	for _, id := range ids {
		job, _, err := getEntity[domain.Job](ctx, s, domain.KindJob, id)
		if err != nil {
			if controlErrorCode(err) == ErrCodeNotFound {
				stale = append(stale, id)
				continue
			}
			return nil, nil, false, err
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
