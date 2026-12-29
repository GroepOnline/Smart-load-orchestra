package redisstore

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

// JobConcurrencyGroupRef identifies one workflow-concurrency group stored in
// the same-slot queued concurrency index {tenant:ctl-job}:idx:conc_queued.
type JobConcurrencyGroupRef struct {
	RepositoryID int64
	Group        string
	Member       string
}

// JobFilterIndexKind selects which same-slot secondary index backs a filtered job list scan.
type JobFilterIndexKind string

const (
	JobFilterState      JobFilterIndexKind = "state"
	JobFilterTenant     JobFilterIndexKind = "tenant"
	JobFilterRepository JobFilterIndexKind = "repository"
	JobFilterPool       JobFilterIndexKind = "pool"
)

// JobFilterIndex identifies one same-slot Valkey secondary index key for job filtering.
type JobFilterIndex struct {
	Kind         JobFilterIndexKind
	State        domain.JobState
	TenantID     string
	RepositoryID int64
	PoolID       string
}

type jobSecondaryIndexKeys struct {
	concGroupMember string
	prKey           string
	dedupeKey       string
	stateKey        string
	tenantKey       string
	repoKey         string
	poolKey         string
}

func jobSecondaryIndexKeysFromJob(job domain.Job) (jobSecondaryIndexKeys, error) {
	keys := jobSecondaryIndexKeys{
		prKey:     JobPullRequestNoopIndexKey(),
		dedupeKey: JobDedupeNoopIndexKey(),
		stateKey:  JobStateNoopIndexKey(),
		tenantKey: JobTenantNoopIndexKey(),
		repoKey:   JobRepositoryNoopIndexKey(),
		poolKey:   JobPoolNoopIndexKey(),
	}
	if err := populateJobSourceIndexKeys(job, &keys); err != nil {
		return jobSecondaryIndexKeys{}, err
	}
	if err := populateJobFilterIndexKeys(job, &keys); err != nil {
		return jobSecondaryIndexKeys{}, err
	}
	return keys, nil
}

func populateJobSourceIndexKeys(job domain.Job, keys *jobSecondaryIndexKeys) error {
	if job.Impact != nil && job.Impact.SourceEvent != nil {
		source := job.Impact.SourceEvent
		if source.EventType == "pull_request" && job.Impact.RepositoryID >= 1 && source.PullNumber >= 1 {
			prKey, err := JobPullRequestIndexKey(job.Impact.RepositoryID, int64(source.PullNumber))
			if err != nil {
				return err
			}
			keys.prKey = prKey
		}
		if source.Concurrency != nil && job.Impact.RepositoryID > 0 {
			member, err := JobConcurrencyQueuedMember(job.Impact.RepositoryID, source.Concurrency.Group)
			if err != nil {
				return err
			}
			keys.concGroupMember = member
		}
	}
	if job.TenantID != "" {
		var (
			dedupeKey string
			err       error
		)
		if job.Impact != nil {
			dedupeKey, err = JobDedupeImpactIndexKey(job.TenantID, job.ImpactIdentitySHA256())
		} else {
			dedupeKey, err = JobDedupeIdempotencyIndexKey(job.TenantID, job.IdempotencyKey)
		}
		if err != nil {
			return err
		}
		keys.dedupeKey = dedupeKey
	}
	return nil
}

func populateJobFilterIndexKeys(job domain.Job, keys *jobSecondaryIndexKeys) error {
	if job.State.Valid() {
		stateKey, err := JobStateIndexKey(job.State)
		if err != nil {
			return err
		}
		keys.stateKey = stateKey
	}
	if job.TenantID != "" {
		tenantKey, err := JobTenantIndexKey(job.TenantID)
		if err != nil {
			return err
		}
		keys.tenantKey = tenantKey
	}
	if job.Impact != nil && job.Impact.RepositoryID >= 1 {
		repoKey, err := JobRepositoryIndexKey(job.Impact.RepositoryID)
		if err != nil {
			return err
		}
		keys.repoKey = repoKey
	}
	if job.PoolID != "" {
		poolKey, err := JobPoolIndexKey(job.PoolID)
		if err != nil {
			return err
		}
		keys.poolKey = poolKey
	}
	return nil
}

func jobSecondaryIndexKeysFromPayload(payload json.RawMessage) (jobSecondaryIndexKeys, error) {
	var job domain.Job
	if err := json.Unmarshal(payload, &job); err != nil {
		return jobSecondaryIndexKeys{}, fmt.Errorf("%w: decode job secondary index payload: %v", ErrBadInput, err)
	}
	return jobSecondaryIndexKeysFromJob(job)
}

func (s *jobIndexStore) jobConcurrencyKeyForExisting(ctx context.Context, entKey string) (string, bool, error) {
	concKey, enabled, _, err := s.store.jobExistingConcurrencyAndIndexes(ctx, entKey)
	return concKey, enabled, err
}

func (s *jobIndexStore) jobAdmissionScriptKeys(ctx context.Context, id string, payload json.RawMessage, superseded []JobSupersedeMutation) ([]string, bool, error) {
	keys, enabled, _, _, err := s.store.jobAdmissionScriptInputs(ctx, id, payload, superseded)
	return keys, enabled, err
}

func (s *jobIndexStore) jobExistingConcurrencyAndIndexes(ctx context.Context, entKey string) (string, bool, jobSecondaryIndexKeys, error) {
	payload, _, err := s.store.loadDoc(ctx, entKey)
	if err != nil {
		return "", false, jobSecondaryIndexKeys{}, err
	}
	idxKeys, err := jobSecondaryIndexKeysFromPayload(payload)
	if err != nil {
		return "", false, jobSecondaryIndexKeys{}, err
	}
	concKey, enabled, err := s.store.jobConcurrencyKeyFromPayload(ctx, payload)
	if err != nil {
		return "", false, jobSecondaryIndexKeys{}, err
	}
	return concKey, enabled, idxKeys, nil
}

func (s *jobIndexStore) scanLexMembers(ctx context.Context, idxKey, cursor string, limit int) ([]string, string, error) {
	if limit < 1 {
		return nil, "", ErrBadInput
	}
	c, err := s.store.pin.Cmdable(ctx, idxKey)
	if err != nil {
		return nil, "", err
	}
	batch, err := scanBatchCount(limit)
	if err != nil {
		return nil, "", err
	}
	start := "-"
	if cursor != "" {
		start = "(" + cursor
	}
	members, err := c.ZRangeArgs(ctx, redis.ZRangeArgs{
		Key:   idxKey,
		Start: start,
		Stop:  "+",
		ByLex: true,
		Count: batch,
	}).Result()
	if err != nil {
		return nil, "", fmt.Errorf("redisstore: scan secondary index %q: %w", idxKey, err)
	}
	if len(members) > limit {
		page := members[:limit]
		return page, page[len(page)-1], nil
	}
	return members, "", nil
}

func (s *jobIndexStore) pruneIndexMembers(ctx context.Context, idxKey string, members ...string) error {
	if len(members) == 0 {
		return nil
	}
	c, err := s.store.pin.Cmdable(ctx, idxKey)
	if err != nil {
		return err
	}
	args := make([]any, 0, len(members))
	for _, member := range members {
		args = append(args, member)
	}
	if err := c.ZRem(ctx, idxKey, args...).Err(); err != nil {
		return fmt.Errorf("redisstore: prune secondary index %q: %w", idxKey, err)
	}
	return nil
}

// ScanQueuedJobConcurrencyGroups returns up to limit workflow-concurrency groups
// from {tenant:ctl-job}:idx:conc_queued ordered lexicographically after cursor.
// Malformed entries are lazily pruned and skipped so callers never receive an
// empty page alongside a non-empty continuation cursor.
func (s *jobIndexStore) ScanQueuedJobConcurrencyGroups(ctx context.Context, cursor string, limit int) ([]JobConcurrencyGroupRef, string, error) {
	if limit < 1 {
		return nil, "", ErrBadInput
	}
	idxKey := JobConcurrencyQueuedIndexKey()
	refs := make([]JobConcurrencyGroupRef, 0, limit)
	cur := cursor
	for len(refs) < limit {
		remaining := limit - len(refs)
		members, next, err := s.store.scanLexMembers(ctx, idxKey, cur, remaining)
		if err != nil {
			return nil, "", err
		}
		var malformed []string
		for _, member := range members {
			repoID, group, parseErr := ParseJobConcurrencyQueuedMember(member)
			if parseErr != nil {
				malformed = append(malformed, member)
				continue
			}
			refs = append(refs, JobConcurrencyGroupRef{
				RepositoryID: repoID,
				Group:        group,
				Member:       member,
			})
		}
		if len(malformed) > 0 {
			if err := s.store.pruneIndexMembers(ctx, idxKey, malformed...); err != nil {
				return nil, "", err
			}
		}
		if next == "" {
			return refs, "", nil
		}
		cur = next
	}
	return refs, cur, nil
}

func (s *jobIndexStore) pruneQueuedJobConcurrencyGroupAtomic(ctx context.Context, repositoryID int64, group, activeHolderID string) error {
	member, err := JobConcurrencyQueuedMember(repositoryID, group)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	concurrencyKey, err := jobConcurrencyKeyForIdentity(repositoryID, group)
	if err != nil {
		return err
	}
	idxKey, err := EntityIndexKey(domain.KindJob)
	if err != nil {
		return err
	}
	_, err = s.store.pin.Run(ctx, ControlJobConcurrencyPrune, []string{idxKey, concurrencyKey, JobConcurrencyQueuedIndexKey()}, []any{member, activeHolderID}, s.store.writePin)
	if err != nil {
		return translateControl(err)
	}
	return nil
}

// PruneQueuedJobConcurrencyGroup atomically removes one drained
// workflow-concurrency group from {tenant:ctl-job}:idx:conc_queued only if the
// group still has no holder and no pending jobs.
func (s *jobIndexStore) PruneQueuedJobConcurrencyGroup(ctx context.Context, repositoryID int64, group string) error {
	return s.store.pruneQueuedJobConcurrencyGroupAtomic(ctx, repositoryID, group, "")
}

// PruneIdleJobConcurrencyGroup atomically removes one workflow-concurrency
// group from {tenant:ctl-job}:idx:conc_queued only if its pending queue is
// still empty and it has either no holder or the same non-queued activeHolderID.
func (s *jobIndexStore) PruneIdleJobConcurrencyGroup(ctx context.Context, repositoryID int64, group, activeHolderID string) error {
	return s.store.pruneQueuedJobConcurrencyGroupAtomic(ctx, repositoryID, group, activeHolderID)
}
