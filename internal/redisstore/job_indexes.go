package redisstore

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"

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

func (s *EntityStore) jobConcurrencyKeyForExisting(ctx context.Context, entKey string) (string, bool, error) {
	concKey, enabled, _, err := s.jobExistingConcurrencyAndIndexes(ctx, entKey)
	return concKey, enabled, err
}

func (s *EntityStore) jobAdmissionScriptKeys(ctx context.Context, id string, payload json.RawMessage, superseded []JobSupersedeMutation) ([]string, bool, error) {
	keys, enabled, _, _, err := s.jobAdmissionScriptInputs(ctx, id, payload, superseded)
	return keys, enabled, err
}

func (s *EntityStore) jobExistingConcurrencyAndIndexes(ctx context.Context, entKey string) (string, bool, jobSecondaryIndexKeys, error) {
	payload, _, err := s.loadDoc(ctx, entKey)
	if err != nil {
		return "", false, jobSecondaryIndexKeys{}, err
	}
	idxKeys, err := jobSecondaryIndexKeysFromPayload(payload)
	if err != nil {
		return "", false, jobSecondaryIndexKeys{}, err
	}
	concKey, enabled, err := s.jobConcurrencyKeyFromPayload(ctx, payload)
	if err != nil {
		return "", false, jobSecondaryIndexKeys{}, err
	}
	return concKey, enabled, idxKeys, nil
}

func (s *EntityStore) scanLexMembers(ctx context.Context, idxKey, cursor string, limit int) ([]string, string, error) {
	if limit < 1 {
		return nil, "", ErrBadInput
	}
	c, err := s.pin.Cmdable(ctx, idxKey)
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

func (s *EntityStore) pruneIndexMembers(ctx context.Context, idxKey string, members ...string) error {
	if len(members) == 0 {
		return nil
	}
	c, err := s.pin.Cmdable(ctx, idxKey)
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
func (s *EntityStore) ScanQueuedJobConcurrencyGroups(ctx context.Context, cursor string, limit int) ([]JobConcurrencyGroupRef, string, error) {
	if limit < 1 {
		return nil, "", ErrBadInput
	}
	idxKey := JobConcurrencyQueuedIndexKey()
	refs := make([]JobConcurrencyGroupRef, 0, limit)
	cur := cursor
	for len(refs) < limit {
		remaining := limit - len(refs)
		members, next, err := s.scanLexMembers(ctx, idxKey, cur, remaining)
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
			if err := s.pruneIndexMembers(ctx, idxKey, malformed...); err != nil {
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

func (s *EntityStore) pruneQueuedJobConcurrencyGroupAtomic(ctx context.Context, repositoryID int64, group, activeHolderID string) error {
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
	_, err = s.pin.Run(ctx, ControlJobConcurrencyPrune, []string{idxKey, concurrencyKey, JobConcurrencyQueuedIndexKey()}, []any{member, activeHolderID}, s.writePin)
	if err != nil {
		return translateControl(err)
	}
	return nil
}

// PruneQueuedJobConcurrencyGroup atomically removes one drained
// workflow-concurrency group from {tenant:ctl-job}:idx:conc_queued only if the
// group still has no holder and no pending jobs.
func (s *EntityStore) PruneQueuedJobConcurrencyGroup(ctx context.Context, repositoryID int64, group string) error {
	return s.pruneQueuedJobConcurrencyGroupAtomic(ctx, repositoryID, group, "")
}

// PruneIdleJobConcurrencyGroup atomically removes one workflow-concurrency
// group from {tenant:ctl-job}:idx:conc_queued only if its pending queue is
// still empty and it has either no holder or the same non-queued activeHolderID.
func (s *EntityStore) PruneIdleJobConcurrencyGroup(ctx context.Context, repositoryID int64, group, activeHolderID string) error {
	return s.pruneQueuedJobConcurrencyGroupAtomic(ctx, repositoryID, group, activeHolderID)
}

// ListPullRequestJobIDs returns up to limit indexed non-terminal job IDs for
// one exact (repository_id, pull_number) from {tenant:ctl-job}:idx:pr:<sha256>.
func (s *EntityStore) ListPullRequestJobIDs(ctx context.Context, repositoryID, pullNumber int64, cursor string, limit int) ([]string, string, error) {
	if cursor != "" {
		if err := checkID("cursor", cursor); err != nil {
			return nil, "", fmt.Errorf("%w: %w", ErrBadInput, err)
		}
	}
	idxKey, err := JobPullRequestIndexKey(repositoryID, pullNumber)
	if err != nil {
		return nil, "", fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	return s.scanLexMembers(ctx, idxKey, cursor, limit)
}

// PrunePullRequestJobIDs lazily removes stale job IDs from {tenant:ctl-job}:idx:pr:<sha256>.
func (s *EntityStore) PrunePullRequestJobIDs(ctx context.Context, repositoryID, pullNumber int64, jobIDs ...string) error {
	if len(jobIDs) == 0 {
		return nil
	}
	idxKey, err := JobPullRequestIndexKey(repositoryID, pullNumber)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	return s.pruneIndexMembers(ctx, idxKey, jobIDs...)
}

func resolveJobDedupeIndexKey(tenantID, impactIdentitySHA256, idempotencyKey string, isImpact bool) (string, error) {
	if isImpact {
		key, err := JobDedupeImpactIndexKey(tenantID, impactIdentitySHA256)
		if err != nil {
			return "", fmt.Errorf("%w: %w", ErrBadInput, err)
		}
		return key, nil
	}
	key, err := JobDedupeIdempotencyIndexKey(tenantID, idempotencyKey)
	if err != nil {
		return "", fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	return key, nil
}

// ListJobDedupeIDs returns up to limit queued job IDs matching the dedupe
// identity from {tenant:ctl-job}:idx:dedupe:<sha256>.
func (s *EntityStore) ListJobDedupeIDs(ctx context.Context, tenantID, impactIdentitySHA256, idempotencyKey string, isImpact bool, cursor string, limit int) ([]string, string, error) {
	if cursor != "" {
		if err := checkID("cursor", cursor); err != nil {
			return nil, "", fmt.Errorf("%w: %w", ErrBadInput, err)
		}
	}
	idxKey, err := resolveJobDedupeIndexKey(tenantID, impactIdentitySHA256, idempotencyKey, isImpact)
	if err != nil {
		return nil, "", err
	}
	return s.scanLexMembers(ctx, idxKey, cursor, limit)
}

// PruneJobDedupeIDs lazily removes stale job IDs from {tenant:ctl-job}:idx:dedupe:<sha256>.
func (s *EntityStore) PruneJobDedupeIDs(ctx context.Context, tenantID, impactIdentitySHA256, idempotencyKey string, isImpact bool, jobIDs ...string) error {
	if len(jobIDs) == 0 {
		return nil
	}
	idxKey, err := resolveJobDedupeIndexKey(tenantID, impactIdentitySHA256, idempotencyKey, isImpact)
	if err != nil {
		return err
	}
	return s.pruneIndexMembers(ctx, idxKey, jobIDs...)
}

func resolveJobFilterIndexKey(idx JobFilterIndex) (string, error) {
	switch idx.Kind {
	case JobFilterState:
		key, err := JobStateIndexKey(idx.State)
		if err != nil {
			return "", fmt.Errorf("%w: %w", ErrBadInput, err)
		}
		return key, nil
	case JobFilterTenant:
		key, err := JobTenantIndexKey(idx.TenantID)
		if err != nil {
			return "", fmt.Errorf("%w: %w", ErrBadInput, err)
		}
		return key, nil
	case JobFilterRepository:
		key, err := JobRepositoryIndexKey(idx.RepositoryID)
		if err != nil {
			return "", fmt.Errorf("%w: %w", ErrBadInput, err)
		}
		return key, nil
	case JobFilterPool:
		key, err := JobPoolIndexKey(idx.PoolID)
		if err != nil {
			return "", fmt.Errorf("%w: %w", ErrBadInput, err)
		}
		return key, nil
	default:
		return "", fmt.Errorf("%w: unknown job filter index kind %q", ErrBadInput, idx.Kind)
	}
}

// ListJobFilterIDs returns up to limit job IDs from one same-slot filter secondary
// index (state, tenant, repository, or pool) ordered lexicographically after cursor.
func (s *EntityStore) ListJobFilterIDs(ctx context.Context, idx JobFilterIndex, cursor string, limit int) ([]string, string, error) {
	if cursor != "" {
		if err := checkID("cursor", cursor); err != nil {
			return nil, "", fmt.Errorf("%w: %w", ErrBadInput, err)
		}
	}
	idxKey, err := resolveJobFilterIndexKey(idx)
	if err != nil {
		return nil, "", err
	}
	return s.scanLexMembers(ctx, idxKey, cursor, limit)
}

// PruneJobFilterIDs lazily removes stale job IDs from one same-slot filter secondary index.
func (s *EntityStore) PruneJobFilterIDs(ctx context.Context, idx JobFilterIndex, jobIDs ...string) error {
	if len(jobIDs) == 0 {
		return nil
	}
	idxKey, err := resolveJobFilterIndexKey(idx)
	if err != nil {
		return err
	}
	return s.pruneIndexMembers(ctx, idxKey, jobIDs...)
}

func parseAdmissionCounter(val any) (int64, error) {
	if val == nil {
		return 0, nil
	}
	raw, ok := val.(string)
	if !ok {
		return 0, fmt.Errorf("redisstore: malformed job admission counter %T", val)
	}
	n, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("redisstore: invalid job admission counter %q: %w", raw, err)
	}
	if n < 0 {
		return 0, nil
	}
	return n, nil
}

// encodeLuaCJSONString matches Valkey/Redis lua-cjson's cjson.encode(str)
// byte-for-byte so Go callers compute the exact same hash field keys as the
// job admission Lua scripts (notably leaving '&', '<', '>' unescaped while
// escaping '/', '"', '\\', control bytes 0x00..0x1f, and 0x7f).
func encodeLuaCJSONString(s string) string {
	var b strings.Builder
	b.Grow(len(s) + 2)
	b.WriteByte('"')
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch c {
		case '"':
			b.WriteString(`\"`)
		case '\\':
			b.WriteString(`\\`)
		case '/':
			b.WriteString(`\/`)
		case '\b':
			b.WriteString(`\b`)
		case '\f':
			b.WriteString(`\f`)
		case '\n':
			b.WriteString(`\n`)
		case '\r':
			b.WriteString(`\r`)
		case '\t':
			b.WriteString(`\t`)
		default:
			if c < 0x20 || c == 0x7f {
				fmt.Fprintf(&b, `\u%04x`, c)
			} else {
				b.WriteByte(c)
			}
		}
	}
	b.WriteByte('"')
	return b.String()
}

// LoadTenantJobCounts reads the maintained queued and active job counts for
// tenantID directly from {tenant:ctl-job}:adm in a single HMGet RPC.
func (s *EntityStore) LoadTenantJobCounts(ctx context.Context, tenantID string) (queued, active int64, err error) {
	if tenantID == "" {
		return 0, 0, ErrBadInput
	}
	tenantKey := encodeLuaCJSONString(tenantID)
	admKey := JobAdmissionCountersKey()
	c, err := s.pin.Cmdable(ctx, admKey)
	if err != nil {
		return 0, 0, err
	}
	vals, err := c.HMGet(ctx, admKey, tenantKey+":queued", tenantKey+":active").Result()
	if err != nil {
		return 0, 0, fmt.Errorf("redisstore: load tenant job counts: %w", err)
	}
	if len(vals) != 2 {
		return 0, 0, fmt.Errorf("redisstore: unexpected tenant job count reply length %d", len(vals))
	}
	queued, err = parseAdmissionCounter(vals[0])
	if err != nil {
		return 0, 0, err
	}
	active, err = parseAdmissionCounter(vals[1])
	if err != nil {
		return 0, 0, err
	}
	return queued, active, nil
}
