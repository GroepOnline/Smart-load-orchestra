package redisstore

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"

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
