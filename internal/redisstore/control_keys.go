package redisstore

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

// EntitySlotKey returns the single-slot entity hash key "{tenant:ctl-<kind>}:ent:<id>".
func EntitySlotKey(kind domain.EntityKind, id string) (string, error) {
	if !kind.Valid() {
		return "", fmt.Errorf("%w: unknown entity kind %q", ErrKey, kind)
	}
	if err := checkID("entity", id); err != nil {
		return "", err
	}
	base, err := TenantKey("ctl-" + string(kind))
	if err != nil {
		return "", err
	}
	return base + ":ent:" + id, nil
}

// EntityIndexKey returns the single-slot sorted index "{tenant:ctl-<kind>}:idx".
func EntityIndexKey(kind domain.EntityKind) (string, error) {
	if !kind.Valid() {
		return "", fmt.Errorf("%w: unknown entity kind %q", ErrKey, kind)
	}
	base, err := TenantKey("ctl-" + string(kind))
	if err != nil {
		return "", err
	}
	return base + ":idx", nil
}

func entityOutboxKey(kind domain.EntityKind, suffix string) (string, error) {
	if !kind.Valid() {
		return "", fmt.Errorf("%w: unknown entity kind %q", ErrKey, kind)
	}
	base, err := TenantKey("ctl-" + string(kind))
	if err != nil {
		return "", err
	}
	return base + suffix, nil
}

// EntityLifecycleKey returns the persistent per-ID incarnation counter
// "{tenant:ctl-<kind>}:life:<id>". It survives deletes so a recreated
// client-supplied ID never shares mutation state with a prior incarnation.
func EntityLifecycleKey(kind domain.EntityKind, id string) (string, error) {
	if !kind.Valid() {
		return "", fmt.Errorf("%w: unknown entity kind %q", ErrKey, kind)
	}
	if err := checkID("entity", id); err != nil {
		return "", err
	}
	base, err := TenantKey("ctl-" + string(kind))
	if err != nil {
		return "", err
	}
	return base + ":life:" + id, nil
}

// EntityOutboxItemsKey returns the same-kind-slot mutation journal hash.
func EntityOutboxItemsKey(kind domain.EntityKind) (string, error) {
	return entityOutboxKey(kind, ":outbox:items")
}

// EntityOutboxPendingKey returns the same-kind-slot unpublished mutation index.
func EntityOutboxPendingKey(kind domain.EntityKind) (string, error) {
	return entityOutboxKey(kind, ":outbox:pending")
}

// EntityOutboxExpiresKey returns the same-kind-slot journal expiry index.
func EntityOutboxExpiresKey(kind domain.EntityKind) (string, error) {
	return entityOutboxKey(kind, ":outbox:expires")
}

// EntityOutboxQuarantineKey returns the same-kind-slot malformed-journal index.
func EntityOutboxQuarantineKey(kind domain.EntityKind) (string, error) {
	return entityOutboxKey(kind, ":outbox:quarantine")
}

// EntityOutboxMetaKey returns the same-kind-slot journal sequence metadata.
func EntityOutboxMetaKey(kind domain.EntityKind) (string, error) {
	return entityOutboxKey(kind, ":outbox:meta")
}

// RuleOrderSlotKey returns "{tenant:ctl-rule-order}:ent:order".
func RuleOrderSlotKey() string { return "{tenant:ctl-rule-order}:ent:order" }

// RuleOrderIndexKey returns "{tenant:ctl-rule-order}:idx".
func RuleOrderIndexKey() string { return "{tenant:ctl-rule-order}:idx" }

// RuleVersionKey returns "{tenant:ctl-rule-ver-<ruleID>}:v:<rev>".
func RuleVersionKey(ruleID string, rev int64) (string, error) {
	if rev < 1 {
		return "", fmt.Errorf("%w: revision %d must be >= 1", ErrKey, rev)
	}
	base, err := TenantKey("ctl-rule-ver-" + ruleID)
	if err != nil {
		return "", err
	}
	return base + ":v:" + strconv.FormatInt(rev, 10), nil
}

// RuleVersionIndexKey returns "{tenant:ctl-rule-ver-<ruleID>}:idx".
func RuleVersionIndexKey(ruleID string) (string, error) {
	base, err := TenantKey("ctl-rule-ver-" + ruleID)
	if err != nil {
		return "", err
	}
	return base + ":idx", nil
}

// SchemaDocKey returns "{tenant:ctl-schema}:ent:<kind>".
func SchemaDocKey(kind domain.EntityKind) (string, error) {
	if !kind.Valid() {
		return "", fmt.Errorf("%w: unknown entity kind %q", ErrKey, kind)
	}
	return "{tenant:ctl-schema}:ent:" + string(kind), nil
}

// SchemaIndexKey returns "{tenant:ctl-schema}:idx".
func SchemaIndexKey() string { return "{tenant:ctl-schema}:idx" }

// SyncProposalDocKey returns "{tenant:ctl-sync-proposal}:ent:<id>".
func SyncProposalDocKey(id string) (string, error) {
	if err := checkID("sync-proposal", id); err != nil {
		return "", err
	}
	return "{tenant:ctl-sync-proposal}:ent:" + id, nil
}

// SyncProposalIndexKey returns "{tenant:ctl-sync-proposal}:idx".
func SyncProposalIndexKey() string { return "{tenant:ctl-sync-proposal}:idx" }

// ConfigRevisionKey returns "{tenant:ctl-config-rev}:ent:rev".
func ConfigRevisionKey() string { return "{tenant:ctl-config-rev}:ent:rev" }

// ConfigRevisionIndexKey returns "{tenant:ctl-config-rev}:idx".
func ConfigRevisionIndexKey() string { return "{tenant:ctl-config-rev}:idx" }

// ExclusiveLeaseKey returns "{tenant:exl}:lease:<key>".
func ExclusiveLeaseKey(key string) (string, error) {
	if err := checkID("exclusive-lease", key); err != nil {
		return "", err
	}
	return "{tenant:exl}:lease:" + key, nil
}

// ExclusiveLeaseIndexKey returns "{tenant:exl}:exp".
func ExclusiveLeaseIndexKey() string { return "{tenant:exl}:exp" }

// IdempotencySlotKey returns "{tenant:<tid>}:idem:<hex(sha256(scopedKey))>".
func IdempotencySlotKey(tenantID, scopedKey string) (string, error) {
	base, err := TenantKey(tenantID)
	if err != nil {
		return "", err
	}
	if scopedKey == "" {
		return "", fmt.Errorf("%w: empty idempotency key", ErrKey)
	}
	sum := sha256.Sum256([]byte(scopedKey))
	return base + ":idem:" + hex.EncodeToString(sum[:]), nil
}

// CredentialHandlesKey returns the slot-pinned revocation ledger hash key
// "{tenant:cred}:handles:<attemptID>".
func CredentialHandlesKey(attemptID string) (string, error) {
	if err := checkID("attempt", attemptID); err != nil {
		return "", err
	}
	base, err := TenantKey("cred")
	if err != nil {
		return "", err
	}
	return base + ":handles:" + attemptID, nil
}

// JobAdmissionCountersKey returns the per-job-slot quota counter hash.
func JobAdmissionCountersKey() string { return "{tenant:ctl-job}:adm" }

// JobAdmissionMembersKey returns the per-job-slot admission member hash.
func JobAdmissionMembersKey() string { return "{tenant:ctl-job}:adm_members" }

// JobConcurrencyQueuedIndexKey returns the same-slot sorted set tracking
// workflow-concurrency groups that have queued or unpromoted jobs.
func JobConcurrencyQueuedIndexKey() string { return "{tenant:ctl-job}:idx:conc_queued" }

// JobSecondaryIndexBackfillCompleteKey returns the same-slot durable completion
// marker for the one-time secondary index startup backfill.
func JobSecondaryIndexBackfillCompleteKey() string { return "{tenant:ctl-job}:idx-backfill-complete" }

// JobConcurrencyQueuedMember encodes one exact workflow-concurrency group
// identity as "<repository_id>:<lower(group)>" for {tenant:ctl-job}:idx:conc_queued.
func JobConcurrencyQueuedMember(repositoryID int64, group string) (string, error) {
	if repositoryID < 1 || repositoryID > 9007199254740991 || group == "" || len(group) > 256 || strings.TrimSpace(group) != group {
		return "", fmt.Errorf("%w: malformed workflow concurrency group member", ErrKey)
	}
	for _, r := range group {
		if r < 0x20 || r > 0x7e {
			return "", fmt.Errorf("%w: malformed workflow concurrency group member", ErrKey)
		}
	}
	return strconv.FormatInt(repositoryID, 10) + ":" + strings.ToLower(group), nil
}

// ParseJobConcurrencyQueuedMember decodes a member of {tenant:ctl-job}:idx:conc_queued.
func ParseJobConcurrencyQueuedMember(member string) (int64, string, error) {
	rawRepoID, group, ok := strings.Cut(member, ":")
	if !ok || rawRepoID == "" || group == "" {
		return 0, "", fmt.Errorf("%w: malformed workflow concurrency group member %q", ErrKey, member)
	}
	repoID, err := strconv.ParseInt(rawRepoID, 10, 64)
	if err != nil {
		return 0, "", fmt.Errorf("%w: malformed workflow concurrency repository id %q", ErrKey, rawRepoID)
	}
	normalized, err := JobConcurrencyQueuedMember(repoID, group)
	if err != nil || normalized != member {
		return 0, "", fmt.Errorf("%w: malformed workflow concurrency group member %q", ErrKey, member)
	}
	return repoID, group, nil
}

// JobPullRequestIndexKey returns the same-slot per-PR sorted set
// "{tenant:ctl-job}:idx:pr:<sha256>" tracking non-terminal pull_request job IDs.
func JobPullRequestIndexKey(repositoryID, pullNumber int64) (string, error) {
	if repositoryID < 1 || repositoryID > 9007199254740991 || pullNumber < 1 || pullNumber > 9007199254740991 {
		return "", fmt.Errorf("%w: exact pull-request index identity must use positive JSON-safe integers", ErrKey)
	}
	base, err := TenantKey("ctl-job")
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256([]byte("repository-id:" + strconv.FormatInt(repositoryID, 10) + "\x00pull:" + strconv.FormatInt(pullNumber, 10)))
	return base + ":idx:pr:" + hex.EncodeToString(sum[:]), nil
}

// JobPullRequestNoopIndexKey returns the sentinel key passed when a job has no PR index.
func JobPullRequestNoopIndexKey() string { return "{tenant:ctl-job}:idx:pr:none" }

func validLowerHexSHA256(v string) bool {
	if len(v) != 64 {
		return false
	}
	for _, r := range v {
		if (r < '0' || r > '9') && (r < 'a' || r > 'f') {
			return false
		}
	}
	return true
}

// JobDedupeImpactIndexKey returns the same-slot per-dedupe sorted set
// "{tenant:ctl-job}:idx:dedupe:<sha256>" keyed by (tenant_id, impact_identity_sha256).
func JobDedupeImpactIndexKey(tenantID, impactIdentitySHA256 string) (string, error) {
	digest := strings.TrimPrefix(impactIdentitySHA256, "sha256:")
	if tenantID == "" || !validLowerHexSHA256(digest) {
		return "", fmt.Errorf("%w: malformed impact dedupe index identity", ErrKey)
	}
	base, err := TenantKey("ctl-job")
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256([]byte("impact\x00" + tenantID + "\x00sha256:" + digest))
	return base + ":idx:dedupe:" + hex.EncodeToString(sum[:]), nil
}

// JobDedupeIdempotencyIndexKey returns the same-slot per-dedupe sorted set
// "{tenant:ctl-job}:idx:dedupe:<sha256>" keyed by (tenant_id, idempotency_key).
func JobDedupeIdempotencyIndexKey(tenantID, idempotencyKey string) (string, error) {
	if tenantID == "" {
		return "", fmt.Errorf("%w: empty tenant id for dedupe index", ErrKey)
	}
	base, err := TenantKey("ctl-job")
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256([]byte("idem\x00" + tenantID + "\x00" + idempotencyKey))
	return base + ":idx:dedupe:" + hex.EncodeToString(sum[:]), nil
}

// JobDedupeNoopIndexKey returns the sentinel key passed when a job has no dedupe index.
func JobDedupeNoopIndexKey() string { return "{tenant:ctl-job}:idx:dedupe:none" }

// JobStateIndexKey returns the same-slot per-state sorted set
// "{tenant:ctl-job}:idx:state:<state>".
func JobStateIndexKey(state domain.JobState) (string, error) {
	if !state.Valid() {
		return "", fmt.Errorf("%w: invalid job state %q", ErrKey, state)
	}
	base, err := TenantKey("ctl-job")
	if err != nil {
		return "", err
	}
	return base + ":idx:state:" + string(state), nil
}

// JobStateNoopIndexKey returns the sentinel key passed when a job has no state index.
func JobStateNoopIndexKey() string { return "{tenant:ctl-job}:idx:state:none" }

// JobTenantIndexKey returns the same-slot per-tenant sorted set
// "{tenant:ctl-job}:idx:tenant:<sha256>".
func JobTenantIndexKey(tenantID string) (string, error) {
	if tenantID == "" {
		return "", fmt.Errorf("%w: empty tenant id for job filter index", ErrKey)
	}
	base, err := TenantKey("ctl-job")
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256([]byte("tenant\x00" + tenantID))
	return base + ":idx:tenant:" + hex.EncodeToString(sum[:]), nil
}

// JobTenantNoopIndexKey returns the sentinel key passed when a job has no tenant index.
func JobTenantNoopIndexKey() string { return "{tenant:ctl-job}:idx:tenant:none" }

// JobRepositoryIndexKey returns the same-slot per-repository sorted set
// "{tenant:ctl-job}:idx:repo:<repository_id>".
func JobRepositoryIndexKey(repositoryID int64) (string, error) {
	if repositoryID < 1 || repositoryID > 9007199254740991 {
		return "", fmt.Errorf("%w: repository id must be a positive JSON-safe integer", ErrKey)
	}
	base, err := TenantKey("ctl-job")
	if err != nil {
		return "", err
	}
	return base + ":idx:repo:" + strconv.FormatInt(repositoryID, 10), nil
}

// JobRepositoryNoopIndexKey returns the sentinel key passed when a job has no repository index.
func JobRepositoryNoopIndexKey() string { return "{tenant:ctl-job}:idx:repo:none" }

// JobPoolIndexKey returns the same-slot per-pool sorted set
// "{tenant:ctl-job}:idx:pool:<sha256>".
func JobPoolIndexKey(poolID string) (string, error) {
	if poolID == "" {
		return "", fmt.Errorf("%w: empty pool id for job filter index", ErrKey)
	}
	base, err := TenantKey("ctl-job")
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256([]byte("pool\x00" + poolID))
	return base + ":idx:pool:" + hex.EncodeToString(sum[:]), nil
}

// JobPoolNoopIndexKey returns the sentinel key passed when a job has no pool index.
func JobPoolNoopIndexKey() string { return "{tenant:ctl-job}:idx:pool:none" }

// RegistrationStatusIndexKey returns the same-slot per-status sorted set
// "{tenant:ctl-registration}:idx:status:<status>".
func RegistrationStatusIndexKey(status domain.RegistrationStatus) (string, error) {
	if !status.Valid() {
		return "", fmt.Errorf("%w: invalid registration status %q", ErrKey, status)
	}
	base, err := TenantKey("ctl-" + string(domain.KindRegistration))
	if err != nil {
		return "", err
	}
	return base + ":idx:status:" + string(status), nil
}

// RegistrationStatusBackfillCompleteKey returns the same-slot durable
// completion marker for the one-time registration status index backfill.
func RegistrationStatusBackfillCompleteKey() string {
	return "{tenant:ctl-registration}:idx-status-backfill-complete"
}

// SystemPoolIndexKey returns the same-slot per-pool sorted set
// "{tenant:ctl-system}:idx:pool:<poolID>" tracking system IDs in poolID.
func SystemPoolIndexKey(poolID string) (string, error) {
	if err := checkID("pool", poolID); err != nil {
		return "", err
	}
	base, err := TenantKey("ctl-" + string(domain.KindSystem))
	if err != nil {
		return "", err
	}
	return base + ":idx:pool:" + poolID, nil
}

// SystemPoolIndexBackfillCompleteKey returns the same-slot durable completion
// marker for the one-time system pool index startup backfill.
func SystemPoolIndexBackfillCompleteKey() string {
	return "{tenant:ctl-system}:idx-pool-backfill-complete"
}

// RulePoolIndexKey returns the same-slot per-pool sorted set
// "{tenant:ctl-rule}:idx:pool:<poolID>" tracking rule IDs in poolID.
func RulePoolIndexKey(poolID string) (string, error) {
	if err := checkID("pool", poolID); err != nil {
		return "", err
	}
	base, err := TenantKey("ctl-" + string(domain.KindRule))
	if err != nil {
		return "", err
	}
	return base + ":idx:pool:" + poolID, nil
}

// RulePoolIndexBackfillCompleteKey returns the same-slot durable completion
// marker for the one-time rule pool index startup backfill.
func RulePoolIndexBackfillCompleteKey() string {
	return "{tenant:ctl-rule}:idx-pool-backfill-complete"
}

// TenantQuotaTenantIndexKey returns the same-slot per-tenant sorted set
// "{tenant:ctl-tenant-quota}:idx:tenant:<sha256>" tracking quota IDs for tenantID.
func TenantQuotaTenantIndexKey(tenantID string) (string, error) {
	if tenantID == "" {
		return "", fmt.Errorf("%w: empty tenant id for tenant quota index", ErrKey)
	}
	base, err := TenantKey("ctl-" + string(domain.KindTenantQuota))
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256([]byte("tenant\x00" + tenantID))
	return base + ":idx:tenant:" + hex.EncodeToString(sum[:]), nil
}

// TenantQuotaTenantIndexBackfillCompleteKey returns the same-slot durable
// completion marker for the one-time tenant quota index startup backfill.
func TenantQuotaTenantIndexBackfillCompleteKey() string {
	return "{tenant:ctl-tenant-quota}:idx-tenant-backfill-complete"
}

// PullRequestAdmissionBarrierKey returns the same-job-slot temporary barrier
// key for one exact GitHub repository id and pull number.
func PullRequestAdmissionBarrierKey(repositoryID int64, pullNumber int64) (string, error) {
	if repositoryID < 1 || repositoryID > 9007199254740991 || pullNumber < 1 || pullNumber > 9007199254740991 {
		return "", fmt.Errorf("%w: exact pull-request cancellation identity must use positive JSON-safe integers", ErrKey)
	}
	base, err := TenantKey("ctl-job")
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256([]byte("repository-id:" + strconv.FormatInt(repositoryID, 10) + "\x00pull:" + strconv.FormatInt(pullNumber, 10)))
	return base + ":pr-cancel:" + hex.EncodeToString(sum[:]), nil
}

// PullRequestCancellationReportKey returns the same-job-slot durable recovery
// report key for one exact cancellation pass holder. Holder identity is hashed
// so the key remains bounded and exact while preserving operation separation.
func PullRequestCancellationReportKey(repositoryID int64, pullNumber int64, holderID string) (string, error) {
	if repositoryID < 1 || repositoryID > 9007199254740991 || pullNumber < 1 || pullNumber > 9007199254740991 || holderID == "" {
		return "", fmt.Errorf("%w: exact pull-request cancellation report identity must use positive JSON-safe integers and a holder", ErrKey)
	}
	base, err := TenantKey("ctl-job")
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256([]byte("repository-id:" + strconv.FormatInt(repositoryID, 10) + "\x00pull:" + strconv.FormatInt(pullNumber, 10) + "\x00holder:" + holderID))
	return base + ":pr-cancel-report:" + hex.EncodeToString(sum[:]), nil
}

// PoolJobMetaKey returns "{pool:<pid>}:job:<jid>:meta".
func PoolJobMetaKey(poolID, jobID string) (string, error) {
	base, err := PoolBase(poolID)
	if err != nil {
		return "", err
	}
	if err := checkID("job", jobID); err != nil {
		return "", err
	}
	return base + ":job:" + jobID + ":meta", nil
}

// OutboxItemsKey returns "{ev:<shard>}:items".
func OutboxItemsKey(shard int) (string, error) {
	base, err := EventStreamKey(shard)
	if err != nil {
		return "", err
	}
	return base + ":items", nil
}

// OutboxPendingKey returns "{ev:<shard>}:pending".
func OutboxPendingKey(shard int) (string, error) {
	base, err := EventStreamKey(shard)
	if err != nil {
		return "", err
	}
	return base + ":pending", nil
}

// OutboxStreamKey returns "{ev:<shard>}:stream", hash-tagged in the same slot
// as the shard's outbox items and pending keys.
func OutboxStreamKey(shard int) (string, error) {
	base, err := EventStreamKey(shard)
	if err != nil {
		return "", err
	}
	return base + ":stream", nil
}

// OutboxStreamMetaKey returns "{ev:<shard>}:stream_meta", the same-slot stream
// ID allocator state used by the atomic outbox bridge.
func OutboxStreamMetaKey(shard int) (string, error) {
	base, err := EventStreamKey(shard)
	if err != nil {
		return "", err
	}
	return base + ":stream_meta", nil
}
