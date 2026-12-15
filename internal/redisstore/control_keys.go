package redisstore

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strconv"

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

// EntityKindMetaKey returns the single-slot per-kind metadata hash "{tenant:ctl-<kind>}:meta".
func EntityKindMetaKey(kind domain.EntityKind) (string, error) {
	if !kind.Valid() {
		return "", fmt.Errorf("%w: unknown entity kind %q", ErrKey, kind)
	}
	base, err := TenantKey("ctl-" + string(kind))
	if err != nil {
		return "", err
	}
	return base + ":meta", nil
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

// RuleOrderMetaKey returns "{tenant:ctl-rule-order}:meta".
func RuleOrderMetaKey() string { return "{tenant:ctl-rule-order}:meta" }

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

// SchemaMetaKey returns "{tenant:ctl-schema}:meta".
func SchemaMetaKey() string { return "{tenant:ctl-schema}:meta" }

// SyncProposalDocKey returns "{tenant:ctl-sync-proposal}:ent:<id>".
func SyncProposalDocKey(id string) (string, error) {
	if err := checkID("sync-proposal", id); err != nil {
		return "", err
	}
	return "{tenant:ctl-sync-proposal}:ent:" + id, nil
}

// SyncProposalIndexKey returns "{tenant:ctl-sync-proposal}:idx".
func SyncProposalIndexKey() string { return "{tenant:ctl-sync-proposal}:idx" }

// SyncProposalMetaKey returns "{tenant:ctl-sync-proposal}:meta".
func SyncProposalMetaKey() string { return "{tenant:ctl-sync-proposal}:meta" }

// ConfigRevisionKey returns "{tenant:ctl-config-rev}:ent:rev".
func ConfigRevisionKey() string { return "{tenant:ctl-config-rev}:ent:rev" }

// ConfigRevisionIndexKey returns "{tenant:ctl-config-rev}:idx".
func ConfigRevisionIndexKey() string { return "{tenant:ctl-config-rev}:idx" }

// ConfigRevisionMetaKey returns "{tenant:ctl-config-rev}:meta".
func ConfigRevisionMetaKey() string { return "{tenant:ctl-config-rev}:meta" }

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

// JobAdmissionCountersKey returns the per-job-slot quota counter hash.
func JobAdmissionCountersKey() string { return "{tenant:ctl-job}:adm" }

// JobAdmissionMembersKey returns the per-job-slot admission member hash.
func JobAdmissionMembersKey() string { return "{tenant:ctl-job}:adm_members" }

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
