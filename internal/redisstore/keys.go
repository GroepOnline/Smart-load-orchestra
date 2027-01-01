package redisstore

import (
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

// Key builders for the single-slot keyspace. Every key carries a {tag} so a
// script call never leaves its cluster slot; ids are validated so an id can
// never break the tag or collide with another key family.

var errBadID = fmt.Errorf("%w: identifier must be non-empty and exclude '{' or '}'", ErrKey)

func checkID(kind, id string) error {
	if id == "" || strings.ContainsAny(id, "{}") {
		return fmt.Errorf("%w: %s %q", errBadID, kind, id)
	}
	return nil
}

func tagged(kind, id string) (string, error) {
	if err := checkID(kind, id); err != nil {
		return "", err
	}
	return "{" + kind + ":" + id + "}", nil
}

// PoolBase returns the slot base "{pool:<pid>}" every pool key derives from.
func PoolBase(poolID string) (string, error) { return tagged("pool", poolID) }

// PoolCtrKey holds pool counters: seq (fence generation) and inflight.
func PoolCtrKey(poolID string) (string, error) {
	base, err := PoolBase(poolID)
	if err != nil {
		return "", err
	}
	return base + ":ctr", nil
}

// PoolSystemKey is the {pool:<pid>}:sys:<sid> hash for a registered system.
func PoolSystemKey(poolID, sysID string) (string, error) {
	base, err := PoolBase(poolID)
	if err != nil {
		return "", err
	}
	if err := checkID("system", sysID); err != nil {
		return "", err
	}
	return base + ":sys:" + sysID, nil
}

// PoolSystemOffersKey is the {pool:<pid>}:sys:<sid>:offers zset indexing
// pending offered attempts for a single runner (attempt_id -> accept lease expiry).
func PoolSystemOffersKey(poolID, sysID string) (string, error) {
	sysKey, err := PoolSystemKey(poolID, sysID)
	if err != nil {
		return "", err
	}
	return sysKey + ":offers", nil
}

// PoolSystemLeasesKey is the {pool:<pid>}:sys:<sid>:leases zset indexing
// active leases held by a single runner (attempt_id -> lease expiry).
func PoolSystemLeasesKey(poolID, sysID string) (string, error) {
	sysKey, err := PoolSystemKey(poolID, sysID)
	if err != nil {
		return "", err
	}
	return sysKey + ":leases", nil
}

// PoolSystemLeasesBackfillCompleteKey returns the same-slot durable completion
// marker "{pool:<pid>}:idx:sys-leases-backfill-complete" for one pool's
// per-system lease index backfill.
func PoolSystemLeasesBackfillCompleteKey(poolID string) (string, error) {
	base, err := PoolBase(poolID)
	if err != nil {
		return "", err
	}
	return base + ":idx:sys-leases-backfill-complete", nil
}

// PoolSystemBurstStartsKey is the {pool:<pid>}:sys:<sid>:burst_starts zset
// indexing recent http-burst attempt assignments (attempt_id -> assigned_ms).
func PoolSystemBurstStartsKey(poolID, sysID string) (string, error) {
	sysKey, err := PoolSystemKey(poolID, sysID)
	if err != nil {
		return "", err
	}
	return sysKey + ":burst_starts", nil
}

// PoolAttemptKey is the {pool:<pid>}:att:<aid> hash for an attempt.
func PoolAttemptKey(poolID, attemptID string) (string, error) {
	base, err := PoolBase(poolID)
	if err != nil {
		return "", err
	}
	if err := checkID("attempt", attemptID); err != nil {
		return "", err
	}
	return base + ":att:" + attemptID, nil
}

// PoolAttemptLogStreamKey is the {pool:<pid>}:att:<aid>:log_stream bounded
// Valkey Stream in the same pool hash slot as {pool:<pid>}:att:<aid>:logs.
func PoolAttemptLogStreamKey(poolID, attemptID string) (string, error) {
	attKey, err := PoolAttemptKey(poolID, attemptID)
	if err != nil {
		return "", err
	}
	return attKey + ":log_stream", nil
}

// PoolNotifyChannel returns the slot-tagged Valkey Pub/Sub channel
// "{pool:<pid>}:ch:node" shared by all runners connected to poolID.
func PoolNotifyChannel(poolID string) (string, error) {
	base, err := PoolBase(poolID)
	if err != nil {
		return "", err
	}
	return base + ":ch:node", nil
}

// PoolSystemNotifyChannel returns the slot-tagged Valkey Pub/Sub channel
// "{pool:<pid>}:ch:sys:<sid>" for targeted system notifications.
func PoolSystemNotifyChannel(poolID, sysID string) (string, error) {
	base, err := PoolBase(poolID)
	if err != nil {
		return "", err
	}
	if err := checkID("system", sysID); err != nil {
		return "", err
	}
	return base + ":ch:sys:" + sysID, nil
}

// PoolAttemptLogChannel returns the slot-tagged Valkey Pub/Sub channel
// "{pool:<pid>}:ch:att:<aid>:logs" for live attempt log notifications.
func PoolAttemptLogChannel(poolID, attemptID string) (string, error) {
	base, err := PoolBase(poolID)
	if err != nil {
		return "", err
	}
	if err := checkID("attempt", attemptID); err != nil {
		return "", err
	}
	return base + ":ch:att:" + attemptID + ":logs", nil
}

// EventNotifyChannel returns the slot-tagged Valkey Pub/Sub channel
// "{tenant:ctl-event}:ch:arrivals" used to wake telemetry event hubs.
func EventNotifyChannel() string {
	return "{tenant:ctl-event}:ch:arrivals"
}

// PoolAttemptArtifactsKey is the {pool:<pid>}:att:<aid>:artifacts hash
// indexing committed build artifacts for an attempt in the same pool slot.
func PoolAttemptArtifactsKey(poolID, attemptID string) (string, error) {
	attKey, err := PoolAttemptKey(poolID, attemptID)
	if err != nil {
		return "", err
	}
	return attKey + ":artifacts", nil
}

// PoolAttemptPendingArtifactsKey is the {pool:<pid>}:att:<aid>:artifacts:pending
// hash staging PUT-presigned build artifacts until upload completion and
// server-side verification commit them to PoolAttemptArtifactsKey.
func PoolAttemptPendingArtifactsKey(poolID, attemptID string) (string, error) {
	attKey, err := PoolAttemptKey(poolID, attemptID)
	if err != nil {
		return "", err
	}
	return attKey + ":artifacts:pending", nil
}

// AttemptArtifactRecord is the JSON metadata stored per artifact_path field in
// {pool:<pid>}:att:<aid>:artifacts once a PUT upload has succeeded and been
// committed.
type AttemptArtifactRecord struct {
	ArtifactPath string    `json:"artifact_path"`
	StorageKey   string    `json:"storage_key"`
	JobID        string    `json:"job_id"`
	TenantID     string    `json:"tenant_id"`
	TrustTier    string    `json:"trust_tier"`
	SHA256       string    `json:"sha256,omitempty"`
	SizeBytes    int64     `json:"size_bytes,omitempty"`
	RecordedAt   time.Time `json:"recorded_at"`
}

// AttemptPendingArtifactRecord is the JSON metadata staged per upload_id in
// {pool:<pid>}:att:<aid>:artifacts:pending when a worker presigns a PUT upload.
type AttemptPendingArtifactRecord struct {
	UploadID     string            `json:"upload_id"`
	ArtifactPath string            `json:"artifact_path"`
	StorageKey   string            `json:"storage_key"`
	JobID        string            `json:"job_id"`
	TenantID     string            `json:"tenant_id"`
	TrustTier    string            `json:"trust_tier"`
	SHA256       string            `json:"sha256,omitempty"`
	SizeBytes    int64             `json:"size_bytes,omitempty"`
	HasSizeBytes bool              `json:"has_size_bytes,omitempty"`
	BoundHeaders map[string]string `json:"bound_headers,omitempty"`
	RecordedAt   time.Time         `json:"recorded_at"`
}

// PoolLeasesKey is the {pool:<pid>}:leases zset (attempt_id -> lease expiry).
func PoolLeasesKey(poolID string) (string, error) {
	base, err := PoolBase(poolID)
	if err != nil {
		return "", err
	}
	return base + ":leases", nil
}

// BudgetBase returns the slot base "{bud:<bid>}" every budget key derives from.
func BudgetBase(budgetID string) (string, error) { return tagged("bud", budgetID) }

// BudgetKey is the {bud:<bid>} hash holding limit, spent and reserved units.
func BudgetKey(budgetID string) (string, error) { return BudgetBase(budgetID) }

// BudgetReservationsKey is the {bud:<bid>}:resv hash (reservation -> estimate).
func BudgetReservationsKey(budgetID string) (string, error) {
	base, err := BudgetBase(budgetID)
	if err != nil {
		return "", err
	}
	return base + ":resv", nil
}

// BudgetReservationExpiryKey is the {bud:<bid>}:resv_exp zset (id -> expiry).
func BudgetReservationExpiryKey(budgetID string) (string, error) {
	base, err := BudgetBase(budgetID)
	if err != nil {
		return "", err
	}
	return base + ":resv_exp", nil
}

// BudgetActiveExpiryKey holds claimed attempt reservations. Only the
// authoritative pool-slot lifecycle can release or settle these obligations.
func BudgetActiveExpiryKey(budgetID string) (string, error) {
	base, err := BudgetBase(budgetID)
	if err != nil {
		return "", err
	}
	return base + ":resv_active_exp", nil
}

// PoolBudgetActionsKey holds due accounting actions published by pool scripts.
func PoolBudgetActionsKey(poolID string) (string, error) {
	base, err := PoolBase(poolID)
	if err != nil {
		return "", err
	}
	return base + ":budget_actions", nil
}

// PoolCancelActionsKey holds independently durable cancellation propagation
// obligations. It is separate from lifecycle/budget actions because active
// cancellation can remain open long after the current runtime state and budget
// obligation have been reconciled.
func PoolCancelActionsKey(poolID string) (string, error) {
	base, err := PoolBase(poolID)
	if err != nil {
		return "", err
	}
	return base + ":cancel_actions", nil
}

// PoolBacklogKey is the {pool:<pid>}:backlog sorted set indexing queued jobs
// waiting on pool capacity in priority/enqueue order.
func PoolBacklogKey(poolID string) (string, error) {
	base, err := PoolBase(poolID)
	if err != nil {
		return "", err
	}
	return base + ":backlog", nil
}

// PoolBacklogEnqueuedKey is the {pool:<pid>}:backlog:enqueued hash mapping
// queued job_id -> enqueue timestamp in milliseconds.
func PoolBacklogEnqueuedKey(poolID string) (string, error) {
	base, err := PoolBase(poolID)
	if err != nil {
		return "", err
	}
	return base + ":backlog:enqueued", nil
}

// PoolBacklogTenantsKey is the {pool:<pid>}:backlog:tenants hash mapping
// tenant_id -> count of queued backlog jobs in the pool.
func PoolBacklogTenantsKey(poolID string) (string, error) {
	base, err := PoolBase(poolID)
	if err != nil {
		return "", err
	}
	return base + ":backlog:tenants", nil
}

// PoolBacklogTenantKey is the {pool:<pid>}:backlog:tenant:<tid> sorted set
// indexing one tenant's queued jobs within the pool's hash slot.
func PoolBacklogTenantKey(poolID, tenantID string) (string, error) {
	base, err := PoolBase(poolID)
	if err != nil {
		return "", err
	}
	if err := checkID("tenant", tenantID); err != nil {
		return "", err
	}
	return base + ":backlog:tenant:" + tenantID, nil
}

// PoolBacklogPreemptKey is the {pool:<pid>}:backlog:preempt hash storing
// same-slot preemption tracking records (att:<aid>) and per-job attempt
// generation / preemption counts (job:<jid>).
func PoolBacklogPreemptKey(poolID string) (string, error) {
	base, err := PoolBase(poolID)
	if err != nil {
		return "", err
	}
	return base + ":backlog:preempt", nil
}

// PoolBacklogActivePoolsKey returns the single-slot sorted set tracking pool
// IDs that currently have queued backlog entries.
func PoolBacklogActivePoolsKey() string {
	return "{tenant:ctl-pool}:idx:backlog:active"
}

// PoolBacklogWakePoolsKey returns the single-slot sorted set tracking pool IDs
// where capacity just opened and immediate backlog drain is requested.
func PoolBacklogWakePoolsKey() string {
	return "{tenant:ctl-pool}:idx:backlog:wake"
}

// PoolBacklogWakeChannel returns the Valkey Pub/Sub channel used to notify the
// control-plane backlog dispatcher immediately when node capacity opens.
func PoolBacklogWakeChannel() string {
	return "{tenant:ctl-pool}:ch:backlog:wake"
}

// BudgetSettledKey is the {bud:<bid>}:settled hash making settles idempotent.
func BudgetSettledKey(budgetID string) (string, error) {
	base, err := BudgetBase(budgetID)
	if err != nil {
		return "", err
	}
	return base + ":settled", nil
}

// BudgetSettledIndexKey is the {bud:<bid>}:settled_idx sorted set indexing
// settled reservations lexicographically by zero-padded timestamp and id.
func BudgetSettledIndexKey(budgetID string) (string, error) {
	base, err := BudgetBase(budgetID)
	if err != nil {
		return "", err
	}
	return base + ":settled_idx", nil
}

// TenantKey returns the {tenant:<tid>} tenant slot base.
func TenantKey(tenantID string) (string, error) { return tagged("tenant", tenantID) }

// EventStreamKey returns the {ev:<n>} event-stream slot base for a shard,
// enforcing the domain event-shard bounds [domain.EventShardMin, domain.EventShardMax].
func EventStreamKey(shard int) (string, error) {
	if !domain.ValidEventShard(shard) {
		return "", fmt.Errorf("%w: event shard %d", errBadID, shard)
	}
	return "{ev:" + strconv.Itoa(shard) + "}", nil
}

// LogKey returns the {log:<id>} log slot base.
func LogKey(logID string) (string, error) { return tagged("log", logID) }

// DeadLetterKey returns the per-subscription hash-tagged DLQ key "{dlq:<subId>}".
func DeadLetterKey(subID string) (string, error) { return tagged("dlq", subID) }

// DeadLetterIndexKey returns the same-slot ZSET index key "{dlq:<subId>}:idx"
// ordering dead-letter entries by FirstFailedAt then ID.
func DeadLetterIndexKey(subID string) (string, error) {
	base, err := DeadLetterKey(subID)
	if err != nil {
		return "", err
	}
	return base + ":idx", nil
}

// DeadLetterIndexReadyKey returns the same-slot readiness marker key
// "{dlq:<subId>}:idx:ready" indicating that "{dlq:<subId>}:idx" contains
// every entry stored in "{dlq:<subId>}".
func DeadLetterIndexReadyKey(subID string) (string, error) {
	idxKey, err := DeadLetterIndexKey(subID)
	if err != nil {
		return "", err
	}
	return idxKey + ":ready", nil
}

// HashTag extracts the {tag} a key is routed on: the substring between the
// first '{' and the first '}' after it, when non-empty; otherwise the key.
func HashTag(key string) string {
	open := strings.IndexByte(key, '{')
	if open < 0 {
		return key
	}
	close := strings.IndexByte(key[open+1:], '}')
	if close <= 0 {
		return key
	}
	return key[open+1 : open+1+close]
}

var crc16tab [256]uint16

func init() {
	for i := range crc16tab {
		sum := uint16(i) << 8
		for range 8 {
			if sum&0x8000 != 0 {
				sum = sum<<1 ^ 0x1021
			} else {
				sum <<= 1
			}
		}
		crc16tab[i] = sum
	}
}

func crc16(key string) uint16 {
	var sum uint16
	for i := 0; i < len(key); i++ {
		sum = sum<<8 ^ crc16tab[(sum>>8)^uint16(key[i])&0x00ff]
	}
	return sum
}

// Slot maps a key onto the cluster slot space. The modulus derives the slot
// count at compile time instead of pinning a protocol literal.
func Slot(key string) uint16 { return crc16(HashTag(key)) % (1 << 14) }

// SameSlot reports whether two keys land in the same cluster slot.
func SameSlot(a, b string) bool { return Slot(a) == Slot(b) }

// AssertSameSlot rejects an empty key list or keys spread over more than one
// cluster slot, before any of them reaches a server.
func AssertSameSlot(keys []string) error {
	if len(keys) == 0 {
		return fmt.Errorf("%w: no keys to route", ErrKey)
	}
	slot := Slot(keys[0])
	for _, k := range keys[1:] {
		if Slot(k) != slot {
			return fmt.Errorf("%w: key %q is not in the slot of %q", ErrKey, k, keys[0])
		}
	}
	return nil
}
