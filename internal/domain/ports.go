package domain

import (
	"context"
	"encoding/json"
	"time"
)

// Clock injects time so domain code never calls time.Now.
type Clock interface {
	Now() time.Time
}

// EntityStore is the revision-checked persistence boundary for all entities.
// Create maps to If-None-Match:* (412 on conflict); Save/Remove map to
// If-Match:"rev-<n>" (428 missing, 412 stale).
type EntityStore interface {
	Load(ctx context.Context, kind EntityKind, id string) (payload json.RawMessage, revision int64, err error)
	LoadWithLifecycle(ctx context.Context, kind EntityKind, id string) (payload json.RawMessage, revision int64, lifecycle string, err error)
	LoadLifecycle(ctx context.Context, kind EntityKind, id string) (lifecycle string, err error)
	Create(ctx context.Context, kind EntityKind, payload json.RawMessage) error
	Save(ctx context.Context, kind EntityKind, payload json.RawMessage, ifMatch int64) (revision int64, err error)
	Remove(ctx context.Context, kind EntityKind, id string, ifMatch int64) error
	Scan(ctx context.Context, kind EntityKind, cursor string, limit int) (items []json.RawMessage, next string, err error)
}

// AttemptLeasePort is the single-slot-per-pool atomic lease boundary
// (claim_attempt / renew_lease / complete_attempt / reap_expired_leases on
// {pool:<pid>}). Implementations must verify System status online on Claim
// and Renew, compare fence tokens numerically and return ErrFenceMismatch.
type AttemptLeasePort interface {
	Claim(ctx context.Context, poolID, attemptID, systemID string, leaseExpiresAtMs, nowMs int64) (fenceToken int64, err error)
	Renew(ctx context.Context, poolID, attemptID string, fenceToken, leaseExpiresAtMs, nowMs int64) error
	Complete(ctx context.Context, poolID, attemptID string, fenceToken int64, outcome AttemptState, measuredUsage, nowMs int64) error
	ReapExpired(ctx context.Context, poolID string, nowMs, limit int64) (attemptIDs []string, err error)
}

// ExclusiveLeasePort serializes deployment or singleton-worker mutations behind
// strictly increasing fence tokens.
type ExclusiveLeasePort interface {
	Acquire(ctx context.Context, key, holderID string, fenceToken int64, expiresAt time.Time) (created bool, err error)
	AcquireNext(ctx context.Context, key, holderID string, expiresAt time.Time) (fenceToken int64, err error)
	Renew(ctx context.Context, key, holderID string, fenceToken int64, expiresAt time.Time) error
	Release(ctx context.Context, key, holderID string, fenceToken int64) error
	ReapExpired(ctx context.Context, now time.Time, limit int64) (reaped int64, err error)
}

// BudgetPort is the atomic budget boundary (reserve / release / settle /
// reap_expired_reservations on {bud:<bid>}). Reserve requires est > 0 and
// Settle is idempotent per reservation via the settled hash.
type BudgetPort interface {
	Reserve(ctx context.Context, reservation BudgetReservation, nowMs int64) error
	Release(ctx context.Context, budgetID, reservationID string, nowMs int64) error
	Settle(ctx context.Context, budgetID, reservationID string, actualUnits, nowMs int64) (alreadySettled bool, err error)
	ReapExpired(ctx context.Context, budgetID string, nowMs, limit int64) (reservationIDs []string, err error)
}

// DurabilityPin pins a critical write to the primary connection owning the
// key's slot and waits for AOF durability before returning.
type DurabilityPin interface {
	Do(ctx context.Context, key string, fn func(ctx context.Context) error) error
}

// SchemaValidator validates a raw entity payload against the compiled
// Draft 2020-12 schema of its kind.
type SchemaValidator interface {
	Validate(ctx context.Context, kind EntityKind, payload json.RawMessage) error
}

// EventOutbox is the shard-routed event append/drain boundary feeding
// webhook fan-out.
type EventOutbox interface {
	Append(ctx context.Context, event Event) error
	Pending(ctx context.Context, shard int64, afterID string, limit int) (events []Event, err error)
	Ack(ctx context.Context, ids []string) error
}
