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

// ExclusiveLeasePort serializes deployment or singleton-worker mutations behind
// strictly increasing fence tokens.
type ExclusiveLeasePort interface {
	Acquire(ctx context.Context, key, holderID string, fenceToken int64, expiresAt time.Time) (created bool, err error)
	AcquireNext(ctx context.Context, key, holderID string, expiresAt time.Time) (fenceToken int64, err error)
	Renew(ctx context.Context, key, holderID string, fenceToken int64, expiresAt time.Time) error
	Release(ctx context.Context, key, holderID string, fenceToken int64) error
	ReapExpired(ctx context.Context, now time.Time, limit int64) (reaped int64, err error)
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
