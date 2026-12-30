package auth

import (
	"context"
	"time"
)

const (
	// DefaultRevocationChangesMaxLen bounds the approximate length of the {auth}:revocation:changes stream.
	DefaultRevocationChangesMaxLen = 4096

	// RevocationStreamZeroID is the sentinel stream cursor before any delta entry exists.
	RevocationStreamZeroID = "0-0"

	// DefaultRevocationDeltaBatch bounds incremental revocation delta fetches per page.
	DefaultRevocationDeltaBatch = 256
)

// WebhookReplayOutcome classifies the result of checking a webhook-id in a durable store.
type WebhookReplayOutcome int

const (
	// WebhookReplayUnavailable indicates the backing store could not be reached or errored.
	WebhookReplayUnavailable WebhookReplayOutcome = iota
	// WebhookReplayFresh indicates webhook-id was not seen before and is now recorded.
	WebhookReplayFresh
	// WebhookReplayDuplicate indicates webhook-id was already recorded within TTL.
	WebhookReplayDuplicate
)

// RevocationStore is the server-side persistence and delta-sync interface used
// by RevocationSyncer and LifecycleWebhookHandler. Server binaries wire a
// Valkey-backed implementation from internal/authstore.
type RevocationStore interface {
	RevokeSubjectAt(ctx context.Context, sub string, ttl time.Duration, eventAt time.Time) (revoked, ok bool, epoch int64, err error)
	UnrevokeSubjectAt(ctx context.Context, sub string, ttl time.Duration, eventAt time.Time) (cleared, ok bool, epoch int64, err error)
	RevokeJTI(ctx context.Context, jti string, ttl time.Duration) (ok bool, epoch int64, err error)
	Epoch(ctx context.Context) (int64, error)
	Snapshot(ctx context.Context) (RevocationSnapshot, error)
	ReadChanges(ctx context.Context, lastID string, count int) (events []RevocationChange, nextID string, gap bool, err error)
	CheckAndRecordWebhookID(ctx context.Context, webhookID string, ttl time.Duration) (WebhookReplayOutcome, error)
	ForgetWebhookID(ctx context.Context, webhookID string) error
}
