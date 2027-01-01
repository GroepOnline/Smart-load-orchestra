package redisstore

import (
	"context"
	"encoding/json"

	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore/ilbpolicy"
	"github.com/redis/go-redis/v9"
)

type pubSubCapableClient interface {
	Publish(ctx context.Context, channel string, message any) *redis.IntCmd
	Subscribe(ctx context.Context, channels ...string) *redis.PubSub
}

// ILBPolicyStateKey returns the single-slot durable ILB policy state document key.
func ILBPolicyStateKey() string { return ilbpolicy.StateKey }

// ILBPolicyIndexKey returns the single-slot index key for durable ILB policy state.
func ILBPolicyIndexKey() string { return ilbpolicy.IndexKey }

// ILBPolicyRevisionChannel returns the canonical Valkey Pub/Sub channel for ILB policy revisions.
func ILBPolicyRevisionChannel() string { return ilbpolicy.RevisionChannel }

// ILBPolicyCountersKey returns the single-slot Valkey hash key partitioning
// shadow/canary/active telemetry counters by policy digest and rollout epoch.
// Epoch 0 maps to the legacy digest-only key; positive epochs append :e<epoch>.
func ILBPolicyCountersKey(digest string, epoch int64) (string, error) {
	return ilbpolicy.CountersKey(digest, epoch, ErrKey)
}

type ilbPolicyStore struct{ store *EntityStore }

// LoadILBPolicyState reads the singleton durable ILB policy document and its revision.
func (s *ilbPolicyStore) LoadILBPolicyState(ctx context.Context) (json.RawMessage, int64, error) {
	return s.store.loadDoc(ctx, ILBPolicyStateKey())
}

// CreateILBPolicyState initializes the singleton durable ILB policy document (revision 1).
func (s *ilbPolicyStore) CreateILBPolicyState(ctx context.Context, payload json.RawMessage) error {
	return s.store.createDoc(ctx, ILBPolicyStateKey(), ILBPolicyIndexKey(), "state", payload)
}

// SaveILBPolicyState updates the singleton durable ILB policy document with If-Match CAS.
func (s *ilbPolicyStore) SaveILBPolicyState(ctx context.Context, payload json.RawMessage, ifMatch int64) (int64, error) {
	if ifMatch < 1 {
		return 0, ErrPreconditionRequired
	}
	return s.store.saveDoc(ctx, ILBPolicyStateKey(), ILBPolicyIndexKey(), "state", ifMatch, payload)
}

// IncrILBCounters increments digest-and-epoch-partitioned ILB telemetry counters
// in a single best-effort pipeline within the {tenant:ctl-ilb-policy} slot.
func IncrILBCounters(ctx context.Context, slots SlotClientProvider, digest string, epoch int64, deltas map[string]int64) error {
	return ilbpolicy.IncrCounters(ctx, slots, digest, epoch, deltas, ErrKey)
}

// IncrILBCounters increments digest-and-epoch-partitioned ILB telemetry counters
// in a single best-effort pipeline within the {tenant:ctl-ilb-policy} slot.
func (s *ilbPolicyStore) IncrILBCounters(ctx context.Context, digest string, epoch int64, deltas map[string]int64) error {
	return IncrILBCounters(ctx, s.store.pin, digest, epoch, deltas)
}

// LoadILBCounters loads all cluster-aggregated ILB telemetry counters for digest and epoch.
func (s *ilbPolicyStore) LoadILBCounters(ctx context.Context, digest string, epoch int64) (map[string]int64, error) {
	return ilbpolicy.LoadCounters(ctx, s.store.pin, digest, epoch, ErrKey)
}

// PublishILBPolicyUpdate broadcasts an ILB policy revision notification via Valkey Pub/Sub.
func (s *ilbPolicyStore) PublishILBPolicyUpdate(ctx context.Context, payload string) error {
	return ilbpolicy.PublishUpdate(ctx, s.store.pin, payload)
}

// SubscribeILBPolicyUpdates subscribes to Valkey Pub/Sub ILB policy revision notifications.
func (s *ilbPolicyStore) SubscribeILBPolicyUpdates(ctx context.Context) (<-chan string, func() error, error) {
	return ilbpolicy.SubscribeUpdates(ctx, s.store.pin)
}
