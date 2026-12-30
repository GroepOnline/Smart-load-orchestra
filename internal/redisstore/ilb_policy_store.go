package redisstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/redis/go-redis/v9"
)

const (
	ilbPolicyKeyBase     = "{tenant:ctl-ilb-policy}"
	ilbPolicyStateMember = "state"
)

// ILBPolicyStateKey returns the single-slot durable ILB policy state key
// "{tenant:ctl-ilb-policy}:ent:state".
func ILBPolicyStateKey() string { return ilbPolicyKeyBase + ":ent:state" }

// ILBPolicyIndexKey returns the single-slot index key "{tenant:ctl-ilb-policy}:idx".
func ILBPolicyIndexKey() string { return ilbPolicyKeyBase + ":idx" }

// ILBPolicyRevisionChannel returns the Valkey Pub/Sub channel used to broadcast
// ILB policy revision updates across Control Plane replicas.
func ILBPolicyRevisionChannel() string { return ilbPolicyKeyBase + ":rev" }

// ILBShadowCountersKey returns the single-slot Valkey hash key
// "{tenant:ctl-ilb-policy}:shadow:<sha256>" keyed by shadow policy digest.
func ILBShadowCountersKey(shadowDigest string) (string, error) {
	if !validLowerHexSHA256(shadowDigest) {
		return "", fmt.Errorf("%w: malformed ILB shadow policy digest", ErrKey)
	}
	return ilbPolicyKeyBase + ":shadow:" + shadowDigest, nil
}

// ILBShadowCounterDelta carries non-negative increments applied to a shadow
// policy digest's shared Valkey counter hash.
type ILBShadowCounterDelta struct {
	Observations   int64
	Divergences    int64
	Errors         int64
	Panics         int64
	OfflineAssigns int64
	PSIAssigns     int64
}

// ILBShadowCounters holds cluster-wide aggregated shadow evaluation counters.
type ILBShadowCounters struct {
	Observations   int64
	Divergences    int64
	Errors         int64
	Panics         int64
	OfflineAssigns int64
	PSIAssigns     int64
}

type ilbPolicyStore struct{ store *EntityStore }

type pubSubSubscriber interface {
	Subscribe(ctx context.Context, channels ...string) *redis.PubSub
}

// LoadILBPolicyState loads the durable ILB policy JSON document and its store revision.
func (s *ilbPolicyStore) LoadILBPolicyState(ctx context.Context) (json.RawMessage, int64, error) {
	return s.store.loadDoc(ctx, ILBPolicyStateKey())
}

// CreateILBPolicyState initializes the durable ILB policy document at revision 1.
func (s *ilbPolicyStore) CreateILBPolicyState(ctx context.Context, payload json.RawMessage) error {
	return s.store.createDoc(ctx, ILBPolicyStateKey(), ILBPolicyIndexKey(), ilbPolicyStateMember, payload)
}

// SaveILBPolicyState updates the durable ILB policy document with If-Match CAS.
func (s *ilbPolicyStore) SaveILBPolicyState(ctx context.Context, payload json.RawMessage, ifMatch int64) (int64, error) {
	if ifMatch < 1 {
		return 0, ErrPreconditionRequired
	}
	return s.store.saveDoc(ctx, ILBPolicyStateKey(), ILBPolicyIndexKey(), ilbPolicyStateMember, ifMatch, payload)
}

// IncrILBShadowCounters atomically increments non-zero shadow telemetry fields
// in the shared Valkey hash for shadowDigest using a single pipeline.
func (s *ilbPolicyStore) IncrILBShadowCounters(ctx context.Context, shadowDigest string, delta ILBShadowCounterDelta) error {
	key, err := ILBShadowCountersKey(shadowDigest)
	if err != nil {
		return err
	}
	fields := ilbShadowDeltaFields(delta)
	if len(fields) == 0 {
		return nil
	}
	c, err := s.store.pin.Cmdable(ctx, key)
	if err != nil {
		return err
	}
	pipe := c.Pipeline()
	for _, f := range fields {
		pipe.HIncrBy(ctx, key, f.name, f.delta)
	}
	if _, err := pipe.Exec(ctx); err != nil {
		return fmt.Errorf("redisstore: increment ILB shadow counters %q: %w", key, err)
	}
	return nil
}

type ilbCounterField struct {
	name  string
	delta int64
}

func ilbShadowDeltaFields(delta ILBShadowCounterDelta) []ilbCounterField {
	var fields []ilbCounterField
	add := func(name string, v int64) {
		if v > 0 {
			fields = append(fields, ilbCounterField{name: name, delta: v})
		}
	}
	add("observations", delta.Observations)
	add("divergences", delta.Divergences)
	add("errors", delta.Errors)
	add("panics", delta.Panics)
	add("offline_assigns", delta.OfflineAssigns)
	add("psi_assigns", delta.PSIAssigns)
	return fields
}

// LoadILBShadowCounters reads the cluster-wide shadow counter hash for shadowDigest.
// Missing keys return zeroed counters without error.
func (s *ilbPolicyStore) LoadILBShadowCounters(ctx context.Context, shadowDigest string) (ILBShadowCounters, error) {
	key, err := ILBShadowCountersKey(shadowDigest)
	if err != nil {
		return ILBShadowCounters{}, err
	}
	c, err := s.store.pin.Cmdable(ctx, key)
	if err != nil {
		return ILBShadowCounters{}, err
	}
	raw, err := c.HGetAll(ctx, key).Result()
	if err != nil {
		return ILBShadowCounters{}, fmt.Errorf("redisstore: load ILB shadow counters %q: %w", key, err)
	}
	return parseILBShadowCounters(raw), nil
}

func parseILBShadowCounters(raw map[string]string) ILBShadowCounters {
	parse := func(field string) int64 {
		v, err := strconv.ParseInt(raw[field], 10, 64)
		if err != nil || v < 0 {
			return 0
		}
		return v
	}
	return ILBShadowCounters{
		Observations:   parse("observations"),
		Divergences:    parse("divergences"),
		Errors:         parse("errors"),
		Panics:         parse("panics"),
		OfflineAssigns: parse("offline_assigns"),
		PSIAssigns:     parse("psi_assigns"),
	}
}

// ResetILBShadowCounters removes the shadow counter hash for shadowDigest.
func (s *ilbPolicyStore) ResetILBShadowCounters(ctx context.Context, shadowDigest string) error {
	key, err := ILBShadowCountersKey(shadowDigest)
	if err != nil {
		return err
	}
	c, err := s.store.pin.Cmdable(ctx, key)
	if err != nil {
		return err
	}
	if err := c.Del(ctx, key).Err(); err != nil {
		return fmt.Errorf("redisstore: reset ILB shadow counters %q: %w", key, err)
	}
	return nil
}

// PublishILBPolicyRevision broadcasts a new ILB policy revision to peer replicas.
func (s *ilbPolicyStore) PublishILBPolicyRevision(ctx context.Context, revision int64) error {
	if revision < 1 {
		return fmt.Errorf("%w: ILB policy revision %d must be >= 1", ErrBadInput, revision)
	}
	ch := ILBPolicyRevisionChannel()
	c, err := s.store.pin.Cmdable(ctx, ch)
	if err != nil {
		return err
	}
	if err := c.Publish(ctx, ch, strconv.FormatInt(revision, 10)).Err(); err != nil {
		return fmt.Errorf("redisstore: publish ILB policy revision %d: %w", revision, err)
	}
	return nil
}

// SubscribeILBPolicyRevisions opens a Valkey Pub/Sub subscription for ILB policy
// revision updates and forwards parsed revisions to the returned channel.
func (s *ilbPolicyStore) SubscribeILBPolicyRevisions(ctx context.Context) (<-chan int64, func() error, error) {
	chName := ILBPolicyRevisionChannel()
	c, err := s.store.pin.Cmdable(ctx, chName)
	if err != nil {
		return nil, nil, err
	}
	subber, ok := c.(pubSubSubscriber)
	if !ok {
		return nil, nil, errors.New("redisstore: underlying client does not support Pub/Sub")
	}
	ps := subber.Subscribe(ctx, chName)
	if _, err := ps.Receive(ctx); err != nil {
		_ = ps.Close()
		return nil, nil, fmt.Errorf("redisstore: subscribe ILB policy revisions: %w", err)
	}
	out := make(chan int64, 16)
	msgCh := ps.Channel()
	go func() {
		defer close(out)
		for {
			select {
			case <-ctx.Done():
				return
			case msg, open := <-msgCh:
				if !open {
					return
				}
				rev, err := strconv.ParseInt(strings.TrimSpace(msg.Payload), 10, 64)
				if err != nil || rev < 1 {
					continue
				}
				select {
				case out <- rev:
				default:
				}
			}
		}
	}()
	return out, ps.Close, nil
}
