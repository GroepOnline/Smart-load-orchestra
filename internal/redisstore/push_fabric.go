package redisstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/redis/go-redis/v9"
)

const defaultPushSubscriptionBuffer = 64

// PushMessage is one best-effort wakeup or live-delivery notification received
// from the Valkey push fabric.
type PushMessage struct {
	Channel string
	Payload string
}

// PushSubscription represents one active Valkey Pub/Sub subscription.
// When the underlying connection fails or is closed, Channel() is closed and
// Err() receives at most one terminal error before closing.
type PushSubscription interface {
	Channel() <-chan PushMessage
	Err() <-chan error
	Close() error
}

// PushPublisher emits best-effort notifications over the Valkey push fabric.
type PushPublisher interface {
	Publish(ctx context.Context, channel, payload string) error
}

// PushSubscriber opens live Valkey Pub/Sub subscriptions.
type PushSubscriber interface {
	Subscribe(ctx context.Context, channels ...string) (PushSubscription, error)
}

// PushFabric combines publishing and subscribing over Valkey Pub/Sub.
type PushFabric interface {
	PushPublisher
	PushSubscriber
}

// NodePushSignal is the compact JSON envelope published on PoolNotifyChannel
// to wake connected runners in a pool for offers, cancellations, or drains.
type NodePushSignal struct {
	Type      string `json:"type"`
	PoolID    string `json:"pool_id"`
	SystemID  string `json:"system_id"`
	AttemptID string `json:"attempt_id,omitempty"`
	JobID     string `json:"job_id,omitempty"`
	Reason    string `json:"reason,omitempty"`
}

// AttemptLogPushSignal is the compact JSON envelope published on
// PoolAttemptLogChannel whenever log lines are appended or the attempt reaches
// a terminal state.
type AttemptLogPushSignal struct {
	Type      string `json:"type"`
	AttemptID string `json:"attempt_id"`
	MaxOffset int64  `json:"max_offset,omitempty"`
	State     string `json:"state,omitempty"`
}

// EncodeNodePushSignal serializes a NodePushSignal for Valkey Pub/Sub.
func EncodeNodePushSignal(sig NodePushSignal) (string, error) {
	raw, err := json.Marshal(sig)
	if err != nil {
		return "", err
	}
	return string(raw), nil
}

// DecodeNodePushSignal decodes a NodePushSignal payload.
func DecodeNodePushSignal(raw string) (NodePushSignal, error) {
	var sig NodePushSignal
	if err := json.Unmarshal([]byte(raw), &sig); err != nil {
		return NodePushSignal{}, err
	}
	return sig, nil
}

// EncodeAttemptLogPushSignal serializes an AttemptLogPushSignal for Valkey Pub/Sub.
func EncodeAttemptLogPushSignal(sig AttemptLogPushSignal) (string, error) {
	raw, err := json.Marshal(sig)
	if err != nil {
		return "", err
	}
	return string(raw), nil
}

// DecodeAttemptLogPushSignal decodes an AttemptLogPushSignal payload.
func DecodeAttemptLogPushSignal(raw string) (AttemptLogPushSignal, error) {
	var sig AttemptLogPushSignal
	if err := json.Unmarshal([]byte(raw), &sig); err != nil {
		return AttemptLogPushSignal{}, err
	}
	return sig, nil
}

type pubSubBackend interface {
	Publish(ctx context.Context, channel string, message any) *redis.IntCmd
	SPublish(ctx context.Context, channel string, message any) *redis.IntCmd
	Subscribe(ctx context.Context, channels ...string) *redis.PubSub
	SSubscribe(ctx context.Context, channels ...string) *redis.PubSub
}

// RedisPushFabric implements PushFabric on top of *StandalonePin or *ClusterPin
// using Valkey Sharded Pub/Sub (SPUBLISH/SSUBSCRIBE) with automatic fallback to
// standard PUBLISH/SUBSCRIBE when talking to a server that lacks sharded Pub/Sub.
type RedisPushFabric struct {
	backend         pubSubBackend
	bufSize         int
	shardedDisabled atomic.Bool
}

// NewPushFabric constructs a Valkey PushFabric when pin wraps a standalone or
// cluster go-redis client, returning nil if pin does not expose Pub/Sub.
func NewPushFabric(pin DurabilityPin) PushFabric {
	switch p := pin.(type) {
	case *StandalonePin:
		if p == nil || p.client == nil {
			return nil
		}
		return &RedisPushFabric{backend: p.client, bufSize: defaultPushSubscriptionBuffer}
	case *ClusterPin:
		if p == nil || p.cluster == nil {
			return nil
		}
		return &RedisPushFabric{backend: p.cluster, bufSize: defaultPushSubscriptionBuffer}
	default:
		return nil
	}
}

func isUnsupportedShardedPubSubErr(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "unknown command") && (strings.Contains(msg, "spublish") || strings.Contains(msg, "ssubscribe"))
}

// Publish sends a best-effort notification to channel using SPUBLISH with
// fallback to PUBLISH.
func (f *RedisPushFabric) Publish(ctx context.Context, channel, payload string) error {
	if f == nil || f.backend == nil {
		return fmt.Errorf("%w: nil push fabric", ErrPinConfig)
	}
	if channel == "" {
		return fmt.Errorf("%w: empty channel", ErrBadInput)
	}
	if f.shardedDisabled.Load() {
		return f.backend.Publish(ctx, channel, payload).Err()
	}
	if err := f.backend.SPublish(ctx, channel, payload).Err(); err != nil {
		if isUnsupportedShardedPubSubErr(err) {
			f.shardedDisabled.Store(true)
			return f.backend.Publish(ctx, channel, payload).Err()
		}
		return err
	}
	return nil
}

// Subscribe opens a bounded live subscription to channels using SSUBSCRIBE
// with fallback to SUBSCRIBE.
func (f *RedisPushFabric) Subscribe(ctx context.Context, channels ...string) (PushSubscription, error) {
	if f == nil || f.backend == nil {
		return nil, fmt.Errorf("%w: nil push fabric", ErrPinConfig)
	}
	if len(channels) == 0 {
		return nil, fmt.Errorf("%w: at least one channel is required", ErrBadInput)
	}
	ps, err := f.openPubSub(ctx, channels...)
	if err != nil {
		return nil, err
	}
	subCtx, cancel := context.WithCancel(ctx)
	stopAfter := context.AfterFunc(subCtx, func() {
		_ = ps.Close()
	})
	sub := &redisPushSubscription{
		ps:     ps,
		cancel: cancel,
		ch:     make(chan PushMessage, max(f.bufSize, 1)),
		errCh:  make(chan error, 1),
		done:   make(chan struct{}),
	}
	go func() {
		defer stopAfter()
		sub.pump(subCtx)
	}()
	return sub, nil
}

func (f *RedisPushFabric) openPubSub(ctx context.Context, channels ...string) (*redis.PubSub, error) {
	if f.shardedDisabled.Load() {
		ps := f.backend.Subscribe(ctx, channels...)
		if _, err := ps.Receive(ctx); err != nil {
			_ = ps.Close()
			return nil, err
		}
		return ps, nil
	}
	ps := f.backend.SSubscribe(ctx, channels...)
	if _, err := ps.Receive(ctx); err != nil {
		_ = ps.Close()
		if !isUnsupportedShardedPubSubErr(err) {
			return nil, err
		}
		f.shardedDisabled.Store(true)
		ps = f.backend.Subscribe(ctx, channels...)
		if _, subErr := ps.Receive(ctx); subErr != nil {
			_ = ps.Close()
			return nil, subErr
		}
	}
	return ps, nil
}

type redisPushSubscription struct {
	ps        *redis.PubSub
	cancel    context.CancelFunc
	ch        chan PushMessage
	errCh     chan error
	done      chan struct{}
	closeOnce sync.Once
}

func (s *redisPushSubscription) pump(ctx context.Context) {
	defer close(s.done)
	defer close(s.ch)
	defer close(s.errCh)
	for {
		msg, err := s.ps.ReceiveMessage(ctx)
		if err != nil {
			if ctx.Err() == nil && !errors.Is(err, redis.ErrClosed) {
				select {
				case s.errCh <- err:
				default:
				}
			}
			return
		}
		pm := PushMessage{Channel: msg.Channel, Payload: msg.Payload}
		select {
		case s.ch <- pm:
		case <-ctx.Done():
			return
		default:
			// Drop oldest queued wakeup so bounded queue never blocks Pub/Sub reader;
			// durable Valkey state remains authoritative on wakeup.
			select {
			case <-s.ch:
			default:
			}
			select {
			case s.ch <- pm:
			default:
			}
		}
	}
}

func (s *redisPushSubscription) Channel() <-chan PushMessage { return s.ch }
func (s *redisPushSubscription) Err() <-chan error           { return s.errCh }

func (s *redisPushSubscription) Close() error {
	var closeErr error
	s.closeOnce.Do(func() {
		s.cancel()
		closeErr = s.ps.Close()
		<-s.done
	})
	return closeErr
}
