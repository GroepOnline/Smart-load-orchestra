// Package pushfabric provides Valkey Pub/Sub (SPUBLISH/SSUBSCRIBE with
// automatic PUBLISH/SUBSCRIBE fallback) and in-memory push notification
// primitives for Orchestra planes.
package pushfabric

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

var (
	defaultErrPinConfig = errors.New("redisstore: invalid durability pin configuration")
	defaultErrBadInput  = errors.New("redisstore: bad input")
)

// ErrorSentinels lets callers supply package-level sentinel errors so
// errors.Is checks against the root redisstore package remain intact.
type ErrorSentinels struct {
	ErrPinConfig error
	ErrBadInput  error
}

func (e ErrorSentinels) pinConfig() error {
	if e.ErrPinConfig != nil {
		return e.ErrPinConfig
	}
	return defaultErrPinConfig
}

func (e ErrorSentinels) badInput() error {
	if e.ErrBadInput != nil {
		return e.ErrBadInput
	}
	return defaultErrBadInput
}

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
	Type            string `json:"type"`
	PoolID          string `json:"pool_id"`
	SystemID        string `json:"system_id"`
	AttemptID       string `json:"attempt_id,omitempty"`
	JobID           string `json:"job_id,omitempty"`
	Reason          string `json:"reason,omitempty"`
	DrainDeadlineAt string `json:"drain_deadline_at,omitempty"`
	DrainForce      *bool  `json:"drain_force,omitempty"`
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

// PubSubBackend is the minimal go-redis Pub/Sub surface required by RedisPushFabric.
type PubSubBackend interface {
	Publish(ctx context.Context, channel string, message any) *redis.IntCmd
	SPublish(ctx context.Context, channel string, message any) *redis.IntCmd
	Subscribe(ctx context.Context, channels ...string) *redis.PubSub
	SSubscribe(ctx context.Context, channels ...string) *redis.PubSub
}

// RedisPushFabric implements PushFabric on top of a standalone or cluster
// go-redis client using Valkey Sharded Pub/Sub (SPUBLISH/SSUBSCRIBE) with
// automatic fallback to standard PUBLISH/SUBSCRIBE.
type RedisPushFabric struct {
	backend            PubSubBackend
	bufSize            int
	errs               ErrorSentinels
	shardedUnsupported atomic.Bool
}

// NewRedisPushFabric constructs a RedisPushFabric over backend.
func NewRedisPushFabric(backend PubSubBackend, bufSize int, errs ErrorSentinels) *RedisPushFabric {
	if backend == nil {
		return nil
	}
	if bufSize < 1 {
		bufSize = defaultPushSubscriptionBuffer
	}
	return &RedisPushFabric{
		backend: backend,
		bufSize: bufSize,
		errs:    errs,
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
		return fmt.Errorf("%w: nil push fabric", f.pinConfigErr())
	}
	if channel == "" {
		return fmt.Errorf("%w: empty channel", f.errs.badInput())
	}
	if f.shardedUnsupported.Load() {
		return f.backend.Publish(ctx, channel, payload).Err()
	}
	if err := f.backend.SPublish(ctx, channel, payload).Err(); err != nil {
		if isUnsupportedShardedPubSubErr(err) {
			f.shardedUnsupported.Store(true)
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
		return nil, fmt.Errorf("%w: nil push fabric", f.pinConfigErr())
	}
	if len(channels) == 0 {
		return nil, fmt.Errorf("%w: at least one channel is required", f.errs.badInput())
	}
	ps := f.backend.SSubscribe(ctx, channels...)
	if _, err := ps.Receive(ctx); err != nil {
		_ = ps.Close()
		if !isUnsupportedShardedPubSubErr(err) {
			return nil, err
		}
		ps = f.backend.Subscribe(ctx, channels...)
		if _, subErr := ps.Receive(ctx); subErr != nil {
			_ = ps.Close()
			return nil, subErr
		}
	}
	subCtx, cancel := context.WithCancel(context.Background())
	sub := &redisPushSubscription{
		ps:     ps,
		cancel: cancel,
		ch:     make(chan PushMessage, max(f.bufSize, 1)),
		errCh:  make(chan error, 1),
		done:   make(chan struct{}),
	}
	go sub.pump(subCtx)
	return sub, nil
}

func (f *RedisPushFabric) pinConfigErr() error {
	if f == nil {
		return defaultErrPinConfig
	}
	return f.errs.pinConfig()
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
