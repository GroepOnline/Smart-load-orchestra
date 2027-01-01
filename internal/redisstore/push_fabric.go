package redisstore

import "github.com/GroepOnline/Smart-load-orchestra/internal/redisstore/pushfabric"

// PushMessage is one best-effort wakeup or live-delivery notification received
// from the Valkey push fabric.
type PushMessage = pushfabric.PushMessage

// PushSubscription represents one active Valkey Pub/Sub subscription.
type PushSubscription = pushfabric.PushSubscription

// PushPublisher emits best-effort notifications over the Valkey push fabric.
type PushPublisher = pushfabric.PushPublisher

// PushSubscriber opens live Valkey Pub/Sub subscriptions.
type PushSubscriber = pushfabric.PushSubscriber

// PushFabric combines publishing and subscribing over Valkey Pub/Sub.
type PushFabric = pushfabric.PushFabric

// NodePushSignal is the compact JSON envelope published on PoolNotifyChannel.
type NodePushSignal = pushfabric.NodePushSignal

// AttemptLogPushSignal is the compact JSON envelope published on PoolAttemptLogChannel.
type AttemptLogPushSignal = pushfabric.AttemptLogPushSignal

// RedisPushFabric implements PushFabric on top of *StandalonePin or *ClusterPin.
type RedisPushFabric = pushfabric.RedisPushFabric

// MemoryPushFabric is an in-memory PushFabric implementation for unit tests.
type MemoryPushFabric = pushfabric.MemoryPushFabric

// EncodeNodePushSignal serializes a NodePushSignal for Valkey Pub/Sub.
func EncodeNodePushSignal(sig NodePushSignal) (string, error) {
	return pushfabric.EncodeNodePushSignal(sig)
}

// DecodeNodePushSignal decodes a NodePushSignal payload.
func DecodeNodePushSignal(raw string) (NodePushSignal, error) {
	return pushfabric.DecodeNodePushSignal(raw)
}

// EncodeAttemptLogPushSignal serializes an AttemptLogPushSignal for Valkey Pub/Sub.
func EncodeAttemptLogPushSignal(sig AttemptLogPushSignal) (string, error) {
	return pushfabric.EncodeAttemptLogPushSignal(sig)
}

// DecodeAttemptLogPushSignal decodes an AttemptLogPushSignal payload.
func DecodeAttemptLogPushSignal(raw string) (AttemptLogPushSignal, error) {
	return pushfabric.DecodeAttemptLogPushSignal(raw)
}

func pushFabricSentinels() pushfabric.ErrorSentinels {
	return pushfabric.ErrorSentinels{
		ErrPinConfig: ErrPinConfig,
		ErrBadInput:  ErrBadInput,
	}
}

// NewPushFabric constructs a Valkey PushFabric when pin wraps a standalone or
// cluster go-redis client, returning nil if pin does not expose Pub/Sub.
func NewPushFabric(pin DurabilityPin) PushFabric {
	switch p := pin.(type) {
	case *StandalonePin:
		if p == nil || p.client == nil {
			return nil
		}
		return pushfabric.NewRedisPushFabric(p.client, 0, pushFabricSentinels())
	case *ClusterPin:
		if p == nil || p.cluster == nil {
			return nil
		}
		return pushfabric.NewRedisPushFabric(p.cluster, 0, pushFabricSentinels())
	default:
		return nil
	}
}

// NewMemoryPushFabric returns an in-memory PushFabric with bounded subscriber queues.
func NewMemoryPushFabric(bufSize int) *MemoryPushFabric {
	return pushfabric.NewMemoryPushFabric(bufSize, pushFabricSentinels())
}
