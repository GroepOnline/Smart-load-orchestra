package redisstore

import (
	"context"
	"strconv"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

type atomicPushPublisher struct {
	mu  sync.RWMutex
	pub PushPublisher
}

func (a *atomicPushPublisher) Set(pub PushPublisher) {
	a.mu.Lock()
	a.pub = pub
	a.mu.Unlock()
}

func (a *atomicPushPublisher) Get() PushPublisher {
	a.mu.RLock()
	pub := a.pub
	a.mu.RUnlock()
	return pub
}

func publishNodeSignalBestEffort(ctx context.Context, pub PushPublisher, sig NodePushSignal) {
	if pub == nil || sig.PoolID == "" || sig.SystemID == "" {
		return
	}
	channel, err := PoolNotifyChannel(sig.PoolID)
	if err != nil {
		return
	}
	payload, err := EncodeNodePushSignal(sig)
	if err != nil {
		return
	}
	_ = pub.Publish(ctx, channel, payload)
}

func publishAttemptLogSignalBestEffort(ctx context.Context, pub PushPublisher, poolID string, sig AttemptLogPushSignal) {
	if pub == nil || poolID == "" || sig.AttemptID == "" {
		return
	}
	channel, err := PoolAttemptLogChannel(poolID, sig.AttemptID)
	if err != nil {
		return
	}
	payload, err := EncodeAttemptLogPushSignal(sig)
	if err != nil {
		return
	}
	_ = pub.Publish(ctx, channel, payload)
}

func publishEventNotifyBestEffort(ctx context.Context, pub PushPublisher, eventID string) {
	if pub == nil || eventID == "" {
		return
	}
	_ = pub.Publish(ctx, EventNotifyChannel(), eventID)
}

func appendAttemptLogStreamBestEffort(ctx context.Context, pin DurabilityPin, poolID, attemptID string, offset int64, messages []string, maxTotal int64, retention time.Duration) {
	slots, ok := pin.(SlotClientProvider)
	if !ok || slots == nil || len(messages) == 0 {
		return
	}
	streamKey, err := PoolAttemptLogStreamKey(poolID, attemptID)
	if err != nil {
		return
	}
	c, err := slots.Cmdable(ctx, streamKey)
	if err != nil {
		return
	}
	maxOffset := offset + int64(len(messages)) - 1
	_ = c.XAdd(ctx, &redis.XAddArgs{
		Stream: streamKey,
		MaxLen: maxTotal,
		Approx: true,
		ID:     "*",
		Values: map[string]any{
			"offset":     strconv.FormatInt(offset, 10),
			"count":      strconv.Itoa(len(messages)),
			"max_offset": strconv.FormatInt(maxOffset, 10),
		},
	}).Err()
	if retention >= time.Millisecond {
		_ = c.PExpire(ctx, streamKey, retention).Err()
	}
}

func lookupAttemptSystemBestEffort(ctx context.Context, pin DurabilityPin, poolID, attemptID string) string {
	slots, ok := pin.(SlotClientProvider)
	if !ok || slots == nil {
		return ""
	}
	attKey, err := PoolAttemptKey(poolID, attemptID)
	if err != nil {
		return ""
	}
	c, err := slots.Cmdable(ctx, attKey)
	if err != nil {
		return ""
	}
	sysID, err := c.HGet(ctx, attKey, "sys").Result()
	if err != nil {
		return ""
	}
	return sysID
}
