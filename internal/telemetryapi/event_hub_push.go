package telemetryapi

import (
	"context"
	"math"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

const (
	pushReconcileMultiplier     = 5
	initialPushReconnectBackoff = 50 * time.Millisecond
	maxPushReconnectBackoff     = 5 * time.Second
)

func initialReconnectDelay(base time.Duration) time.Duration {
	if base <= 0 || base > initialPushReconnectBackoff {
		return initialPushReconnectBackoff
	}
	return base
}

func pushReconcileInterval(base time.Duration) time.Duration {
	if base <= 0 {
		return time.Second
	}
	if base > math.MaxInt64/pushReconcileMultiplier {
		return base
	}
	return base * pushReconcileMultiplier
}

func drainPendingPush(ch <-chan redisstore.PushMessage) bool {
	for {
		select {
		case _, ok := <-ch:
			if !ok {
				return false
			}
		default:
			return true
		}
	}
}

type pushPollerConn struct {
	push        redisstore.PushSubscriber
	channel     string
	initBackoff time.Duration
	backoff     time.Duration
	sub         redisstore.PushSubscription
	subCh       <-chan redisstore.PushMessage
	subErrCh    <-chan error
	reconnect   *time.Timer
	reconnCh    <-chan time.Time
}

func (p *pushPollerConn) stopReconnect() {
	if p.reconnect != nil {
		p.reconnect.Stop()
		p.reconnect = nil
		p.reconnCh = nil
	}
}

func (p *pushPollerConn) closeSub() {
	if p.sub != nil {
		_ = p.sub.Close()
		p.sub = nil
		p.subCh = nil
		p.subErrCh = nil
	}
}

func (p *pushPollerConn) scheduleReconnect() {
	p.stopReconnect()
	delay := p.backoff
	if delay <= 0 {
		delay = initialPushReconnectBackoff
	}
	p.reconnect = time.NewTimer(delay)
	p.reconnCh = p.reconnect.C
	if p.backoff < maxPushReconnectBackoff {
		p.backoff = min(p.backoff*2, maxPushReconnectBackoff)
	}
}

func (p *pushPollerConn) subscribe(ctx context.Context) {
	nextSub, err := p.push.Subscribe(ctx, p.channel)
	if err != nil {
		p.scheduleReconnect()
		return
	}
	p.stopReconnect()
	p.sub = nextSub
	p.subCh = nextSub.Channel()
	p.subErrCh = nextSub.Err()
	p.backoff = p.initBackoff
}

func (p *pushPollerConn) handleDisconnect(ctx context.Context, h *eventHub) bool {
	p.closeSub()
	if !h.pollOnce(ctx) {
		return false
	}
	p.scheduleReconnect()
	return true
}

func (p *pushPollerConn) handleMessage(ctx context.Context, h *eventHub, ok bool) bool {
	if !ok {
		return p.handleDisconnect(ctx, h)
	}
	alive := drainPendingPush(p.subCh)
	if !h.pollOnce(ctx) {
		return false
	}
	if !alive {
		p.closeSub()
		p.scheduleReconnect()
	}
	return true
}

func runEventHubPushPoller(ctx context.Context, h *eventHub, push redisstore.PushSubscriber) {
	baseInterval := h.svc.StreamPollInterval()
	reconcileTicker := time.NewTicker(pushReconcileInterval(baseInterval))
	defer reconcileTicker.Stop()

	initBackoff := initialReconnectDelay(baseInterval)
	conn := &pushPollerConn{
		push:        push,
		channel:     redisstore.EventNotifyChannel(),
		initBackoff: initBackoff,
		backoff:     initBackoff,
	}
	defer func() {
		conn.stopReconnect()
		conn.closeSub()
	}()

	conn.subscribe(ctx)
	if !h.pollOnce(ctx) {
		return
	}

	for {
		select {
		case <-ctx.Done():
			return
		case _, ok := <-conn.subCh:
			if !conn.handleMessage(ctx, h, ok) {
				return
			}
		case err, ok := <-conn.subErrCh:
			if (err != nil || !ok) && !conn.handleDisconnect(ctx, h) {
				return
			}
		case <-conn.reconnCh:
			conn.stopReconnect()
			conn.subscribe(ctx)
			if !h.pollOnce(ctx) {
				return
			}
		case <-reconcileTicker.C:
			if !h.pollOnce(ctx) {
				return
			}
		}
	}
}
