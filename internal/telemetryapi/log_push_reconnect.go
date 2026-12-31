package telemetryapi

import (
	"context"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

type logPushConn struct {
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

func (c *logPushConn) stopReconnect() {
	if c.reconnect != nil {
		c.reconnect.Stop()
		c.reconnect = nil
		c.reconnCh = nil
	}
}

func (c *logPushConn) closeSub() {
	if c.sub != nil {
		_ = c.sub.Close()
		c.sub = nil
		c.subCh = nil
		c.subErrCh = nil
	}
}

func (c *logPushConn) scheduleReconnect() {
	c.stopReconnect()
	delay := c.backoff
	if delay <= 0 {
		delay = initialPushReconnectBackoff
	}
	c.reconnect = time.NewTimer(delay)
	c.reconnCh = c.reconnect.C
	if c.backoff < maxPushReconnectBackoff {
		c.backoff = min(c.backoff*2, maxPushReconnectBackoff)
	}
}

func (c *logPushConn) subscribe(ctx context.Context) bool {
	nextSub, err := c.push.Subscribe(ctx, c.channel)
	if err != nil {
		c.scheduleReconnect()
		return false
	}
	c.stopReconnect()
	c.sub = nextSub
	c.subCh = nextSub.Channel()
	c.subErrCh = nextSub.Err()
	c.backoff = c.initBackoff
	return true
}

func (c *logPushConn) handleDisconnect(out chan<- logStreamWakeup) {
	c.closeSub()
	trySendLogWakeup(out, logStreamWakeup{subErr: true})
	c.scheduleReconnect()
}

func startReconnectingLogPushPump(
	parent context.Context,
	push redisstore.PushSubscriber,
	channel string,
	baseInterval time.Duration,
	queueSize int,
) (<-chan logStreamWakeup, func()) {
	if queueSize < 1 {
		queueSize = 1
	}
	ctx, cancel := context.WithCancel(parent)
	out := make(chan logStreamWakeup, queueSize)
	done := make(chan struct{})

	initBackoff := initialReconnectDelay(baseInterval)
	conn := &logPushConn{
		push:        push,
		channel:     channel,
		initBackoff: initBackoff,
		backoff:     initBackoff,
	}
	// Establish the initial subscription synchronously before returning so
	// callers draining initial pages do not miss concurrent publishes.
	conn.subscribe(ctx)

	go func() {
		defer close(done)
		defer close(out)
		defer func() {
			conn.stopReconnect()
			conn.closeSub()
		}()
		pumpReconnectingLogPush(ctx, conn, out)
	}()

	return out, func() {
		cancel()
		<-done
	}
}

func pumpReconnectingLogPush(ctx context.Context, conn *logPushConn, out chan logStreamWakeup) {
	for {
		select {
		case <-ctx.Done():
			return
		case msg, ok := <-conn.subCh:
			if !ok {
				conn.handleDisconnect(out)
				continue
			}
			if !enqueueBoundedLogWakeup(out, decodeLogWakeup(msg.Payload)) {
				return
			}
		case err, ok := <-conn.subErrCh:
			if err != nil || !ok {
				conn.handleDisconnect(out)
			}
		case <-conn.reconnCh:
			conn.stopReconnect()
			if conn.subscribe(ctx) {
				trySendLogWakeup(out, logStreamWakeup{})
			}
		}
	}
}
