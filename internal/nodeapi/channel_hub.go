package nodeapi

import (
	"context"
	"sync"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

const (
	nodeConnSignalQueueSize  = 64
	nodeHubReconnectInitial  = 100 * time.Millisecond
	nodeHubReconnectMaxDelay = 5 * time.Second
)

type nodeConnSignal struct {
	signal   redisstore.NodePushSignal
	overflow bool
}

type nodeChannelSub struct {
	hub    *nodeChannelHub
	poolID string
	sysID  string
	ch     chan nodeConnSignal
}

func (s *nodeChannelSub) Signals() <-chan nodeConnSignal {
	return s.ch
}

func (s *nodeChannelSub) Close() {
	if s == nil || s.hub == nil {
		return
	}
	s.hub.unsubscribe(s)
}

type poolPushState struct {
	conns  map[string]map[*nodeChannelSub]struct{}
	total  int
	cancel context.CancelFunc
	done   chan struct{}
}

// nodeChannelHub multiplexes O(1) Valkey Pub/Sub subscriptions per pool across
// all connected runner WebSockets in a chef-server instance.
type nodeChannelHub struct {
	push redisstore.PushSubscriber

	mu     sync.Mutex
	closed bool
	pools  map[string]*poolPushState
}

func newNodeChannelHub(push redisstore.PushSubscriber) *nodeChannelHub {
	return &nodeChannelHub{
		push:  push,
		pools: make(map[string]*poolPushState),
	}
}

func (h *nodeChannelHub) Subscribe(poolID, sysID string) *nodeChannelSub {
	sub := &nodeChannelSub{
		hub:    h,
		poolID: poolID,
		sysID:  sysID,
		ch:     make(chan nodeConnSignal, nodeConnSignalQueueSize),
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		close(sub.ch)
		return sub
	}
	ps := h.pools[poolID]
	if ps == nil {
		ps = &poolPushState{
			conns: make(map[string]map[*nodeChannelSub]struct{}),
		}
		h.pools[poolID] = ps
		if h.push != nil {
			ctx, cancel := context.WithCancel(context.Background())
			done := make(chan struct{})
			ps.cancel = cancel
			ps.done = done
			go h.runPoolSubscriber(ctx, poolID, done)
		}
	}
	if ps.conns[sysID] == nil {
		ps.conns[sysID] = make(map[*nodeChannelSub]struct{})
	}
	ps.conns[sysID][sub] = struct{}{}
	ps.total++
	return sub
}

func (h *nodeChannelHub) unsubscribe(sub *nodeChannelSub) {
	var (
		cancel context.CancelFunc
		done   chan struct{}
	)
	h.mu.Lock()
	if ps := h.pools[sub.poolID]; ps != nil {
		if set := ps.conns[sub.sysID]; set != nil {
			if _, ok := set[sub]; ok {
				delete(set, sub)
				ps.total--
				if len(set) == 0 {
					delete(ps.conns, sub.sysID)
				}
			}
		}
		if ps.total <= 0 {
			delete(h.pools, sub.poolID)
			cancel = ps.cancel
			done = ps.done
		}
	}
	h.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	if done != nil {
		<-done
	}
}

func (h *nodeChannelHub) Close() error {
	h.mu.Lock()
	h.closed = true
	cancels := make([]context.CancelFunc, 0, len(h.pools))
	dones := make([]chan struct{}, 0, len(h.pools))
	for poolID, ps := range h.pools {
		if ps.cancel != nil {
			cancels = append(cancels, ps.cancel)
		}
		if ps.done != nil {
			dones = append(dones, ps.done)
		}
		delete(h.pools, poolID)
	}
	h.mu.Unlock()
	for _, cancel := range cancels {
		cancel()
	}
	for _, done := range dones {
		<-done
	}
	return nil
}

func (h *nodeChannelHub) deliver(poolID string, sig redisstore.NodePushSignal) {
	h.mu.Lock()
	ps := h.pools[poolID]
	if ps == nil {
		h.mu.Unlock()
		return
	}
	var targets []*nodeChannelSub
	if sig.SystemID != "" {
		for sub := range ps.conns[sig.SystemID] {
			targets = append(targets, sub)
		}
	} else {
		for _, set := range ps.conns {
			for sub := range set {
				targets = append(targets, sub)
			}
		}
	}
	h.mu.Unlock()

	msg := nodeConnSignal{signal: sig}
	for _, sub := range targets {
		select {
		case sub.ch <- msg:
		default:
			// Signal overflow on bounded queue so the connection reconciles or reconnects.
			select {
			case <-sub.ch:
			default:
			}
			select {
			case sub.ch <- nodeConnSignal{overflow: true}:
			default:
			}
		}
	}
}

func (h *nodeChannelHub) runPoolSubscriber(ctx context.Context, poolID string, done chan struct{}) {
	defer close(done)
	channel, err := redisstore.PoolNotifyChannel(poolID)
	if err != nil {
		return
	}
	backoff := nodeHubReconnectInitial
	needsReconcile := false
	for ctx.Err() == nil {
		sub, err := h.push.Subscribe(ctx, channel)
		if err != nil {
			needsReconcile = true
			if !sleepHubBackoff(ctx, backoff) {
				return
			}
			backoff = nextHubBackoff(backoff)
			continue
		}
		backoff = nodeHubReconnectInitial
		if needsReconcile {
			// Wake every runner in the pool to reconcile only after the renewed
			// Pub/Sub subscription is active so updates published during the
			// disconnect/backoff window are never missed.
			h.deliver(poolID, redisstore.NodePushSignal{Type: "reconcile", PoolID: poolID})
			needsReconcile = false
		}
		h.pumpPoolSubscription(ctx, poolID, sub)
		_ = sub.Close()
		if ctx.Err() != nil {
			return
		}
		needsReconcile = true
		if !sleepHubBackoff(ctx, backoff) {
			return
		}
		backoff = nextHubBackoff(backoff)
	}
}

func (h *nodeChannelHub) pumpPoolSubscription(ctx context.Context, poolID string, sub redisstore.PushSubscription) {
	for {
		select {
		case <-ctx.Done():
			return
		case msg, ok := <-sub.Channel():
			if !ok {
				return
			}
			sig, err := redisstore.DecodeNodePushSignal(msg.Payload)
			if err != nil {
				h.deliver(poolID, redisstore.NodePushSignal{Type: "reconcile", PoolID: poolID})
				continue
			}
			if sig.PoolID == "" {
				sig.PoolID = poolID
			}
			h.deliver(poolID, sig)
		case err, ok := <-sub.Err():
			if err != nil || !ok {
				return
			}
			return
		}
	}
}

func sleepHubBackoff(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func nextHubBackoff(current time.Duration) time.Duration {
	if current >= nodeHubReconnectMaxDelay {
		return nodeHubReconnectMaxDelay
	}
	next := current * 2
	if next > nodeHubReconnectMaxDelay {
		return nodeHubReconnectMaxDelay
	}
	return next
}
