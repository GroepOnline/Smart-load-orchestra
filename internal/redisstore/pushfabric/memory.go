package pushfabric

import (
	"context"
	"errors"
	"fmt"
	"sync"
)

// MemoryPushFabric is an in-memory PushFabric implementation for fast,
// deterministic unit tests across planes, including simulated disconnects and
// subscription-count assertions.
type MemoryPushFabric struct {
	mu                 sync.Mutex
	subs               map[string]map[*memPushSubscription]struct{}
	bufSize            int
	errs               ErrorSentinels
	totalSubscriptions int64
	activeCount        int64
}

// NewMemoryPushFabric returns an in-memory PushFabric with bounded subscriber queues.
func NewMemoryPushFabric(bufSize int, errs ErrorSentinels) *MemoryPushFabric {
	if bufSize < 1 {
		bufSize = defaultPushSubscriptionBuffer
	}
	return &MemoryPushFabric{
		subs:    make(map[string]map[*memPushSubscription]struct{}),
		bufSize: bufSize,
		errs:    errs,
	}
}

// ActiveSubscriptions returns the number of currently open subscriptions.
func (m *MemoryPushFabric) ActiveSubscriptions() int64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.activeCount
}

// TotalSubscriptions returns the cumulative number of Subscribe calls accepted.
func (m *MemoryPushFabric) TotalSubscriptions() int64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.totalSubscriptions
}

// Publish delivers payload to all active subscribers of channel without blocking.
func (m *MemoryPushFabric) Publish(ctx context.Context, channel, payload string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if channel == "" {
		return fmt.Errorf("%w: empty channel", m.errs.badInput())
	}
	m.mu.Lock()
	targets := make([]*memPushSubscription, 0, len(m.subs[channel]))
	for sub := range m.subs[channel] {
		targets = append(targets, sub)
	}
	m.mu.Unlock()
	msg := PushMessage{Channel: channel, Payload: payload}
	for _, sub := range targets {
		sub.deliver(msg)
	}
	return nil
}

// Subscribe registers a new bounded subscription for channels.
func (m *MemoryPushFabric) Subscribe(ctx context.Context, channels ...string) (PushSubscription, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(channels) == 0 {
		return nil, fmt.Errorf("%w: at least one channel is required", m.errs.badInput())
	}
	sub := &memPushSubscription{
		fabric:   m,
		channels: append([]string(nil), channels...),
		ch:       make(chan PushMessage, m.bufSize),
		errCh:    make(chan error, 1),
	}
	m.mu.Lock()
	for _, ch := range channels {
		if m.subs[ch] == nil {
			m.subs[ch] = make(map[*memPushSubscription]struct{})
		}
		m.subs[ch][sub] = struct{}{}
	}
	m.totalSubscriptions++
	m.activeCount++
	m.mu.Unlock()
	return sub, nil
}

// DisconnectAll simulates a Valkey Pub/Sub disconnect on all active
// subscriptions for channel (or every channel if channel == "").
func (m *MemoryPushFabric) DisconnectAll(channel string, cause error) {
	if cause == nil {
		cause = errors.New("redisstore: simulated pubsub disconnect")
	}
	m.mu.Lock()
	seen := make(map[*memPushSubscription]struct{})
	if channel != "" {
		for sub := range m.subs[channel] {
			seen[sub] = struct{}{}
		}
	} else {
		for _, set := range m.subs {
			for sub := range set {
				seen[sub] = struct{}{}
			}
		}
	}
	m.mu.Unlock()
	for sub := range seen {
		sub.fail(cause)
	}
}

func (m *MemoryPushFabric) remove(sub *memPushSubscription) {
	m.mu.Lock()
	for _, ch := range sub.channels {
		if set := m.subs[ch]; set != nil {
			delete(set, sub)
			if len(set) == 0 {
				delete(m.subs, ch)
			}
		}
	}
	m.activeCount--
	m.mu.Unlock()
}

type memPushSubscription struct {
	fabric   *MemoryPushFabric
	channels []string
	ch       chan PushMessage
	errCh    chan error
	mu       sync.Mutex
	closed   bool
}

func (s *memPushSubscription) deliver(msg PushMessage) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return
	}
	select {
	case s.ch <- msg:
	default:
		select {
		case <-s.ch:
		default:
		}
		select {
		case s.ch <- msg:
		default:
		}
	}
}

func (s *memPushSubscription) fail(err error) {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.closed = true
	select {
	case s.errCh <- err:
	default:
	}
	close(s.ch)
	close(s.errCh)
	s.mu.Unlock()
	s.fabric.remove(s)
}

func (s *memPushSubscription) Channel() <-chan PushMessage { return s.ch }
func (s *memPushSubscription) Err() <-chan error           { return s.errCh }

func (s *memPushSubscription) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	close(s.ch)
	close(s.errCh)
	s.mu.Unlock()
	s.fabric.remove(s)
	return nil
}
