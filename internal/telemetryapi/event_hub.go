package telemetryapi

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"
)

var errEventHubClosed = errors.New("telemetryapi: event hub closed")

type hubDelivery struct {
	event rawEvent
	err   error
}

type eventSubscriber struct {
	hub       *eventHub
	ch        chan hubDelivery
	dropped   atomic.Bool
	closeOnce sync.Once
}

func (s *eventSubscriber) close() {
	s.closeOnce.Do(func() {
		close(s.ch)
	})
}

func (s *eventSubscriber) Unsubscribe() {
	if s == nil || s.hub == nil {
		return
	}
	s.hub.unsubscribe(s)
}

type eventHub struct {
	svc       *Service
	queueSize int

	syncMu sync.Mutex

	mu               sync.Mutex
	closed           bool
	primed           bool
	tailSynced       bool
	ringCoversPrefix bool
	ring             []rawEvent
	ringHead         int
	ringLen          int
	ringIndex        map[string]uint64
	nextSeq          uint64
	tailCursor       string
	subs             map[*eventSubscriber]struct{}
	pollerCancel     context.CancelFunc
	pollerDone       chan struct{}
	lastPollerDone   chan struct{}
}

func newEventHub(svc *Service, ringCapacity, queueSize int) *eventHub {
	if ringCapacity < 1 {
		ringCapacity = 1
	}
	if queueSize < 1 {
		queueSize = 1
	}
	return &eventHub{
		svc:       svc,
		queueSize: queueSize,
		ring:      make([]rawEvent, ringCapacity),
		ringIndex: make(map[string]uint64, min(ringCapacity, 256)),
		subs:      make(map[*eventSubscriber]struct{}),
	}
}

func (h *eventHub) Close() error {
	var waitDone chan struct{}
	h.mu.Lock()
	h.closed = true
	for sub := range h.subs {
		delete(h.subs, sub)
		sub.close()
	}
	h.stopPollerLocked()
	waitDone = h.lastPollerDone
	h.mu.Unlock()

	if waitDone != nil {
		<-waitDone
	}
	return nil
}

func (h *eventHub) addSubscriberLocked() *eventSubscriber {
	sub := &eventSubscriber{hub: h, ch: make(chan hubDelivery, h.queueSize)}
	h.subs[sub] = struct{}{}
	return sub
}

func (h *eventHub) tryFastSubscribeLiveLocked() (*eventSubscriber, string, bool, error) {
	if h.closed {
		return nil, "", false, errEventHubClosed
	}
	if h.pollerCancel == nil || !h.tailSynced {
		return nil, "", false, nil
	}
	return h.addSubscriberLocked(), h.tailCursor, true, nil
}

// subscribeLive attaches a subscriber starting at the latest known event ID
// without replaying prior history.
func (h *eventHub) subscribeLive(ctx context.Context) (*eventSubscriber, string, error) {
	if err := ctx.Err(); err != nil {
		return nil, "", err
	}
	h.mu.Lock()
	sub, tail, ok, err := h.tryFastSubscribeLiveLocked()
	h.mu.Unlock()
	if err != nil || ok {
		return sub, tail, err
	}

	h.syncMu.Lock()
	defer h.syncMu.Unlock()

	h.mu.Lock()
	sub, tail, ok, err = h.tryFastSubscribeLiveLocked()
	if err != nil || ok {
		h.mu.Unlock()
		return sub, tail, err
	}
	startCursor, pollerActive, prevDone := h.tailCursor, h.pollerCancel != nil, h.lastPollerDone
	h.mu.Unlock()

	return h.syncAndSubscribeLive(ctx, startCursor, pollerActive, prevDone)
}

func (h *eventHub) syncAndSubscribeLive(ctx context.Context, startCursor string, pollerActive bool, prevDone <-chan struct{}) (*eventSubscriber, string, error) {
	var fetched []rawEvent
	var coversPrefix bool
	var err error
	if pollerActive {
		err = h.scanAndBroadcast(ctx, startCursor)
	} else {
		if err = waitPollerExit(ctx, prevDone); err != nil {
			return nil, "", err
		}
		fetched, coversPrefix, err = h.drainTail(ctx, startCursor)
	}
	if err != nil {
		return nil, "", err
	}

	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return nil, "", errEventHubClosed
	}
	if !pollerActive {
		if !h.primed {
			h.ringCoversPrefix = coversPrefix
		}
		for _, ev := range fetched {
			if h.appendRingLocked(ev) {
				h.deliverLocked(hubDelivery{event: ev})
			}
		}
	}
	h.primed = true
	h.tailSynced = true
	sub := h.addSubscriberLocked()
	tail := h.tailCursor
	h.ensurePollerLocked()
	return sub, tail, nil
}

// trySubscribeFromRing serves missed events strictly after cursor from the
// in-memory ring buffer without querying Valkey. When ok is false, the caller
// must catch up from Valkey and then call attachAfterCatchup.
func (h *eventHub) trySubscribeFromRing(cursor string) (*eventSubscriber, []rawEvent, bool, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return nil, nil, false, errEventHubClosed
	}
	missed, ok := h.ringAfterLocked(cursor)
	if !ok {
		return nil, nil, false, nil
	}
	sub := h.addSubscriberLocked()
	h.ensurePollerLocked()
	return sub, missed, true, nil
}

// attachAfterCatchup registers a live subscriber after Valkey historical
// catch-up completes at lastSentID. If the hub was unprimed, recent provides
// the tail of caught-up events to seed the ring and tail cursor. If the ring
// has already advanced past lastSentID, bridge returns the gap events; if
// lastSentID is older than the ring, needsMore is true and the caller should
// scan Valkey again from lastSentID.
func (h *eventHub) attachAfterCatchup(lastSentID string, recent []rawEvent, coversPrefix bool) (*eventSubscriber, []rawEvent, bool, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return nil, nil, false, errEventHubClosed
	}
	if !h.primed {
		h.ringCoversPrefix = coversPrefix
		for _, ev := range recent {
			h.appendRingLocked(ev)
		}
		h.primed = true
		if coversPrefix || len(recent) > 0 {
			h.tailSynced = true
		}
	}
	var bridge []rawEvent
	if h.tailCursor != "" && compareEventIDs(lastSentID, h.tailCursor) < 0 {
		missed, ok := h.ringAfterLocked(lastSentID)
		if !ok {
			return nil, nil, true, nil
		}
		bridge = missed
	}
	sub := h.addSubscriberLocked()
	h.ensurePollerLocked()
	return sub, bridge, false, nil
}

func (h *eventHub) ringCapacity() int {
	return len(h.ring)
}

func (h *eventHub) oldestRingEventID() string {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.ringLen == 0 {
		return ""
	}
	return h.ring[h.ringHead].ID
}

func (h *eventHub) ringAfterLocked(cursor string) ([]rawEvent, bool) {
	if cursor == "" {
		if !h.primed || !h.ringCoversPrefix || h.pollerCancel == nil {
			return nil, false
		}
		return h.copyRingRangeLocked(h.oldestSeqLocked()), true
	}
	seq, ok := h.ringIndex[cursor]
	if !ok {
		return nil, false
	}
	return h.copyRingRangeLocked(seq + 1), true
}

func (h *eventHub) oldestSeqLocked() uint64 {
	return h.nextSeq - uint64(h.ringLen)
}

func (h *eventHub) copyRingRangeLocked(fromSeq uint64) []rawEvent {
	if fromSeq >= h.nextSeq || h.ringLen == 0 {
		return nil
	}
	oldest := h.oldestSeqLocked()
	if fromSeq < oldest {
		fromSeq = oldest
	}
	count := int(h.nextSeq - fromSeq)
	out := make([]rawEvent, count)
	capN := len(h.ring)
	startOffset := int(fromSeq - oldest)
	for i := range count {
		idx := (h.ringHead + startOffset + i) % capN
		out[i] = h.ring[idx]
	}
	return out
}

// appendRingLocked appends ev to the ring buffer, ignoring events whose ID is
// at or before tailCursor using numeric (ms, seq) ordering for Valkey stream
// IDs and lexicographic ordering for ULID-prefixed IDs.
func (h *eventHub) appendRingLocked(ev rawEvent) bool {
	if ev.ID != "" && h.tailCursor != "" && compareEventIDs(ev.ID, h.tailCursor) <= 0 {
		return false
	}
	capN := len(h.ring)
	if h.ringLen == capN {
		evicted := h.ring[h.ringHead]
		if evicted.ID != "" {
			delete(h.ringIndex, evicted.ID)
		}
		h.ring[h.ringHead] = ev
		h.ringHead = (h.ringHead + 1) % capN
		h.ringCoversPrefix = false
	} else {
		idx := (h.ringHead + h.ringLen) % capN
		h.ring[idx] = ev
		h.ringLen++
	}
	if ev.ID != "" {
		h.ringIndex[ev.ID] = h.nextSeq
		h.tailCursor = ev.ID
	}
	h.nextSeq++
	return true
}

func (h *eventHub) ensurePollerLocked() {
	if h.pollerCancel != nil || h.closed || len(h.subs) == 0 {
		return
	}
	prevDone := h.lastPollerDone
	pollerCtx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	h.pollerCancel = cancel
	h.pollerDone = done
	h.lastPollerDone = done
	go h.runPoller(pollerCtx, prevDone, done)
}

func (h *eventHub) stopPollerLocked() chan struct{} {
	if h.pollerCancel == nil {
		return nil
	}
	h.pollerCancel()
	h.pollerCancel = nil
	done := h.pollerDone
	h.pollerDone = nil
	h.tailSynced = false
	return done
}

func (h *eventHub) unsubscribe(sub *eventSubscriber) {
	var waitDone chan struct{}
	h.mu.Lock()
	if _, ok := h.subs[sub]; ok {
		delete(h.subs, sub)
		sub.close()
	}
	if len(h.subs) == 0 {
		waitDone = h.stopPollerLocked()
	}
	h.mu.Unlock()
	if waitDone != nil {
		<-waitDone
	}
}

func waitPollerExit(ctx context.Context, done <-chan struct{}) error {
	if done == nil {
		return nil
	}
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// drainTail scans pages starting strictly after startCursor and retains only
// the newest ringCapacity events so memory remains O(ringCapacity) even on
// large historical logs.
func (h *eventHub) drainTail(ctx context.Context, startCursor string) ([]rawEvent, bool, error) {
	cur := startCursor
	capN := h.ringCapacity()
	var recent []rawEvent
	coversPrefix := startCursor == ""
	for {
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}
		page, err := h.svc.scanRawEvents(ctx, cur)
		if err != nil {
			return nil, false, err
		}
		if len(page.Items) > 0 {
			var truncated bool
			recent, truncated = appendRecentBounded(recent, page.Items, capN)
			if truncated {
				coversPrefix = false
			}
		}
		if page.Next == "" {
			return recent, coversPrefix, nil
		}
		cur = page.Next
	}
}

func (h *eventHub) scanAndBroadcast(ctx context.Context, startCursor string) error {
	cur := startCursor
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		page, err := h.svc.scanRawEvents(ctx, cur)
		if err != nil {
			return err
		}
		if len(page.Items) > 0 {
			h.broadcastBatch(page.Items)
		}
		if page.Next == "" {
			return nil
		}
		cur = page.Next
	}
}

func (h *eventHub) runPoller(ctx context.Context, prevDone <-chan struct{}, done chan struct{}) {
	defer close(done)
	if err := waitPollerExit(ctx, prevDone); err != nil {
		return
	}
	ticker := time.NewTicker(h.svc.StreamPollInterval())
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if !h.pollOnce(ctx) {
				return
			}
		}
	}
}

func (h *eventHub) pollOnce(ctx context.Context) bool {
	h.mu.Lock()
	cursor := h.tailCursor
	h.mu.Unlock()
	if err := h.scanAndBroadcast(ctx, cursor); err != nil {
		if ctx.Err() == nil {
			h.broadcastError(err)
		}
		return false
	}
	h.mu.Lock()
	if !h.closed && h.pollerCancel != nil {
		h.primed = true
		h.tailSynced = true
	}
	h.mu.Unlock()
	return true
}

func (h *eventHub) broadcastBatch(items []rawEvent) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return
	}
	for _, ev := range items {
		if !h.appendRingLocked(ev) {
			continue
		}
		h.deliverLocked(hubDelivery{event: ev})
	}
	h.primed = true
	if len(h.subs) == 0 {
		h.stopPollerLocked()
	}
}

func (h *eventHub) broadcastError(err error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return
	}
	for sub := range h.subs {
		select {
		case sub.ch <- hubDelivery{err: err}:
		default:
		}
		delete(h.subs, sub)
		sub.close()
	}
	h.stopPollerLocked()
}

func (h *eventHub) deliverLocked(msg hubDelivery) {
	for sub := range h.subs {
		select {
		case sub.ch <- msg:
		default:
			sub.dropped.Store(true)
			delete(h.subs, sub)
			sub.close()
		}
	}
}
