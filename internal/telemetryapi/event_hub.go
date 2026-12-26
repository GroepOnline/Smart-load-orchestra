package telemetryapi

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
)

var errEventHubClosed = errors.New("telemetryapi: event hub closed")

type hubDelivery struct {
	event rawEvent
	err   error
}

type eventSubscriber struct {
	hub          *eventHub
	ch           chan hubDelivery
	attachCursor string
	dropped      atomic.Bool
	closeOnce    sync.Once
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
	seenComplete     bool
	ringCoversPrefix bool
	ring             []rawEvent
	ringHead         int
	ringLen          int
	ringIndex        map[string]uint64
	seenIDs          map[string]struct{}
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
		seenIDs:   make(map[string]struct{}, min(ringCapacity, 256)),
		subs:      make(map[*eventSubscriber]struct{}),
	}
}

func (h *eventHub) stopPollerLocked() chan struct{} {
	if h.pollerCancel == nil {
		return nil
	}
	h.pollerCancel()
	h.pollerCancel = nil
	done := h.pollerDone
	h.pollerDone = nil
	return done
}

func (h *eventHub) recordSeenIDsLocked(ids []string) {
	for _, id := range ids {
		if id != "" {
			h.seenIDs[id] = struct{}{}
		}
	}
}

func (h *eventHub) trySubscribeLiveFastLocked() (*eventSubscriber, string, bool) {
	if h.pollerCancel == nil || !h.primed {
		return nil, "", false
	}
	sub := h.newSubscriber("")
	h.subs[sub] = struct{}{}
	return sub, h.tailCursor, true
}

func (h *eventHub) Close() error {
	h.mu.Lock()
	h.closed = true
	for sub := range h.subs {
		delete(h.subs, sub)
		sub.close()
	}
	h.stopPollerLocked()
	waitDone := h.lastPollerDone
	h.mu.Unlock()

	if waitDone != nil {
		<-waitDone
	}
	return nil
}

func (h *eventHub) newSubscriber(attachCursor string) *eventSubscriber {
	return &eventSubscriber{
		hub:          h,
		ch:           make(chan hubDelivery, h.queueSize),
		attachCursor: attachCursor,
	}
}

// subscribeLive attaches a subscriber starting at the latest known event ID
// without replaying prior history.
func (h *eventHub) subscribeLive(ctx context.Context) (*eventSubscriber, string, error) {
	if err := ctx.Err(); err != nil {
		return nil, "", err
	}
	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		return nil, "", errEventHubClosed
	}
	if sub, tail, ok := h.trySubscribeLiveFastLocked(); ok {
		h.mu.Unlock()
		return sub, tail, nil
	}
	h.mu.Unlock()

	h.syncMu.Lock()
	defer h.syncMu.Unlock()

	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		return nil, "", errEventHubClosed
	}
	if sub, tail, ok := h.trySubscribeLiveFastLocked(); ok {
		h.mu.Unlock()
		return sub, tail, nil
	}
	var prevDone chan struct{}
	if h.pollerCancel == nil {
		prevDone = h.lastPollerDone
	}
	h.mu.Unlock()

	if err := waitPollerExit(ctx, prevDone); err != nil {
		return nil, "", err
	}
	fetched, seenIDs, coversPrefix, err := h.drainTail(ctx, "")
	if err != nil {
		return nil, "", err
	}

	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return nil, "", errEventHubClosed
	}
	if !h.primed {
		h.ringCoversPrefix = coversPrefix
	}
	for _, ev := range fetched {
		h.appendRingLocked(ev)
	}
	h.recordSeenIDsLocked(seenIDs)
	h.seenComplete = true
	h.primed = true
	sub := h.newSubscriber("")
	h.subs[sub] = struct{}{}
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
	sub := h.newSubscriber(cursor)
	h.subs[sub] = struct{}{}
	h.ensurePollerLocked()
	return sub, missed, true, nil
}

// attachAfterCatchup registers a live subscriber after Valkey historical
// catch-up completes at lastSentID. If the hub was unprimed, recent provides
// the tail of caught-up events to seed the ring and tail cursor. If the ring
// has already advanced past lastSentID, bridge returns the gap events; if
// lastSentID is older than the ring, needsMore is true and the caller should
// scan Valkey again from lastSentID.
func (h *eventHub) attachAfterCatchup(lastSentID string, recent []rawEvent, seenIDs []string, coversPrefix, scannedFromStart bool) (*eventSubscriber, []rawEvent, bool, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return nil, nil, false, errEventHubClosed
	}
	if !h.primed && (len(recent) > 0 || coversPrefix || scannedFromStart) {
		h.ringCoversPrefix = coversPrefix
		for _, ev := range recent {
			h.appendRingLocked(ev)
		}
		h.recordSeenIDsLocked(seenIDs)
		if scannedFromStart {
			h.seenComplete = true
		}
		h.primed = true
	}
	var bridge []rawEvent
	if h.tailCursor != "" && compareEventIDs(lastSentID, h.tailCursor) < 0 {
		missed, ok := h.ringAfterLocked(lastSentID)
		if !ok {
			return nil, nil, true, nil
		}
		bridge = missed
	}
	sub := h.newSubscriber(lastSentID)
	h.subs[sub] = struct{}{}
	h.ensurePollerLocked()
	return sub, bridge, false, nil
}

func (h *eventHub) ringCapacity() int {
	return len(h.ring)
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

// appendRingLocked appends ev to the ring buffer, deduplicating by seenIDs so
// newly persisted events with non-monotonic IDs (e.g. DeterministicEntityID or
// multi-writer clock skew) are accepted while already-seen IDs are ignored.
func (h *eventHub) appendRingLocked(ev rawEvent) bool {
	if ev.ID != "" {
		if _, exists := h.seenIDs[ev.ID]; exists {
			return false
		}
		h.seenIDs[ev.ID] = struct{}{}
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
		if h.tailCursor == "" || compareEventIDs(ev.ID, h.tailCursor) > 0 {
			h.tailCursor = ev.ID
		}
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
