package telemetryapi

import (
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
)

const (
	minMaxSeenIDs = 4096
	minMaxSkipIDs = 16
)

var errEventHubClosed = errors.New("telemetryapi: event hub closed")

type hubDelivery struct {
	event rawEvent
	err   error
}

type eventSubscriber struct {
	hub                 *eventHub
	ch                  chan hubDelivery
	skipIDs             map[string]struct{}
	skipUntilArrivalSeq int64
	hasSkipUntilArrival bool
	dropped             atomic.Bool
	closeOnce           sync.Once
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

type eventRingState struct {
	ringHistoryScanned bool
	ringCoversPrefix   bool
	ringEvictedMaxID   string
	ring               []rawEvent
	ringHead           int
	ringLen            int
	ringIndex          map[string]uint64
	seenIDs            map[string]struct{}
	reconcileFloor     string
	reconcileCursor    string
	arrivalSeq         int64
	arrivalPrimed      bool
	nextSeq            uint64
	tailCursor         string
}

type eventHub struct {
	svc        *Service
	queueSize  int
	maxSeenIDs int
	maxSkipIDs int

	syncMu sync.Mutex

	mu     sync.Mutex
	closed bool
	primed bool
	eventRingState
	subs map[*eventSubscriber]struct{}
	hubPollerState

	eventHubCatchup
	eventHubPoller
}

func newEventHub(svc *Service, ringCapacity, queueSize int) *eventHub {
	if ringCapacity < 1 {
		ringCapacity = 1
	}
	if queueSize < 1 {
		queueSize = 1
	}
	maxSeen := max(ringCapacity*4, minMaxSeenIDs)
	maxSkip := max(ringCapacity*4, minMaxSkipIDs)
	h := &eventHub{
		svc:        svc,
		queueSize:  queueSize,
		maxSeenIDs: maxSeen,
		maxSkipIDs: maxSkip,
		eventRingState: eventRingState{
			ring:      make([]rawEvent, ringCapacity),
			ringIndex: make(map[string]uint64, min(ringCapacity, 256)),
			seenIDs:   make(map[string]struct{}, min(ringCapacity, 256)),
		},
		subs: make(map[*eventSubscriber]struct{}),
	}
	h.eventHubCatchup = eventHubCatchup{hub: h}
	h.eventHubPoller = eventHubPoller{hub: h}
	return h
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

func (h *eventHub) advanceReconcileFloorLocked(floor string) {
	if floor == "" {
		return
	}
	if h.reconcileFloor != "" && compareEventIDs(floor, h.reconcileFloor) <= 0 {
		return
	}
	h.reconcileFloor = floor
	for id := range h.seenIDs {
		if compareEventIDs(id, h.reconcileFloor) <= 0 {
			delete(h.seenIDs, id)
		}
	}
	if h.reconcileCursor != "" && compareEventIDs(h.reconcileCursor, h.reconcileFloor) < 0 {
		h.reconcileCursor = h.reconcileFloor
	}
}

func (h *eventHub) trimSeenIDsLocked() {
	if len(h.seenIDs) <= h.maxSeenIDs {
		return
	}
	ids := make([]string, 0, len(h.seenIDs))
	for id := range h.seenIDs {
		ids = append(ids, id)
	}
	slices.SortFunc(ids, compareEventIDs)
	target := max(h.maxSeenIDs*3/4, 1)
	drop := len(ids) - target
	if drop <= 0 {
		return
	}
	newFloor := ids[drop-1]
	for _, id := range ids[:drop] {
		delete(h.seenIDs, id)
	}
	h.advanceReconcileFloorLocked(newFloor)
}

func (h *eventHub) recordSeenIDsLocked(ids []string) {
	for _, id := range ids {
		if id == "" {
			continue
		}
		if h.reconcileFloor != "" && compareEventIDs(id, h.reconcileFloor) <= 0 {
			continue
		}
		h.seenIDs[id] = struct{}{}
	}
	if len(h.seenIDs) > h.maxSeenIDs {
		h.trimSeenIDsLocked()
	}
}

func (h *eventHub) trySubscribeLiveFastLocked() (*eventSubscriber, string, bool) {
	if h.pollerCancel == nil || !h.primed {
		return nil, "", false
	}
	sub := h.newSubscriber()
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

func (h *eventHub) newSubscriber() *eventSubscriber {
	return &eventSubscriber{
		hub: h,
		ch:  make(chan hubDelivery, h.queueSize),
	}
}

// ensurePrimed seeds the hub's preexisting event snapshot before an explicit-cursor
// subscriber attaches so post-attach live events whose IDs sort below the cursor
// are never mistaken for preexisting history and dropped.
func (h *eventHub) ensurePrimed(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		return errEventHubClosed
	}
	if h.primed {
		h.mu.Unlock()
		return nil
	}
	h.mu.Unlock()

	h.syncMu.Lock()
	defer h.syncMu.Unlock()

	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		return errEventHubClosed
	}
	if h.primed {
		h.mu.Unlock()
		return nil
	}
	var prevDone chan struct{}
	if h.pollerCancel == nil {
		prevDone = h.lastPollerDone
	}
	h.mu.Unlock()

	if err := waitPollerExit(ctx, prevDone); err != nil {
		return err
	}
	arrivalSeq, hasArrival, err := h.snapshotArrivalSeq(ctx)
	if err != nil {
		return err
	}
	if hasArrival {
		return h.primeFromArrival(ctx, arrivalSeq)
	}
	drained, err := h.drainTail(ctx, "")
	if err != nil {
		return err
	}

	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return errEventHubClosed
	}
	if !h.primed {
		h.seedPrimedLocked(drained, arrivalSeq, hasArrival)
	}
	return nil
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
	startCursor := ""
	if h.primed {
		startCursor = h.reconcileFloor
	}
	var prevDone chan struct{}
	if h.pollerCancel == nil {
		prevDone = h.lastPollerDone
	}
	h.mu.Unlock()

	if err := waitPollerExit(ctx, prevDone); err != nil {
		return nil, "", err
	}
	arrivalSeq, hasArrival, err := h.snapshotArrivalSeq(ctx)
	if err != nil {
		return nil, "", err
	}
	drained, err := h.drainTail(ctx, startCursor)
	if err != nil {
		return nil, "", err
	}

	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return nil, "", errEventHubClosed
	}
	h.mergeDrainTailLocked(drained, arrivalSeq, hasArrival)
	sub := h.newSubscriber()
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
	sub := h.newSubscriber()
	h.subs[sub] = struct{}{}
	h.ensurePollerLocked()
	return sub, missed, true, nil
}

// attachAfterCatchup registers a live subscriber after Valkey historical
// catch-up completes at lastSentID. If the hub was unprimed, recent provides
// the tail of caught-up events to seed the ring and tail cursor (only for
// unfiltered scans). If the ring has already advanced past lastSentID, bridge
// returns the gap events; if lastSentID is older than the ring, needsMore is
// true and the caller should scan Valkey again from lastSentID.
func (h *eventHub) attachAfterCatchup(lastSentID string, state *catchUpState) (*eventSubscriber, []rawEvent, bool, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return nil, nil, false, errEventHubClosed
	}
	seeded := h.applyCatchUpStateLocked(state)
	bridge, needsMore := h.catchUpBridgeLocked(lastSentID, state, seeded)
	if needsMore {
		return nil, nil, true, nil
	}
	sub := h.newSubscriber()
	h.initSubscriberSkipLocked(sub, state)
	h.subs[sub] = struct{}{}
	h.ensurePollerLocked()
	return sub, bridge, false, nil
}

func (h *eventHub) ringCapacity() int    { return len(h.ring) }
func (h *eventHub) maxSeenCapacity() int { return h.maxSeenIDs }
func (h *eventHub) maxSkipCapacity() int { return h.maxSkipIDs }

func (h *eventHub) ringAfterLocked(cursor string) ([]rawEvent, bool) {
	if !h.primed || !h.ringHistoryScanned || h.pollerCancel == nil {
		return nil, false
	}
	if cursor == "" {
		if !h.ringCoversPrefix {
			return nil, false
		}
		return h.copyRingRangeLocked(h.oldestSeqLocked()), true
	}
	if !h.canServeCursorFromRingLocked(cursor) {
		return nil, false
	}
	all := h.copyRingRangeLocked(h.oldestSeqLocked())
	out := make([]rawEvent, 0, len(all))
	for _, ev := range all {
		if ev.ID != "" && compareEventIDs(ev.ID, cursor) > 0 {
			out = append(out, ev)
		}
	}
	slices.SortFunc(out, func(a, b rawEvent) int {
		return compareEventIDs(a.ID, b.ID)
	})
	return out, true
}

func (h *eventHub) oldestSeqLocked() uint64 {
	return h.nextSeq - uint64(h.ringLen) //nolint:gosec // ring buffer sequence arithmetic bounded by ring capacity
}

func (h *eventHub) copyRingRangeLocked(fromSeq uint64) []rawEvent {
	if fromSeq >= h.nextSeq || h.ringLen == 0 {
		return nil
	}
	oldest := h.oldestSeqLocked()
	if fromSeq < oldest {
		fromSeq = oldest
	}
	count := int(h.nextSeq - fromSeq) //nolint:gosec // ring buffer sequence arithmetic bounded by ring capacity
	out := make([]rawEvent, count)
	capN := len(h.ring)
	startOffset := int(fromSeq - oldest) //nolint:gosec // ring buffer sequence arithmetic bounded by ring capacity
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
		if len(h.seenIDs) > h.maxSeenIDs {
			h.trimSeenIDsLocked()
		}
	}
	capN := len(h.ring)
	if h.ringLen == capN {
		evicted := h.ring[h.ringHead]
		if evicted.ID != "" {
			delete(h.ringIndex, evicted.ID)
			h.recordRingEvictedLocked(evicted.ID)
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
