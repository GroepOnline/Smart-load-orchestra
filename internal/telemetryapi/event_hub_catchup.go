package telemetryapi

import (
	"context"

	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

type eventArrivalReader interface {
	LatestEventArrivalSeq(ctx context.Context) (int64, error)
	ScanEventArrivals(ctx context.Context, afterSeq int64, limit int) ([]string, int64, error)
	LoadEventsBatch(ctx context.Context, ids []string) ([]redisstore.LoadedEntity, error)
}

type eventLatestIDReader interface {
	LatestEventID(ctx context.Context) (string, error)
}

type eventHubCatchup struct {
	hub *eventHub
}

func (c *eventHubCatchup) trySubscribeLiveArrivalFastLocked() (*eventSubscriber, string, bool) {
	h := c.hub
	if h.pollerCancel == nil || !h.primed || !h.arrivalPrimed {
		return nil, "", false
	}
	sub := h.newSubscriber()
	h.subs[sub] = struct{}{}
	return sub, h.tailCursor, true
}

// subscribeLiveAtArrival attaches a live-only subscriber in O(1) using the
// Valkey insertion-ordered arrival sequence when supported, avoiding an
// O(history) canonical scan before completing a WebSocket handshake. When the
// hub was idle (poller stopped), it snapshots the current arrival sequence so
// idle-backlog events are never replayed to a tail-only subscriber.
func (c *eventHubCatchup) subscribeLiveAtArrival(ctx context.Context) (*eventSubscriber, string, error) {
	h := c.hub
	if _, ok := h.svc.deps.Entities.(eventArrivalReader); !ok {
		return h.subscribeLive(ctx)
	}
	if err := ctx.Err(); err != nil {
		return nil, "", err
	}
	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		return nil, "", errEventHubClosed
	}
	if sub, tail, ok := h.trySubscribeLiveArrivalFastLocked(); ok {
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
	if sub, tail, ok := h.trySubscribeLiveArrivalFastLocked(); ok {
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
	arrivalSeq, _, err := h.snapshotArrivalSeq(ctx)
	if err != nil {
		return nil, "", err
	}
	latestID, hasLatest, err := h.snapshotLatestEventID(ctx)
	if err != nil {
		return nil, "", err
	}

	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return nil, "", errEventHubClosed
	}
	if h.pollerCancel == nil {
		h.advanceArrivalPrimeLocked(arrivalSeq, latestID, hasLatest)
	}
	sub := h.newSubscriber()
	h.subs[sub] = struct{}{}
	tail := h.tailCursor
	h.ensurePollerLocked()
	return sub, tail, nil
}

func (c *eventHubCatchup) snapshotArrivalSeq(ctx context.Context) (int64, bool, error) {
	h := c.hub
	ar, ok := h.svc.deps.Entities.(eventArrivalReader)
	if !ok {
		return 0, false, nil
	}
	seq, err := ar.LatestEventArrivalSeq(ctx)
	if err != nil {
		return 0, false, err
	}
	return seq, true, nil
}

func (c *eventHubCatchup) snapshotLatestEventID(ctx context.Context) (string, bool, error) {
	h := c.hub
	lr, ok := h.svc.deps.Entities.(eventLatestIDReader)
	if !ok {
		return "", false, nil
	}
	id, err := lr.LatestEventID(ctx)
	if err != nil {
		return "", false, err
	}
	return id, true, nil
}

func (c *eventHubCatchup) recordArrivalSeqLocked(arrivalSeq int64, hasArrival bool) {
	h := c.hub
	if hasArrival && !h.arrivalPrimed {
		h.arrivalSeq = arrivalSeq
		h.arrivalPrimed = true
	}
}

func (c *eventHubCatchup) primeFromArrival(ctx context.Context, arrivalSeq int64) error {
	h := c.hub
	latestID, hasLatest, err := h.snapshotLatestEventID(ctx)
	if err != nil {
		return err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return errEventHubClosed
	}
	if !h.primed {
		h.advanceArrivalPrimeLocked(arrivalSeq, latestID, hasLatest)
	}
	return nil
}

func (c *eventHubCatchup) advanceArrivalPrimeLocked(arrivalSeq int64, latestID string, hasLatest bool) {
	h := c.hub
	skippedIdle := h.arrivalPrimed && arrivalSeq > h.arrivalSeq
	if !h.arrivalPrimed || arrivalSeq > h.arrivalSeq {
		h.arrivalSeq = arrivalSeq
		h.arrivalPrimed = true
	}
	h.primed = true
	if arrivalSeq == 0 && (!hasLatest || latestID == "") {
		if !h.ringHistoryScanned {
			h.ringHistoryScanned = true
			h.ringCoversPrefix = true
		}
		return
	}
	if skippedIdle {
		h.ringCoversPrefix = false
	}
	if hasLatest {
		h.ringHistoryScanned = true
		h.ringCoversPrefix = false
		h.recordRingEvictedLocked(latestID)
		return
	}
	if skippedIdle || !h.ringHistoryScanned {
		h.ringHistoryScanned = false
		h.ringCoversPrefix = false
	}
}

type catchUpState struct {
	ringCap          int
	maxSeen          int
	maxSkip          int
	filtered         bool
	startRingSeq     uint64
	recent           []rawEvent
	seenIDs          []string
	sentIDs          map[string]struct{}
	sentOrder        []string
	sentHead         int
	reconcileFloor   string
	evictedMax       string
	scannedFromStart bool
	coversPrefix     bool
	arrivalSeq       int64
	hasArrival       bool
	endArrivalSeq    int64
	hasEndArrival    bool
}

func newCatchUpState(cursor string, ringCap, maxSeen, maxSkip int, filtered bool, startRingSeq uint64) catchUpState {
	scannedFromStart := cursor == "" && !filtered
	return catchUpState{
		ringCap:          ringCap,
		maxSeen:          maxSeen,
		maxSkip:          maxSkip,
		filtered:         filtered,
		startRingSeq:     startRingSeq,
		sentIDs:          make(map[string]struct{}),
		scannedFromStart: scannedFromStart,
		coversPrefix:     scannedFromStart,
	}
}

func filterUnsentEvents(items []rawEvent, sentIDs map[string]struct{}) []rawEvent {
	if len(items) == 0 || len(sentIDs) == 0 {
		return items
	}
	out := make([]rawEvent, 0, len(items))
	for _, ev := range items {
		if ev.ID != "" {
			if _, ok := sentIDs[ev.ID]; ok {
				continue
			}
		}
		out = append(out, ev)
	}
	return out
}

func (s *catchUpState) recordSentID(id string) {
	if id == "" {
		return
	}
	if _, exists := s.sentIDs[id]; exists {
		return
	}
	if s.maxSkip > 0 {
		if len(s.sentOrder) < s.maxSkip {
			s.sentOrder = append(s.sentOrder, id)
		} else {
			delete(s.sentIDs, s.sentOrder[s.sentHead])
			s.sentOrder[s.sentHead] = id
			s.sentHead = (s.sentHead + 1) % s.maxSkip
		}
	}
	s.sentIDs[id] = struct{}{}
}

func (s *catchUpState) recordPage(items []rawEvent) {
	if len(items) == 0 {
		return
	}
	if s.sentIDs == nil {
		s.sentIDs = make(map[string]struct{}, min(len(items), max(s.maxSkip, 1)))
	}
	for _, ev := range items {
		s.recordSentID(ev.ID)
	}
	if s.filtered {
		return
	}
	if s.scannedFromStart {
		s.seenIDs, s.reconcileFloor = appendSeenBounded(s.seenIDs, s.reconcileFloor, items, s.maxSeen)
	}
	var evictedMax string
	var wasTruncated bool
	s.recent, evictedMax, wasTruncated = appendRecentBounded(s.recent, items, s.ringCap)
	if wasTruncated {
		s.coversPrefix = false
		s.evictedMax = maxEventID(s.evictedMax, evictedMax)
	}
}

func maxCatchUpEventID(lastID string, items []rawEvent) string {
	candidate := lastID
	for _, ev := range items {
		if ev.ID != "" && (candidate == "" || compareEventIDs(ev.ID, candidate) > 0) {
			candidate = ev.ID
		}
	}
	return candidate
}

func flushCatchUpItems(
	items []rawEvent,
	lastID string,
	writeBatch func(items []rawEvent, lastID string, checkOrder bool) (string, error),
) (string, error) {
	if len(items) == 0 {
		return lastID, nil
	}
	return writeBatch(items, lastID, true)
}

func (c *eventHubCatchup) applyCatchUpStateLocked(state *catchUpState) bool {
	h := c.hub
	if state == nil {
		return false
	}
	if state.filtered {
		h.recordArrivalSeqLocked(state.arrivalSeq, state.hasArrival)
		if state.hasArrival {
			h.primed = true
		}
		return false
	}
	if !h.primed && (len(state.recent) > 0 || state.coversPrefix || state.scannedFromStart) {
		h.seedPrimedLocked(drainTailResult{
			recent:       state.recent,
			seenIDs:      state.seenIDs,
			floor:        state.reconcileFloor,
			evictedMax:   state.evictedMax,
			coversPrefix: state.coversPrefix,
			fromStart:    state.scannedFromStart,
		}, state.arrivalSeq, state.hasArrival)
		return true
	}
	h.recordArrivalSeqLocked(state.arrivalSeq, state.hasArrival)
	return false
}

func (c *eventHubCatchup) initSubscriberSkipLocked(sub *eventSubscriber, state *catchUpState) {
	h := c.hub
	if state == nil || len(state.sentIDs) == 0 {
		return
	}
	if state.hasEndArrival && h.arrivalPrimed && h.arrivalSeq >= state.endArrivalSeq {
		return
	}
	skip := make(map[string]struct{}, len(state.sentIDs))
	for id := range state.sentIDs {
		if _, seen := h.seenIDs[id]; seen {
			continue
		}
		if h.reconcileFloor != "" && compareEventIDs(id, h.reconcileFloor) <= 0 {
			continue
		}
		skip[id] = struct{}{}
	}
	if len(skip) == 0 {
		return
	}
	sub.skipIDs = skip
	if state.hasEndArrival {
		sub.skipUntilArrivalSeq = state.endArrivalSeq
		sub.hasSkipUntilArrival = true
	}
}

func (c *eventHubCatchup) canServeCursorFromRingLocked(cursor string) bool {
	h := c.hub
	if _, ok := h.ringIndex[cursor]; !ok {
		return false
	}
	if h.ringCoversPrefix {
		return true
	}
	return h.ringEvictedMaxID != "" && compareEventIDs(cursor, h.ringEvictedMaxID) >= 0
}

func (c *eventHubCatchup) catchUpBridgeLocked(lastSentID string, state *catchUpState, seeded bool) ([]rawEvent, bool) {
	h := c.hub
	if seeded {
		return nil, false
	}
	if state != nil && h.oldestSeqLocked() <= state.startRingSeq {
		return filterUnsentEvents(h.copyRingRangeLocked(state.startRingSeq), state.sentIDs), false
	}
	if lastSentID != "" {
		if missed, ok := h.ringAfterLocked(lastSentID); ok {
			return filterUnsentEvents(missed, sentIDsOf(state)), false
		}
		if h.tailCursor != "" && compareEventIDs(lastSentID, h.tailCursor) < 0 {
			return nil, true
		}
		return nil, false
	}
	if h.tailCursor == "" {
		return nil, false
	}
	if !h.ringCoversPrefix {
		return nil, true
	}
	return filterUnsentEvents(h.copyRingRangeLocked(h.oldestSeqLocked()), sentIDsOf(state)), false
}

func sentIDsOf(state *catchUpState) map[string]struct{} {
	if state == nil {
		return nil
	}
	return state.sentIDs
}
