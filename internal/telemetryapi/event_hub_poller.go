package telemetryapi

import (
	"context"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

type eventArrivalReader interface {
	LatestEventArrivalSeq(ctx context.Context) (int64, error)
	ScanEventArrivals(ctx context.Context, afterSeq int64, limit int) ([]string, int64, error)
	LoadEventsBatch(ctx context.Context, ids []string) ([]redisstore.LoadedEntity, error)
}

func (h *eventHub) currentNextSeq() uint64 {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.nextSeq
}

// subscribeLiveAtArrival attaches a live-only subscriber in O(1) using the
// Valkey insertion-ordered arrival sequence when supported, avoiding an
// O(history) canonical scan before completing a WebSocket handshake.
func (h *eventHub) subscribeLiveAtArrival(ctx context.Context) (*eventSubscriber, string, error) {
	if _, ok := h.svc.deps.Entities.(eventArrivalReader); !ok {
		return h.subscribeLive(ctx)
	}
	if err := h.ensurePrimed(ctx); err != nil {
		return nil, "", err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return nil, "", errEventHubClosed
	}
	sub := h.newSubscriber()
	h.subs[sub] = struct{}{}
	tail := h.tailCursor
	h.ensurePollerLocked()
	return sub, tail, nil
}

func (h *eventHub) snapshotArrivalSeq(ctx context.Context) (int64, bool, error) {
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

func (h *eventHub) recordArrivalSeqLocked(arrivalSeq int64, hasArrival bool) {
	if hasArrival && !h.arrivalPrimed {
		h.arrivalSeq = arrivalSeq
		h.arrivalPrimed = true
	}
}

func (h *eventHub) seedPrimedLocked(recent []rawEvent, seenIDs []string, floor string, coversPrefix bool, arrivalSeq int64, hasArrival bool) {
	h.ringCoversPrefix = coversPrefix
	h.advanceReconcileFloorLocked(floor)
	for _, ev := range recent {
		h.appendRingLocked(ev)
	}
	h.recordSeenIDsLocked(seenIDs)
	h.recordArrivalSeqLocked(arrivalSeq, hasArrival)
	h.primed = true
}

func (h *eventHub) mergeDrainTailLocked(fetched []rawEvent, seenIDs []string, floor string, coversPrefix bool, arrivalSeq int64, hasArrival bool) {
	if !h.primed {
		h.seedPrimedLocked(fetched, seenIDs, floor, coversPrefix, arrivalSeq, hasArrival)
		return
	}
	h.advanceReconcileFloorLocked(floor)
	for _, ev := range fetched {
		h.appendRingLocked(ev)
	}
	h.recordSeenIDsLocked(seenIDs)
	h.recordArrivalSeqLocked(arrivalSeq, hasArrival)
}

func (h *eventHub) applyCatchUpStateLocked(state *catchUpState) {
	if state == nil {
		return
	}
	if state.filtered {
		h.recordArrivalSeqLocked(state.arrivalSeq, state.hasArrival)
		if state.hasArrival {
			h.primed = true
		}
		return
	}
	if !h.primed && (len(state.recent) > 0 || state.coversPrefix || state.scannedFromStart) {
		h.seedPrimedLocked(state.recent, state.seenIDs, state.reconcileFloor, state.coversPrefix, state.arrivalSeq, state.hasArrival)
		return
	}
	h.recordArrivalSeqLocked(state.arrivalSeq, state.hasArrival)
}

// appendSeenBounded appends non-empty event IDs from items into dst, keeping at
// most limit newest IDs (in ascending scan order) and advancing floor to the
// highest evicted ID whenever truncation occurs.
func appendSeenBounded(dst []string, floor string, items []rawEvent, limit int) ([]string, string) {
	if limit < 1 || len(items) == 0 {
		return dst, floor
	}
	for _, ev := range items {
		if ev.ID != "" {
			dst = append(dst, ev.ID)
		}
	}
	if len(dst) <= limit {
		return dst, floor
	}
	drop := len(dst) - limit
	evictedFloor := dst[drop-1]
	if floor == "" || compareEventIDs(evictedFloor, floor) > 0 {
		floor = evictedFloor
	}
	copy(dst, dst[drop:])
	return dst[:limit], floor
}

func appendRecentBounded(dst []rawEvent, items []rawEvent, limit int) ([]rawEvent, bool) {
	if limit < 1 || len(items) == 0 {
		return dst, false
	}
	if len(items) >= limit {
		truncated := len(dst) > 0 || len(items) > limit
		return append(dst[:0], items[len(items)-limit:]...), truncated
	}
	total := len(dst) + len(items)
	if total <= limit {
		return append(dst, items...), false
	}
	drop := total - limit
	copy(dst, dst[drop:])
	dst = append(dst[:len(dst)-drop], items...)
	return dst, true
}

// drainTail scans pages starting strictly after startCursor, collects bounded
// seen event IDs for dedupe, and retains only the newest ringCapacity events so
// memory remains O(max(ringCapacity, maxSeenIDs)) even on large historical logs.
func (h *eventHub) drainTail(ctx context.Context, startCursor string) ([]rawEvent, []string, string, bool, error) {
	cur := startCursor
	capN := h.ringCapacity()
	maxSeen := h.maxSeenCapacity()
	var recent []rawEvent
	var seen []string
	floor := startCursor
	coversPrefix := startCursor == ""
	for {
		if err := ctx.Err(); err != nil {
			return nil, nil, "", false, err
		}
		page, err := h.svc.scanRawEvents(ctx, cur)
		if err != nil {
			return nil, nil, "", false, err
		}
		if len(page.Items) > 0 {
			seen, floor = appendSeenBounded(seen, floor, page.Items, maxSeen)
			var truncated bool
			recent, truncated = appendRecentBounded(recent, page.Items, capN)
			if truncated {
				coversPrefix = false
			}
		}
		if page.Next == "" {
			return recent, seen, floor, coversPrefix, nil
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

func (h *eventHub) pollTail(ctx context.Context, startCursor string) bool {
	cursor := startCursor
	for {
		if ctx.Err() != nil {
			return false
		}
		page, err := h.svc.scanRawEvents(ctx, cursor)
		if err != nil {
			if ctx.Err() != nil {
				return false
			}
			h.broadcastError(err)
			return false
		}
		if len(page.Items) > 0 {
			h.publishItems(page.Items)
		}
		if page.Next == "" {
			return true
		}
		cursor = page.Next
	}
}

func clampReconcileCursor(cur, floor, tail string) string {
	if floor != "" && (cur == "" || compareEventIDs(cur, floor) < 0) {
		cur = floor
	}
	if cur != "" && tail != "" && compareEventIDs(cur, tail) >= 0 {
		return floor
	}
	return cur
}

func (h *eventHub) advanceReconcileCursorLocked(nextCur string) {
	if h.closed {
		return
	}
	if nextCur == "" || (h.tailCursor != "" && compareEventIDs(nextCur, h.tailCursor) >= 0) {
		h.reconcileCursor = h.reconcileFloor
		return
	}
	h.reconcileCursor = clampReconcileCursor(nextCur, h.reconcileFloor, h.tailCursor)
}

func (h *eventHub) pollReconcilePage(ctx context.Context, tailCursor, reconcileCursor, floor string) bool {
	if tailCursor == "" {
		return true
	}
	if ctx.Err() != nil {
		return false
	}
	cur := clampReconcileCursor(reconcileCursor, floor, tailCursor)
	page, err := h.svc.scanRawEvents(ctx, cur)
	if err != nil {
		if ctx.Err() != nil {
			return false
		}
		h.broadcastError(err)
		return false
	}
	if len(page.Items) > 0 {
		h.publishItems(page.Items)
	}
	h.mu.Lock()
	h.advanceReconcileCursorLocked(page.Next)
	h.mu.Unlock()
	return true
}

func (h *eventHub) pollArrivals(ctx context.Context, ar eventArrivalReader, startSeq int64) bool {
	seq := startSeq
	limit := max(h.svc.cfg.PageLimit, 1)
	for {
		if ctx.Err() != nil {
			return false
		}
		ids, nextSeq, err := ar.ScanEventArrivals(ctx, seq, limit)
		if err != nil {
			if ctx.Err() != nil {
				return false
			}
			h.broadcastError(err)
			return false
		}
		if len(ids) == 0 {
			return true
		}
		loaded, err := ar.LoadEventsBatch(ctx, ids)
		if err != nil {
			if ctx.Err() != nil {
				return false
			}
			h.broadcastError(err)
			return false
		}
		items := make([]rawEvent, 0, len(loaded))
		for _, ent := range loaded {
			if !ent.Found {
				continue
			}
			ev, err := parseRawEventMeta(ent.Payload)
			if err != nil {
				h.broadcastError(err)
				return false
			}
			items = append(items, ev)
		}
		if len(items) > 0 {
			h.publishItems(items)
		}
		h.mu.Lock()
		if nextSeq > h.arrivalSeq {
			h.arrivalSeq = nextSeq
		}
		h.mu.Unlock()
		if nextSeq <= seq || len(ids) < limit {
			return true
		}
		seq = nextSeq
	}
}

func (h *eventHub) pollOnce(ctx context.Context) bool {
	h.mu.Lock()
	tailCursor := h.tailCursor
	reconcileCursor := h.reconcileCursor
	floor := h.reconcileFloor
	arrivalSeq := h.arrivalSeq
	arrivalPrimed := h.arrivalPrimed
	h.mu.Unlock()

	if ar, ok := h.svc.deps.Entities.(eventArrivalReader); ok && arrivalPrimed {
		return h.pollArrivals(ctx, ar, arrivalSeq)
	}
	if !h.pollTail(ctx, tailCursor) {
		return false
	}
	return h.pollReconcilePage(ctx, tailCursor, reconcileCursor, floor)
}

func (h *eventHub) broadcastBatch(items []rawEvent) {
	h.publishItems(items)
}

func (h *eventHub) publishItems(items []rawEvent) {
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

type catchUpState struct {
	ringCap          int
	maxSeen          int
	filtered         bool
	startRingSeq     uint64
	recent           []rawEvent
	seenIDs          []string
	sentIDs          map[string]struct{}
	reconcileFloor   string
	scannedFromStart bool
	coversPrefix     bool
	arrivalSeq       int64
	hasArrival       bool
}

func newCatchUpState(cursor string, ringCap, maxSeen int, filtered bool, startRingSeq uint64) catchUpState {
	scannedFromStart := cursor == "" && !filtered
	var sentIDs map[string]struct{}
	if filtered {
		sentIDs = make(map[string]struct{})
	}
	return catchUpState{
		ringCap:          ringCap,
		maxSeen:          maxSeen,
		filtered:         filtered,
		startRingSeq:     startRingSeq,
		sentIDs:          sentIDs,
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

func (s *catchUpState) recordPage(items []rawEvent) {
	if len(items) == 0 {
		return
	}
	if s.filtered {
		for _, ev := range items {
			if ev.ID != "" {
				s.sentIDs[ev.ID] = struct{}{}
			}
		}
		return
	}
	if s.scannedFromStart {
		s.seenIDs, s.reconcileFloor = appendSeenBounded(s.seenIDs, s.reconcileFloor, items, s.maxSeen)
	}
	var wasTruncated bool
	s.recent, wasTruncated = appendRecentBounded(s.recent, items, s.ringCap)
	if wasTruncated {
		s.coversPrefix = false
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
