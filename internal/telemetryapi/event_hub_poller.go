package telemetryapi

import (
	"context"
	"time"
)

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

func (h *eventHub) pollOnce(ctx context.Context) bool {
	h.mu.Lock()
	tailCursor := h.tailCursor
	reconcileCursor := h.reconcileCursor
	floor := h.reconcileFloor
	h.mu.Unlock()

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
	recent           []rawEvent
	seenIDs          []string
	reconcileFloor   string
	scannedFromStart bool
	coversPrefix     bool
}

func newCatchUpState(cursor string, ringCap, maxSeen int) catchUpState {
	scannedFromStart := cursor == ""
	return catchUpState{
		ringCap:          ringCap,
		maxSeen:          maxSeen,
		scannedFromStart: scannedFromStart,
		coversPrefix:     scannedFromStart,
	}
}

func (s *catchUpState) recordPage(items []rawEvent) {
	if len(items) == 0 {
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
