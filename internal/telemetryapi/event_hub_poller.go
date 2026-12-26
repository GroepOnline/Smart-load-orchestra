package telemetryapi

import (
	"context"
	"time"
)

// drainTail scans pages starting strictly after startCursor, collects all seen
// event IDs for dedupe, and retains only the newest ringCapacity events so ring
// memory remains O(ringCapacity) even on large historical logs.
func (h *eventHub) drainTail(ctx context.Context, startCursor string) ([]rawEvent, []string, bool, error) {
	cur := startCursor
	capN := h.ringCapacity()
	var recent []rawEvent
	var seen []string
	coversPrefix := startCursor == ""
	for {
		if err := ctx.Err(); err != nil {
			return nil, nil, false, err
		}
		page, err := h.svc.scanRawEvents(ctx, cur)
		if err != nil {
			return nil, nil, false, err
		}
		if len(page.Items) > 0 {
			for _, ev := range page.Items {
				if ev.ID != "" {
					seen = append(seen, ev.ID)
				}
			}
			var truncated bool
			recent, truncated = appendRecentBounded(recent, page.Items, capN)
			if truncated {
				coversPrefix = false
			}
		}
		if page.Next == "" {
			return recent, seen, coversPrefix, nil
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
	cursor := ""
	scanned := make(map[string]struct{})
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
		for _, ev := range page.Items {
			if ev.ID != "" {
				scanned[ev.ID] = struct{}{}
			}
		}
		if len(page.Items) > 0 {
			h.publishItems(page.Items, true)
		}
		if page.Next == "" {
			h.finishFullScan(scanned)
			return true
		}
		cursor = page.Next
	}
}

func (h *eventHub) finishFullScan(scanned map[string]struct{}) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return
	}
	for id := range h.seenIDs {
		if _, ok := scanned[id]; !ok {
			delete(h.seenIDs, id)
		}
	}
	h.seenComplete = true
}

func (h *eventHub) broadcastBatch(items []rawEvent) {
	h.publishItems(items, false)
}

func (h *eventHub) publishItems(items []rawEvent, fromPoll bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return
	}
	baseline := fromPoll && !h.seenComplete
	for _, ev := range items {
		if baseline && ev.ID != "" && h.tailCursor != "" && compareEventIDs(ev.ID, h.tailCursor) <= 0 {
			h.seenIDs[ev.ID] = struct{}{}
			continue
		}
		if !h.appendRingLocked(ev) {
			continue
		}
		h.deliverLocked(hubDelivery{event: ev}, baseline)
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

func (h *eventHub) deliverLocked(msg hubDelivery, baseline bool) {
	for sub := range h.subs {
		if baseline && msg.event.ID != "" && sub.attachCursor != "" && compareEventIDs(msg.event.ID, sub.attachCursor) <= 0 {
			continue
		}
		select {
		case sub.ch <- msg:
		default:
			sub.dropped.Store(true)
			delete(h.subs, sub)
			sub.close()
		}
	}
}
