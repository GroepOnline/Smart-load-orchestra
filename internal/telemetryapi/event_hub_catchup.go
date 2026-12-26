package telemetryapi

type catchUpState struct {
	ringCap          int
	maxSeen          int
	filtered         bool
	startRingSeq     uint64
	recent           []rawEvent
	seenIDs          []string
	sentIDs          map[string]struct{}
	reconcileFloor   string
	evictedMax       string
	scannedFromStart bool
	coversPrefix     bool
	arrivalSeq       int64
	hasArrival       bool
}

func newCatchUpState(cursor string, ringCap, maxSeen int, filtered bool, startRingSeq uint64) catchUpState {
	scannedFromStart := cursor == "" && !filtered
	return catchUpState{
		ringCap:          ringCap,
		maxSeen:          maxSeen,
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

func (s *catchUpState) recordPage(items []rawEvent) {
	if len(items) == 0 {
		return
	}
	if s.sentIDs == nil {
		s.sentIDs = make(map[string]struct{}, len(items))
	}
	for _, ev := range items {
		if ev.ID != "" {
			s.sentIDs[ev.ID] = struct{}{}
		}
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
		h.seedPrimedLocked(drainTailResult{
			recent:       state.recent,
			seenIDs:      state.seenIDs,
			floor:        state.reconcileFloor,
			evictedMax:   state.evictedMax,
			coversPrefix: state.coversPrefix,
			fromStart:    state.scannedFromStart,
		}, state.arrivalSeq, state.hasArrival)
		return
	}
	h.recordArrivalSeqLocked(state.arrivalSeq, state.hasArrival)
}

func (h *eventHub) canServeCursorFromRingLocked(cursor string) bool {
	if _, ok := h.ringIndex[cursor]; !ok {
		return false
	}
	if h.ringCoversPrefix {
		return true
	}
	return h.ringEvictedMaxID != "" && compareEventIDs(cursor, h.ringEvictedMaxID) >= 0
}

func (h *eventHub) catchUpBridgeLocked(lastSentID string, state *catchUpState) ([]rawEvent, bool) {
	if state != nil && state.filtered {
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
