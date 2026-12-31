package redistest

import (
	"cmp"
	"slices"
	"strconv"
	"strings"
)

func parseRetentionInt(raw string) (int64, bool) {
	v, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || v < 0 || v > 9007199254740991 {
		return 0, false
	}
	return v, true
}

func stripRetentionSlotSuffix(key, suffix string) (string, bool) {
	if !strings.HasSuffix(key, suffix) {
		return "", false
	}
	base := strings.TrimSuffix(key, suffix)
	if len(base) < 3 || base[0] != '{' || base[len(base)-1] != '}' || strings.ContainsAny(base[1:len(base)-1], "{}") {
		return "", false
	}
	return base, true
}

type eventReapBounds struct {
	base       string
	n          int
	nowMs      int64
	maxAgeMs   int64
	maxEntries int64
}

func validEventReapItemKeys(base string, keys, args []string, n int) bool {
	for i := range n {
		id, k := args[3+i], 3+i*4
		if id == "" || keys[k] != base+":ent:"+id || keys[k+1] != base+":life:"+id ||
			!strings.HasPrefix(keys[k+2], base+":idx:type:") || !strings.HasPrefix(keys[k+3], base+":idx:job:") {
			return false
		}
	}
	return true
}

func parseEventReapBounds(keys, args []string) (eventReapBounds, *ReplyError) {
	if len(keys) < 3 || (len(keys)-3)%4 != 0 {
		return eventReapBounds{}, ErrReply("ERR_BAD_INPUT")
	}
	n := (len(keys) - 3) / 4
	if len(args) != 3+n {
		return eventReapBounds{}, ErrReply("ERR_BAD_INPUT")
	}
	nowMs, ok1 := parseRetentionInt(args[0])
	maxAgeMs, ok2 := parseRetentionInt(args[1])
	maxEntries, ok3 := parseRetentionInt(args[2])
	base, okBase := stripRetentionSlotSuffix(keys[0], ":idx")
	if !ok1 || !ok2 || !ok3 || !okBase || keys[1] != base+":idx:arrival" || keys[2] != base+":arrival:meta" {
		return eventReapBounds{}, ErrReply("ERR_BAD_INPUT")
	}
	if !validEventReapItemKeys(base, keys, args, n) {
		return eventReapBounds{}, ErrReply("ERR_BAD_INPUT")
	}
	return eventReapBounds{base: base, n: n, nowMs: nowMs, maxAgeMs: maxAgeMs, maxEntries: maxEntries}, nil
}

type eventReapProgress struct {
	reaped         int64
	maxPrunedSeq   int64
	maxPrunedSeqID string
	maxLegacyID    string
}

func mirrorControlEventReap(f *Server, keys, args []string) (any, *ReplyError) {
	b, rerr := parseEventReapBounds(keys, args)
	if rerr != nil {
		return nil, rerr
	}
	idxZ, arrZ := f.ZSet(keys[0]), f.ZSet(keys[1])
	var prog eventReapProgress
	for i := range b.n {
		reapOneEvent(f, b, keys, args[3+i], 3+i*4, idxZ, arrZ, &prog)
	}
	floorSeq, floorID := updateEventRetentionFloor(f.Hash(keys[2]), idxZ, b.nowMs, prog)
	return []any{prog.reaped, floorSeq, floorID}, nil
}

func reapOneEvent(f *Server, b eventReapBounds, keys []string, id string, k int, idxZ, arrZ map[string]int64, prog *eventReapProgress) {
	total := int64(max(len(idxZ), len(arrZ)))
	if !shouldReapEvent(f, keys[k], b.nowMs, b.maxAgeMs, b.maxEntries, total) {
		return
	}
	arrScore, hasArr := arrZ[id]
	_, hadEnt := f.DB[keys[k]]
	delete(f.DB, keys[k])
	_, hadLife := f.DB[keys[k+1]]
	delete(f.DB, keys[k+1])
	_, hadIdx := idxZ[id]
	delete(idxZ, id)
	delete(arrZ, id)
	if keys[k+2] != b.base+":idx:type:none" {
		delete(f.ZSet(keys[k+2]), id)
	}
	if keys[k+3] != b.base+":idx:job:none" {
		delete(f.ZSet(keys[k+3]), id)
	}
	if hadEnt || hadLife || hadIdx || hasArr {
		recordReapedEvent(prog, id, arrScore, hasArr)
	}
}

func shouldReapEvent(f *Server, entKey string, nowMs, maxAgeMs, maxEntries, total int64) bool {
	createdRaw, exists := fakeGet(f, entKey, "created_ms")
	if !exists {
		return true
	}
	createdMs, err := strconv.ParseInt(createdRaw, 10, 64)
	expired := maxAgeMs > 0 && err == nil && (nowMs-createdMs) > maxAgeMs
	excess := maxEntries > 0 && total > maxEntries
	return expired || excess
}

func recordReapedEvent(prog *eventReapProgress, id string, arrScore int64, hasArr bool) {
	prog.reaped++
	if hasArr {
		if arrScore > prog.maxPrunedSeq {
			prog.maxPrunedSeq = arrScore
			prog.maxPrunedSeqID = id
		}
		return
	}
	if prog.maxLegacyID == "" || id > prog.maxLegacyID {
		prog.maxLegacyID = id
	}
}

func updateEventRetentionFloor(meta map[string]string, idxZ map[string]int64, nowMs int64, prog eventReapProgress) (int64, string) {
	floorSeq, _ := strconv.ParseInt(meta["retention_floor_seq"], 10, 64)
	floorID := meta["retention_floor_id"]
	if prog.reaped == 0 {
		return floorSeq, floorID
	}
	minRetainedID := ""
	for retainedID := range idxZ {
		if minRetainedID == "" || retainedID < minRetainedID {
			minRetainedID = retainedID
		}
	}
	candidateID := ""
	if prog.maxPrunedSeq > floorSeq {
		floorSeq = prog.maxPrunedSeq
		candidateID = prog.maxPrunedSeqID
	} else if prog.maxPrunedSeq == 0 && prog.maxLegacyID != "" {
		candidateID = prog.maxLegacyID
	}
	if candidateID != "" && (floorID == "" || candidateID > floorID) && (minRetainedID == "" || candidateID < minRetainedID) {
		floorID = candidateID
	}
	meta["retention_floor_seq"] = strconv.FormatInt(floorSeq, 10)
	meta["retention_floor_id"] = floorID
	meta["retention_updated_ms"] = strconv.FormatInt(nowMs, 10)
	return floorSeq, floorID
}

type traceReapBounds struct {
	n          int
	nowMs      int64
	maxAgeMs   int64
	maxEntries int64
	minRetMs   int64
}

type traceCandidate struct {
	k         int
	id        string
	createdMs int64
}

func parseTraceReapBounds(keys, args []string) (traceReapBounds, *ReplyError) {
	if len(keys) < 2 || (len(keys)-2)%2 != 0 {
		return traceReapBounds{}, ErrReply("ERR_BAD_INPUT")
	}
	n := (len(keys) - 2) / 2
	if len(args) != 4+n {
		return traceReapBounds{}, ErrReply("ERR_BAD_INPUT")
	}
	nowMs, ok1 := parseRetentionInt(args[0])
	maxAgeMs, ok2 := parseRetentionInt(args[1])
	maxEntries, ok3 := parseRetentionInt(args[2])
	minRetMs, ok4 := parseRetentionInt(args[3])
	base, okBase := stripRetentionSlotSuffix(keys[0], ":idx")
	if !ok1 || !ok2 || !ok3 || !ok4 || !okBase || keys[1] != base+":idx:created" {
		return traceReapBounds{}, ErrReply("ERR_BAD_INPUT")
	}
	for i := range n {
		id, k := args[4+i], 2+i*2
		if id == "" || keys[k] != base+":ent:"+id || keys[k+1] != base+":life:"+id {
			return traceReapBounds{}, ErrReply("ERR_BAD_INPUT")
		}
	}
	return traceReapBounds{n: n, nowMs: nowMs, maxAgeMs: maxAgeMs, maxEntries: maxEntries, minRetMs: minRetMs}, nil
}

func mirrorControlDecisionTraceReap(f *Server, keys, args []string) (any, *ReplyError) {
	b, rerr := parseTraceReapBounds(keys, args)
	if rerr != nil {
		return nil, rerr
	}
	idxZ := f.ZSet(keys[0])
	createdZ := f.ZSet(keys[1])
	total := int64(len(idxZ))
	var reaped int64
	var excessCandidates []traceCandidate
	for i := range b.n {
		id, k := args[4+i], 2+i*2
		if cand, didReap, decTotal := processTraceReapItem(f, keys, idxZ, createdZ, b, id, k); didReap {
			reaped++
			if decTotal && total > 0 {
				total--
			}
		} else if cand != nil {
			excessCandidates = append(excessCandidates, *cand)
		}
	}
	reaped += reapExcessTraces(f, keys, idxZ, createdZ, b.maxEntries, total, excessCandidates)
	return reaped, nil
}

func processTraceReapItem(f *Server, keys []string, idxZ, createdZ map[string]int64, b traceReapBounds, id string, k int) (*traceCandidate, bool, bool) {
	createdRaw, exists := fakeGet(f, keys[k], "created_ms")
	if !exists {
		_, hadLife := f.DB[keys[k+1]]
		delete(f.DB, keys[k+1])
		_, hadIdx := idxZ[id]
		delete(idxZ, id)
		_, hadCreated := createdZ[id]
		delete(createdZ, id)
		return nil, hadLife || hadIdx || hadCreated, hadIdx
	}
	createdMs, err := strconv.ParseInt(createdRaw, 10, 64)
	var ageMs int64
	if err == nil && b.nowMs > createdMs {
		ageMs = b.nowMs - createdMs
	}
	if b.minRetMs > 0 && (err != nil || ageMs < b.minRetMs) {
		return nil, false, false
	}
	if b.maxAgeMs > 0 && err == nil && ageMs > b.maxAgeMs {
		delete(f.DB, keys[k])
		delete(f.DB, keys[k+1])
		_, hadIdx := idxZ[id]
		delete(idxZ, id)
		delete(createdZ, id)
		return nil, true, hadIdx
	}
	if b.maxEntries > 0 {
		var cm int64
		if err == nil {
			cm = createdMs
		}
		return &traceCandidate{k: k, id: id, createdMs: cm}, false, false
	}
	return nil, false, false
}

func reapExcessTraces(f *Server, keys []string, idxZ, createdZ map[string]int64, maxEntries, total int64, candidates []traceCandidate) int64 {
	if maxEntries <= 0 || total <= maxEntries || len(candidates) == 0 {
		return 0
	}
	slices.SortFunc(candidates, func(a, b traceCandidate) int {
		return cmp.Or(cmp.Compare(a.createdMs, b.createdMs), strings.Compare(a.id, b.id))
	})
	var reaped int64
	for _, c := range candidates {
		if total <= maxEntries {
			break
		}
		delete(f.DB, keys[c.k])
		delete(f.DB, keys[c.k+1])
		_, hadIdx := idxZ[c.id]
		delete(idxZ, c.id)
		delete(createdZ, c.id)
		reaped++
		if hadIdx && total > 0 {
			total--
		}
	}
	return reaped
}

func parseSafeInt64(raw string) (int64, bool) {
	v, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || v < -9007199254740991 || v > 9007199254740991 {
		return 0, false
	}
	return v, true
}

func mirrorControlDecisionTraceCreatedBackfillEntry(f *Server, keys, args []string) (any, *ReplyError) {
	if len(keys) != 2 || len(args) != 1 || args[0] == "" {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	id := args[0]
	base, ok := stripRetentionSlotSuffix(keys[0], ":ent:"+id)
	if !ok || keys[1] != base+":idx:created" {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	createdRaw, exists := fakeGet(f, keys[0], "created_ms")
	if !exists {
		return int64(0), nil
	}
	createdMs, ok := parseSafeInt64(createdRaw)
	if !ok {
		return int64(0), nil
	}
	createdZ := f.ZSet(keys[1])
	if _, already := createdZ[id]; already {
		return int64(0), nil
	}
	createdZ[id] = createdMs
	return int64(1), nil
}

func mirrorControlDecisionTraceCreatedBackfillComplete(f *Server, keys, args []string) (any, *ReplyError) {
	return mirrorBackfillMarker(f, keys, args, ":idx-created-backfill-complete", "1")
}

func evictDLQBounds(f *Server, hashKey, idxKey, readyKey string, maxEntries int64, cutoffTS string, limit int64, excludeMember string) int64 {
	h, z := f.Hash(hashKey), f.ZSet(idxKey)
	evicted := evictDLQBeforeCutoff(h, z, cutoffTS, limit)
	evicted += evictDLQExcess(h, z, maxEntries, limit, evicted, excludeMember)
	if len(h) == 0 {
		delete(f.Hash(readyKey), "v")
	}
	return evicted
}

func evictDLQBeforeCutoff(h map[string]string, z map[string]int64, cutoffTS string, limit int64) int64 {
	if cutoffTS == "" {
		return 0
	}
	bound := cutoffTS + "|"
	members := make([]string, 0, len(z))
	for m := range z {
		if m < bound {
			members = append(members, m)
		}
	}
	slices.Sort(members)
	var evicted int64
	for _, m := range members {
		if limit > 0 && evicted >= limit {
			break
		}
		deleteDLQMember(h, z, m)
		evicted++
	}
	return evicted
}

func evictDLQExcess(h map[string]string, z map[string]int64, maxEntries, limit, alreadyEvicted int64, excludeMember string) int64 {
	if maxEntries <= 0 || (limit > 0 && alreadyEvicted >= limit) {
		return 0
	}
	excess := int64(len(z)) - maxEntries
	if excess <= 0 {
		return 0
	}
	if limit > 0 && excess > limit-alreadyEvicted {
		excess = limit - alreadyEvicted
	}
	members := make([]string, 0, len(z))
	for m := range z {
		members = append(members, m)
	}
	slices.Sort(members)
	var evicted int64
	for _, m := range members {
		if evicted >= excess {
			break
		}
		if excludeMember != "" && m == excludeMember {
			continue
		}
		deleteDLQMember(h, z, m)
		evicted++
	}
	return evicted
}

func deleteDLQMember(h map[string]string, z map[string]int64, m string) {
	delete(z, m)
	if _, id, ok := strings.Cut(m, "|"); ok && id != "" {
		delete(h, id)
	}
}

func mirrorControlWebhookDLQReap(f *Server, keys, args []string) (any, *ReplyError) {
	if len(keys) != 3 || len(args) != 3 || !validDLQKey(keys[0]) ||
		keys[1] != keys[0]+":idx" || keys[2] != keys[0]+":idx:ready" {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	maxEntries, ok1 := parseRetentionInt(args[0])
	limit, ok2 := parseRetentionInt(args[2])
	if !ok1 || !ok2 || maxEntries < 0 || limit < 1 {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	return evictDLQBounds(f, keys[0], keys[1], keys[2], maxEntries, args[1], limit, ""), nil
}
