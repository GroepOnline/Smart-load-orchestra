package redisstore

import (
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

func mirrorControlEventReap(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(keys) < 3 || (len(keys)-3)%4 != 0 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	n := (len(keys) - 3) / 4
	if len(args) != 3+n {
		return nil, errReply("ERR_BAD_INPUT")
	}
	nowMs, ok1 := parseRetentionInt(args[0])
	maxAgeMs, ok2 := parseRetentionInt(args[1])
	maxEntries, ok3 := parseRetentionInt(args[2])
	if !ok1 || !ok2 || !ok3 || nowMs < 0 || maxAgeMs < 0 || maxEntries < 0 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	base, ok := stripRetentionSlotSuffix(keys[0], ":idx")
	if !ok || keys[1] != base+":idx:arrival" || keys[2] != base+":arrival:meta" {
		return nil, errReply("ERR_BAD_INPUT")
	}
	typeNone := base + ":idx:type:none"
	jobNone := base + ":idx:job:none"
	for i := range n {
		id := args[3+i]
		k := 3 + i*4
		if id == "" ||
			keys[k] != base+":ent:"+id ||
			keys[k+1] != base+":life:"+id ||
			!strings.HasPrefix(keys[k+2], base+":idx:type:") ||
			!strings.HasPrefix(keys[k+3], base+":idx:job:") {
			return nil, errReply("ERR_BAD_INPUT")
		}
	}

	idxZ := f.zset(keys[0])
	arrZ := f.zset(keys[1])
	total := int64(max(len(idxZ), len(arrZ)))
	var reaped int64
	var maxPrunedSeq int64
	var maxPrunedSeqID string
	var maxLegacyID string

	for i := range n {
		id := args[3+i]
		k := 3 + i*4
		createdRaw, exists := fakeGet(f, keys[k], "created_ms")
		shouldReap := false
		if !exists {
			shouldReap = true
		} else {
			createdMs, err := strconv.ParseInt(createdRaw, 10, 64)
			expired := maxAgeMs > 0 && err == nil && (nowMs-createdMs) > maxAgeMs
			excess := maxEntries > 0 && total > maxEntries
			shouldReap = expired || excess
		}
		if !shouldReap {
			continue
		}
		arrScore, hasArr := arrZ[id]
		_, hadEnt := f.db[keys[k]]
		delete(f.db, keys[k])
		_, hadLife := f.db[keys[k+1]]
		delete(f.db, keys[k+1])
		_, hadIdx := idxZ[id]
		delete(idxZ, id)
		delete(arrZ, id)
		if keys[k+2] != typeNone {
			delete(f.zset(keys[k+2]), id)
		}
		if keys[k+3] != jobNone {
			delete(f.zset(keys[k+3]), id)
		}
		if hadEnt || hadLife || hadIdx || hasArr {
			reaped++
			total = int64(max(len(idxZ), len(arrZ)))
			if hasArr {
				if int64(arrScore) > maxPrunedSeq {
					maxPrunedSeq = int64(arrScore)
					maxPrunedSeqID = id
				}
			} else if maxLegacyID == "" || id > maxLegacyID {
				maxLegacyID = id
			}
		}
	}

	meta := f.hash(keys[2])
	floorSeq, _ := strconv.ParseInt(meta["retention_floor_seq"], 10, 64)
	floorID := meta["retention_floor_id"]
	if reaped > 0 {
		minRetainedID := ""
		for retainedID := range idxZ {
			if minRetainedID == "" || retainedID < minRetainedID {
				minRetainedID = retainedID
			}
		}
		candidateID := ""
		if maxPrunedSeq > floorSeq {
			floorSeq = maxPrunedSeq
			candidateID = maxPrunedSeqID
		} else if maxPrunedSeq == 0 && maxLegacyID != "" {
			candidateID = maxLegacyID
		}
		if candidateID != "" && (floorID == "" || candidateID > floorID) {
			if minRetainedID == "" || candidateID < minRetainedID {
				floorID = candidateID
			}
		}
		meta["retention_floor_seq"] = strconv.FormatInt(floorSeq, 10)
		meta["retention_floor_id"] = floorID
		meta["retention_updated_ms"] = strconv.FormatInt(nowMs, 10)
	}
	return []any{reaped, floorSeq, floorID}, nil
}

func mirrorControlDecisionTraceReap(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(keys) < 1 || (len(keys)-1)%2 != 0 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	n := (len(keys) - 1) / 2
	if len(args) != 4+n {
		return nil, errReply("ERR_BAD_INPUT")
	}
	nowMs, ok1 := parseRetentionInt(args[0])
	maxAgeMs, ok2 := parseRetentionInt(args[1])
	maxEntries, ok3 := parseRetentionInt(args[2])
	minRetMs, ok4 := parseRetentionInt(args[3])
	if !ok1 || !ok2 || !ok3 || !ok4 || nowMs < 0 || maxAgeMs < 0 || maxEntries < 0 || minRetMs < 0 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	base, ok := stripRetentionSlotSuffix(keys[0], ":idx")
	if !ok {
		return nil, errReply("ERR_BAD_INPUT")
	}
	for i := range n {
		id := args[4+i]
		k := 1 + i*2
		if id == "" || keys[k] != base+":ent:"+id || keys[k+1] != base+":life:"+id {
			return nil, errReply("ERR_BAD_INPUT")
		}
	}
	idxZ := f.zset(keys[0])
	total := int64(len(idxZ))
	var reaped int64
	type traceCandidate struct {
		k         int
		id        string
		createdMs int64
	}
	var excessCandidates []traceCandidate
	for i := range n {
		id := args[4+i]
		k := 1 + i*2
		createdRaw, exists := fakeGet(f, keys[k], "created_ms")
		if !exists {
			_, hadLife := f.db[keys[k+1]]
			delete(f.db, keys[k+1])
			_, hadIdx := idxZ[id]
			delete(idxZ, id)
			if hadLife || hadIdx {
				reaped++
				if hadIdx && total > 0 {
					total--
				}
			}
			continue
		}
		createdMs, err := strconv.ParseInt(createdRaw, 10, 64)
		var ageMs int64
		if err == nil && nowMs > createdMs {
			ageMs = nowMs - createdMs
		}
		if minRetMs > 0 && (err != nil || ageMs < minRetMs) {
			continue
		}
		expired := maxAgeMs > 0 && err == nil && ageMs > maxAgeMs
		if expired {
			delete(f.db, keys[k])
			delete(f.db, keys[k+1])
			_, hadIdx := idxZ[id]
			delete(idxZ, id)
			reaped++
			if hadIdx && total > 0 {
				total--
			}
		} else if maxEntries > 0 {
			var cm int64
			if err == nil {
				cm = createdMs
			}
			excessCandidates = append(excessCandidates, traceCandidate{k: k, id: id, createdMs: cm})
		}
	}
	if maxEntries > 0 && total > maxEntries && len(excessCandidates) > 0 {
		slices.SortFunc(excessCandidates, func(a, b traceCandidate) int {
			if a.createdMs != b.createdMs {
				if a.createdMs < b.createdMs {
					return -1
				}
				return 1
			}
			return strings.Compare(a.id, b.id)
		})
		for _, c := range excessCandidates {
			if total <= maxEntries {
				break
			}
			delete(f.db, keys[c.k])
			delete(f.db, keys[c.k+1])
			_, hadIdx := idxZ[c.id]
			delete(idxZ, c.id)
			reaped++
			if hadIdx && total > 0 {
				total--
			}
		}
	}
	return reaped, nil
}

func evictFakeDLQBounds(f *fakeServer, hashKey, idxKey, readyKey string, maxEntries int64, cutoffTS string, limit int64, excludeMember string) int64 {
	h := f.hash(hashKey)
	z := f.zset(idxKey)
	var evicted int64

	if cutoffTS != "" && (limit <= 0 || evicted < limit) {
		bound := cutoffTS + "|"
		members := make([]string, 0, len(z))
		for m := range z {
			if m < bound {
				members = append(members, m)
			}
		}
		slices.Sort(members)
		for _, m := range members {
			if limit > 0 && evicted >= limit {
				break
			}
			delete(z, m)
			if _, id, ok := strings.Cut(m, "|"); ok && id != "" {
				delete(h, id)
			}
			evicted++
		}
	}

	if maxEntries > 0 && (limit <= 0 || evicted < limit) {
		excess := int64(len(z)) - maxEntries
		if excess > 0 {
			if limit > 0 && excess > limit-evicted {
				excess = limit - evicted
			}
			members := make([]string, 0, len(z))
			for m := range z {
				members = append(members, m)
			}
			slices.Sort(members)
			toEvict := excess
			for _, m := range members {
				if toEvict <= 0 {
					break
				}
				if excludeMember != "" && m == excludeMember {
					continue
				}
				delete(z, m)
				if _, id, ok := strings.Cut(m, "|"); ok && id != "" {
					delete(h, id)
				}
				evicted++
				toEvict--
			}
		}
	}

	if len(h) == 0 {
		delete(f.hash(readyKey), "v")
	}
	return evicted
}

func mirrorControlWebhookDLQReap(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(keys) != 3 || len(args) != 3 || !validDLQKey(keys[0]) || keys[1] != keys[0]+":idx" || keys[2] != keys[0]+":idx:ready" {
		return nil, errReply("ERR_BAD_INPUT")
	}
	maxEntries, ok1 := parseRetentionInt(args[0])
	limit, ok2 := parseRetentionInt(args[2])
	if !ok1 || !ok2 || maxEntries < 0 || limit < 1 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	evicted := evictFakeDLQBounds(f, keys[0], keys[1], keys[2], maxEntries, args[1], limit, "")
	return evicted, nil
}
