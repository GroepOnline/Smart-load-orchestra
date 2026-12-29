package redisstore

import (
	"slices"
	"strconv"
	"strings"
)

func mirrorControlEventReap(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(args) < 4 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	count := len(args) - 3
	if len(keys) != 3+count*4 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	nowMs, err := strconv.ParseInt(args[0], 10, 64)
	if err != nil {
		return nil, errReply("ERR_BAD_INPUT")
	}
	maxAgeMs, err := strconv.ParseInt(args[1], 10, 64)
	if err != nil || maxAgeMs < 1 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	maxEntries, err := strconv.ParseInt(args[2], 10, 64)
	if err != nil || maxEntries < 1 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	base, ok := poolShapeBase(keys[0], ":idx")
	if !ok || keys[1] != base+":idx:arrival" || keys[2] != base+":arrival:meta" {
		return nil, errReply("ERR_BAD_INPUT")
	}
	typePrefix := base + ":idx:type:"
	jobPrefix := base + ":idx:job:"
	for i := range count {
		id := args[i+3]
		bk := 3 + i*4
		if id == "" || keys[bk] != base+":ent:"+id || keys[bk+1] != base+":life:"+id ||
			!strings.HasPrefix(keys[bk+2], typePrefix) || !strings.HasPrefix(keys[bk+3], jobPrefix) {
			return nil, errReply("ERR_BAD_INPUT")
		}
	}
	cutoffMs := nowMs - maxAgeMs
	idx := f.zset(keys[0])
	arrival := f.zset(keys[1])
	curCount := int64(len(idx))
	var reaped int64
	var maxReapedSeq int64
	maxReapedID := ""

	for i := range count {
		id := args[i+3]
		bk := 3 + i*4
		createdRaw, exists := fakeGet(f, keys[bk], "created_ms")
		eligible := false
		if !exists {
			eligible = true
		} else {
			createdMs, err := strconv.ParseInt(createdRaw, 10, 64)
			if err != nil || createdMs <= cutoffMs || curCount > maxEntries {
				eligible = true
			}
		}
		if !eligible {
			continue
		}
		if score, ok := arrival[id]; ok {
			seq := int64(score)
			if seq > maxReapedSeq {
				maxReapedSeq = seq
			}
		}
		if maxReapedID == "" || id > maxReapedID {
			maxReapedID = id
		}
		delete(f.db, keys[bk])
		delete(f.db, keys[bk+1])
		if _, had := idx[id]; had {
			delete(idx, id)
			if curCount > 0 {
				curCount--
			}
		}
		delete(arrival, id)
		if keys[bk+2] != base+":idx:type:none" {
			delete(f.zset(keys[bk+2]), id)
		}
		if keys[bk+3] != base+":idx:job:none" {
			delete(f.zset(keys[bk+3]), id)
		}
		reaped++
	}
	if reaped > 0 {
		meta := f.hash(keys[2])
		if maxReapedSeq > 0 {
			prevSeq, _ := strconv.ParseInt(meta["retention_floor_seq"], 10, 64)
			if maxReapedSeq > prevSeq {
				meta["retention_floor_seq"] = strconv.FormatInt(maxReapedSeq, 10)
			}
		}
		if maxReapedID != "" {
			prevID := meta["retention_floor_id"]
			if prevID == "" || maxReapedID > prevID {
				meta["retention_floor_id"] = maxReapedID
			}
		}
		meta["retention_pruned_ms"] = strconv.FormatInt(nowMs, 10)
	}
	return reaped, nil
}

func mirrorControlDecisionTraceReap(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(args) < 5 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	count := len(args) - 4
	if len(keys) != 1+count*2 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	nowMs, err := strconv.ParseInt(args[0], 10, 64)
	if err != nil {
		return nil, errReply("ERR_BAD_INPUT")
	}
	maxAgeMs, err := strconv.ParseInt(args[1], 10, 64)
	if err != nil || maxAgeMs < 1 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	maxEntries, err := strconv.ParseInt(args[2], 10, 64)
	if err != nil || maxEntries < 1 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	minRetentionMs, err := strconv.ParseInt(args[3], 10, 64)
	if err != nil || minRetentionMs < 1 || minRetentionMs > maxAgeMs {
		return nil, errReply("ERR_BAD_INPUT")
	}
	base, ok := poolShapeBase(keys[0], ":idx")
	if !ok {
		return nil, errReply("ERR_BAD_INPUT")
	}
	for i := range count {
		id := args[i+4]
		bk := 1 + i*2
		if id == "" || keys[bk] != base+":ent:"+id || keys[bk+1] != base+":life:"+id {
			return nil, errReply("ERR_BAD_INPUT")
		}
	}
	cutoffMs := nowMs - maxAgeMs
	minCutoffMs := nowMs - minRetentionMs
	idx := f.zset(keys[0])
	curCount := int64(len(idx))
	var reaped int64

	for i := range count {
		id := args[i+4]
		bk := 1 + i*2
		createdRaw, exists := fakeGet(f, keys[bk], "created_ms")
		eligible := false
		if !exists {
			eligible = true
		} else {
			tsRaw := createdRaw
			if updatedRaw, ok := fakeGet(f, keys[bk], "updated_ms"); ok && updatedRaw != "" {
				tsRaw = updatedRaw
			}
			tsMs, err := strconv.ParseInt(tsRaw, 10, 64)
			if err != nil {
				eligible = true
			} else if tsMs <= minCutoffMs && (tsMs <= cutoffMs || curCount > maxEntries) {
				eligible = true
			}
		}
		if !eligible {
			continue
		}
		delete(f.db, keys[bk])
		delete(f.db, keys[bk+1])
		if _, had := idx[id]; had {
			delete(idx, id)
			if curCount > 0 {
				curCount--
			}
		}
		reaped++
	}
	return reaped, nil
}

func mirrorDLQEvictExpired(f *fakeServer, hashKey, idxKey, cutoffMember string, limit int) int64 {
	if cutoffMember == "" || limit < 1 {
		return 0
	}
	zs := f.zset(idxKey)
	h := f.hash(hashKey)
	members := make([]string, 0, len(zs))
	for m := range zs {
		if m < cutoffMember {
			members = append(members, m)
		}
	}
	slices.Sort(members)
	if len(members) > limit {
		members = members[:limit]
	}
	for _, m := range members {
		delete(zs, m)
		if _, id, ok := strings.Cut(m, "|"); ok && id != "" {
			delete(h, id)
		}
	}
	return int64(len(members))
}

func mirrorDLQEvictExcess(f *fakeServer, hashKey, idxKey string, maxEntries int64, limit int) int64 {
	if maxEntries <= 0 || limit < 1 {
		return 0
	}
	zs := f.zset(idxKey)
	if int64(len(zs)) <= maxEntries {
		return 0
	}
	excess := int(int64(len(zs)) - maxEntries)
	if excess > limit {
		excess = limit
	}
	members := make([]string, 0, len(zs))
	for m := range zs {
		members = append(members, m)
	}
	slices.Sort(members)
	h := f.hash(hashKey)
	for _, m := range members[:excess] {
		delete(zs, m)
		if _, id, ok := strings.Cut(m, "|"); ok && id != "" {
			delete(h, id)
		}
	}
	return int64(excess)
}

func mirrorControlWebhookDLQReap(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(keys) != 3 || len(args) != 3 || !validDLQKey(keys[0]) || keys[1] != keys[0]+":idx" || keys[2] != keys[0]+":idx:ready" {
		return nil, errReply("ERR_BAD_INPUT")
	}
	maxEntries, err := strconv.ParseInt(args[0], 10, 64)
	if err != nil || maxEntries < 0 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	batchSize, err := strconv.Atoi(args[2])
	if err != nil || batchSize < 1 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	evicted := mirrorDLQEvictExpired(f, keys[0], keys[1], args[1], batchSize)
	remaining := batchSize - int(evicted)
	if maxEntries > 0 && remaining > 0 {
		evicted += mirrorDLQEvictExcess(f, keys[0], keys[1], maxEntries, remaining)
	}
	if evicted > 0 && len(f.hash(keys[0])) == 0 {
		delete(f.db, keys[2])
	}
	return evicted, nil
}
