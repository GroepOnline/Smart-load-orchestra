package redistest

import (
	"math"
	"strconv"
	"strings"
)

func safeAddExpiry(nowMs, ttlMs int64) (int64, bool) {
	if ttlMs < 1 || nowMs > math.MaxInt64-ttlMs {
		return 0, false
	}
	return nowMs + ttlMs, true
}

func mirrorControlEntityCreate(f *Server, keys, args []string) (any, *ReplyError) {
	if len(keys) < 2 || len(args) < 3 {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	nowMs := atoi(args[0])
	id, payload := args[1], args[2]
	base, ok := poolShapeBase(keys[1], ":idx")
	if !ok || id == "" || payload == "" || keys[0] != base+":ent:"+id {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	if _, exists := f.DB[keys[0]]; exists {
		return nil, ErrReply("ERR_ALREADY_EXISTS")
	}
	h := f.Hash(keys[0])
	h["id"] = id
	h["rev"] = "1"
	h["payload"] = payload
	h["created_ms"] = strconv.FormatInt(nowMs, 10)
	h["updated_ms"] = strconv.FormatInt(nowMs, 10)
	f.ZSet(keys[1])[id] = 0
	return int64(1), nil
}

func mirrorControlEntityCreateLifecycle(f *Server, keys, args []string) (any, *ReplyError) {
	if len(keys) < 3 || len(args) < 3 {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	id := args[1]
	base, ok := poolShapeBase(keys[1], ":idx")
	if !ok || keys[2] != base+":life:"+id {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	createdIdx := false
	if len(keys) >= 4 {
		if keys[3] == base+":idx:created" {
			createdIdx = true
		} else {
			prefix := base + ":idx:job:"
			if len(keys[3]) <= len(prefix) || keys[3][:len(prefix)] != prefix {
				return nil, ErrReply("ERR_BAD_INPUT")
			}
		}
	}
	res, rerr := mirrorControlEntityCreate(f, keys[:2], args)
	if rerr != nil {
		return nil, rerr
	}
	generation := atoi(f.Hash(keys[2])["value"]) + 1
	f.Hash(keys[2])["value"] = strconv.FormatInt(generation, 10)
	f.Hash(keys[0])["generation"] = strconv.FormatInt(generation, 10)
	if len(keys) >= 4 {
		if createdIdx {
			f.ZSet(keys[3])[id] = atoi(args[0])
		} else {
			f.ZSet(keys[3])[id] = 0
		}
	}
	return res, nil
}

func mirrorControlEntitySave(f *Server, keys, args []string) (any, *ReplyError) {
	if len(keys) < 2 || len(args) < 4 {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	nowMs := atoi(args[0])
	id, ifMatch, payload := args[1], atoi(args[2]), args[3]
	base, ok := poolShapeBase(keys[1], ":idx")
	if !ok || id == "" || ifMatch < 1 || payload == "" || keys[0] != base+":ent:"+id {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	cur, ok := fakeGet(f, keys[0], "rev")
	if !ok {
		return nil, ErrReply("ERR_NOT_FOUND")
	}
	if atoi(cur) != ifMatch {
		return nil, ErrReply("ERR_REVISION_MISMATCH")
	}
	nextRev := ifMatch + 1
	h := f.Hash(keys[0])
	h["rev"] = strconv.FormatInt(nextRev, 10)
	h["payload"] = payload
	h["updated_ms"] = strconv.FormatInt(nowMs, 10)
	f.ZSet(keys[1])[id] = 0
	return nextRev, nil
}

func mirrorControlEntityRemove(f *Server, keys, args []string) (any, *ReplyError) {
	if len(keys) < 2 || len(args) < 2 {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	id, ifMatch := args[0], atoi(args[1])
	base, ok := poolShapeBase(keys[1], ":idx")
	if !ok || id == "" || ifMatch < 1 || keys[0] != base+":ent:"+id {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	if len(keys) >= 3 && keys[2] != base+":idx:created" {
		prefix := base + ":idx:job:"
		if len(keys[2]) <= len(prefix) || keys[2][:len(prefix)] != prefix {
			return nil, ErrReply("ERR_BAD_INPUT")
		}
	}
	cur, ok := fakeGet(f, keys[0], "rev")
	if !ok {
		return nil, ErrReply("ERR_NOT_FOUND")
	}
	if atoi(cur) != ifMatch {
		return nil, ErrReply("ERR_REVISION_MISMATCH")
	}
	delete(f.DB, keys[0])
	delete(f.ZSets[keys[1]], id)
	if len(keys) >= 3 {
		delete(f.ZSets[keys[2]], id)
	}
	return int64(1), nil
}

func validEntityJournalAt(base, mutationID, journal string, nowMs, ttlMs int64, keys []string, at int) bool {
	_, expOK := safeAddExpiry(nowMs, ttlMs)
	return expOK && len(keys) >= at+4 && mutationID != "" && journal != "" &&
		keys[at] == base+":outbox:items" && keys[at+1] == base+":outbox:pending" &&
		keys[at+2] == base+":outbox:expires" && keys[at+3] == base+":outbox:meta"
}

func writeEntityJournalAt(f *Server, base, mutationID, journal string, nowMs, ttlMs int64, keys []string, at int) bool {
	expMs, expOK := safeAddExpiry(nowMs, ttlMs)
	if !expOK || !validEntityJournalAt(base, mutationID, journal, nowMs, ttlMs, keys, at) {
		return false
	}
	seq := atoi(f.Hash(keys[at+3])["seq"]) + 1
	f.Hash(keys[at+3])["seq"] = strconv.FormatInt(seq, 10)
	f.Hash(keys[at])[mutationID] = journal
	f.ZSet(keys[at+1])[mutationID] = seq
	f.ZSet(keys[at+2])[mutationID] = expMs
	return true
}

func writeEntityJournal(f *Server, base, mutationID, journal string, nowMs, ttlMs int64, keys []string) bool {
	return writeEntityJournalAt(f, base, mutationID, journal, nowMs, ttlMs, keys, 2)
}

func entityJournalBase(keys []string) (string, bool) {
	if len(keys) < 3 {
		return "", false
	}
	base, ok := poolShapeBase(keys[0], ":outbox:items")
	if !ok || keys[1] != base+":outbox:pending" || keys[2] != base+":outbox:expires" {
		return "", false
	}
	return base, true
}

func mirrorEntityJournalComplete(f *Server, keys, args []string) (any, *ReplyError) {
	if len(keys) < 3 || len(args) < 1 || args[0] == "" {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	if _, ok := entityJournalBase(keys); !ok {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	if _, ok := f.Hash(keys[0])[args[0]]; !ok {
		return int64(0), nil
	}
	delete(f.ZSet(keys[1]), args[0])
	return int64(1), nil
}

func mirrorEntityJournalQuarantine(f *Server, keys, args []string) (any, *ReplyError) {
	if len(keys) < 4 || len(args) < 2 || args[0] == "" {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	base, ok := entityJournalBase(keys)
	if !ok || keys[3] != base+":outbox:quarantine" {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	if _, ok := f.Hash(keys[0])[args[0]]; !ok {
		return int64(0), nil
	}
	delete(f.ZSet(keys[1]), args[0])
	f.ZSet(keys[3])[args[0]] = atoi(args[1])
	return int64(1), nil
}

func mirrorEntityJournalReap(f *Server, keys, args []string) (any, *ReplyError) {
	if len(keys) < 3 || len(args) < 2 {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	if _, ok := entityJournalBase(keys); !ok {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	now, limit := atoi(args[0]), atoi(args[1])
	if limit < 1 {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	ids := make([]string, 0, limit)
	for id, exp := range f.ZSet(keys[2]) {
		if exp <= now && int64(len(ids)) < limit {
			ids = append(ids, id)
		}
	}
	var reaped int64
	for _, id := range ids {
		if _, pending := f.ZSet(keys[1])[id]; pending {
			continue
		}
		delete(f.Hash(keys[0]), id)
		delete(f.ZSet(keys[1]), id)
		delete(f.ZSet(keys[2]), id)
		reaped++
	}
	return reaped, nil
}

func lifecycleMatches(f *Server, entityKey, expected string) bool {
	if expected == "" {
		return true
	}
	generation, ok := fakeGet(f, entityKey, "generation")
	return ok && generation == expected
}

func mirrorControlEntitySaveJournal(f *Server, keys, args []string) (any, *ReplyError) {
	if len(keys) < 6 || len(args) < 8 {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	base, ok := poolShapeBase(keys[1], ":idx")
	if !ok || !validEntityJournalAt(base, args[4], args[5], atoi(args[0]), atoi(args[6]), keys, 2) {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	if !lifecycleMatches(f, keys[0], args[7]) {
		return nil, ErrReply("ERR_REVISION_MISMATCH")
	}
	res, rerr := mirrorControlEntitySave(f, keys[:2], args[:4])
	if rerr != nil {
		return nil, rerr
	}
	if !writeEntityJournal(f, base, args[4], args[5], atoi(args[0]), atoi(args[6]), keys) {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	return res, nil
}

func mirrorControlEntityRemoveJournal(f *Server, keys, args []string) (any, *ReplyError) {
	if len(keys) < 6 || len(args) < 7 {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	base, ok := poolShapeBase(keys[1], ":idx")
	if !ok || !validEntityJournalAt(base, args[3], args[4], atoi(args[2]), atoi(args[5]), keys, 2) {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	if !lifecycleMatches(f, keys[0], args[6]) {
		return nil, ErrReply("ERR_REVISION_MISMATCH")
	}
	res, rerr := mirrorControlEntityRemove(f, keys[:2], args[:2])
	if rerr != nil {
		return nil, rerr
	}
	if !writeEntityJournal(f, base, args[3], args[4], atoi(args[2]), atoi(args[5]), keys) {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	return res, nil
}

func validNonEmptyPrefix(key, prefix string) bool {
	return strings.HasPrefix(key, prefix) && len(key) > len(prefix)
}

func mirrorControlEventCreateLifecycle(f *Server, keys, args []string) (any, *ReplyError) {
	if len(keys) != 7 || len(args) != 3 {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	id := args[1]
	base, ok := poolShapeBase(keys[1], ":idx")
	if !ok || keys[2] != base+":life:"+id ||
		!validNonEmptyPrefix(keys[3], base+":idx:type:") ||
		!validNonEmptyPrefix(keys[4], base+":idx:job:") ||
		keys[5] != base+":idx:arrival" || keys[6] != base+":arrival:meta" {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	res, rerr := mirrorControlEntityCreateLifecycle(f, keys[:3], args)
	if rerr != nil {
		return nil, rerr
	}
	if keys[3] != base+":idx:type:none" {
		f.ZSet(keys[3])[id] = 0
	}
	if keys[4] != base+":idx:job:none" {
		f.ZSet(keys[4])[id] = 0
	}
	seq := atoi(f.Hash(keys[6])["seq"]) + 1
	f.Hash(keys[6])["seq"] = strconv.FormatInt(seq, 10)
	f.ZSet(keys[5])[id] = seq
	return res, nil
}

func mirrorControlEventSaveWith(f *Server, keys, args []string, idxOffset, wantArgs int, saveEntity scriptImpl) (any, *ReplyError) {
	if len(keys) != idxOffset+4 || len(args) != wantArgs {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	id := args[1]
	base, ok := poolShapeBase(keys[1], ":idx")
	oldType, oldJob, newType, newJob := keys[idxOffset], keys[idxOffset+1], keys[idxOffset+2], keys[idxOffset+3]
	if !ok || id == "" ||
		!validNonEmptyPrefix(oldType, base+":idx:type:") || !validNonEmptyPrefix(oldJob, base+":idx:job:") ||
		!validNonEmptyPrefix(newType, base+":idx:type:") || !validNonEmptyPrefix(newJob, base+":idx:job:") {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	res, rerr := saveEntity(f, keys[:idxOffset], args)
	if rerr != nil {
		return nil, rerr
	}
	swapZSetIndex(f, oldType, newType, base+":idx:type:none", id)
	swapZSetIndex(f, oldJob, newJob, base+":idx:job:none", id)
	return res, nil
}

func swapZSetIndex(f *Server, oldKey, newKey, noneKey, id string) {
	if oldKey != noneKey && oldKey != newKey {
		delete(f.ZSet(oldKey), id)
	}
	if newKey != noneKey {
		f.ZSet(newKey)[id] = 0
	}
}

func mirrorControlEventRemoveWith(f *Server, keys, args []string, idxOffset, wantArgs int, removeEntity scriptImpl) (any, *ReplyError) {
	if len(keys) != idxOffset+3 || len(args) != wantArgs {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	id := args[0]
	base, ok := poolShapeBase(keys[1], ":idx")
	typeKey, jobKey, arrivalKey := keys[idxOffset], keys[idxOffset+1], keys[idxOffset+2]
	if !ok || id == "" || !validNonEmptyPrefix(typeKey, base+":idx:type:") ||
		!validNonEmptyPrefix(jobKey, base+":idx:job:") || arrivalKey != base+":idx:arrival" {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	res, rerr := removeEntity(f, keys[:idxOffset], args)
	if rerr != nil {
		return nil, rerr
	}
	if typeKey != base+":idx:type:none" {
		delete(f.ZSet(typeKey), id)
	}
	if jobKey != base+":idx:job:none" {
		delete(f.ZSet(jobKey), id)
	}
	delete(f.ZSet(arrivalKey), id)
	return res, nil
}

func mirrorControlEventSave(f *Server, keys, args []string) (any, *ReplyError) {
	return mirrorControlEventSaveWith(f, keys, args, 2, 4, mirrorControlEntitySave)
}

func mirrorControlEventRemove(f *Server, keys, args []string) (any, *ReplyError) {
	return mirrorControlEventRemoveWith(f, keys, args, 2, 2, mirrorControlEntityRemove)
}

func mirrorControlEventSaveJournal(f *Server, keys, args []string) (any, *ReplyError) {
	return mirrorControlEventSaveWith(f, keys, args, 6, 8, mirrorControlEntitySaveJournal)
}

func mirrorControlEventRemoveJournal(f *Server, keys, args []string) (any, *ReplyError) {
	return mirrorControlEventRemoveWith(f, keys, args, 6, 7, mirrorControlEntityRemoveJournal)
}

func mirrorControlEventIndexBackfillEntry(f *Server, keys, args []string) (any, *ReplyError) {
	if len(keys) != 3 || len(args) != 1 || args[0] == "" {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	id := args[0]
	base, ok := poolShapeBase(keys[0], ":ent:"+id)
	if !ok || !validNonEmptyPrefix(keys[1], base+":idx:type:") || !validNonEmptyPrefix(keys[2], base+":idx:job:") {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	if _, exists := f.DB[keys[0]]; !exists {
		return []any{int64(0), int64(0)}, nil
	}
	var typeIndexed, jobIndexed int64
	if keys[1] != base+":idx:type:none" {
		f.ZSet(keys[1])[id] = 0
		typeIndexed = 1
	}
	if keys[2] != base+":idx:job:none" {
		f.ZSet(keys[2])[id] = 0
		jobIndexed = 1
	}
	return []any{typeIndexed, jobIndexed}, nil
}

func mirrorBackfillMarker(f *Server, keys, args []string, suffix, version string) (any, *ReplyError) {
	if len(keys) != 1 || len(args) != 0 {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	if !strings.HasSuffix(keys[0], suffix) {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	base := strings.TrimSuffix(keys[0], suffix)
	if !strings.HasPrefix(base, "{") || !strings.HasSuffix(base, "}") || len(base) < 3 {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	f.Hash(keys[0])["__str__"] = version
	return int64(1), nil
}

func mirrorControlEventIndexBackfillComplete(f *Server, keys, args []string) (any, *ReplyError) {
	return mirrorBackfillMarker(f, keys, args, ":idx-backfill-complete", "1")
}

func mirrorControlEventArrivalBackfillEntry(f *Server, keys, args []string) (any, *ReplyError) {
	if len(keys) != 3 || len(args) != 1 || args[0] == "" {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	id := args[0]
	base, ok := poolShapeBase(keys[0], ":ent:"+id)
	if !ok || keys[1] != base+":idx:arrival" || keys[2] != base+":arrival:meta" {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	if _, exists := f.DB[keys[0]]; !exists {
		return int64(0), nil
	}
	if _, exists := f.ZSet(keys[1])[id]; exists {
		return int64(0), nil
	}
	seq := atoi(f.Hash(keys[2])["seq"]) + 1
	f.Hash(keys[2])["seq"] = strconv.FormatInt(seq, 10)
	f.ZSet(keys[1])[id] = seq
	return int64(1), nil
}

func mirrorControlEventArrivalBackfillComplete(f *Server, keys, args []string) (any, *ReplyError) {
	return mirrorBackfillMarker(f, keys, args, ":idx-arrival-backfill-complete", "1")
}

func mirrorControlTenantQuotaIndexBackfillComplete(f *Server, keys, args []string) (any, *ReplyError) {
	return mirrorBackfillMarker(f, keys, args, ":idx-tenant-backfill-complete", "1")
}
