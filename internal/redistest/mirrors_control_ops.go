package redistest

import (
	"strconv"
	"strings"
)

func mirrorControlRuleVersionPut(f *Server, keys, args []string) (any, *ReplyError) {
	if len(keys) < 2 || len(args) < 3 {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	nowMs, rev, payload := atoi(args[0]), atoi(args[1]), args[2]
	base, ok := poolShapeBase(keys[1], ":idx")
	if !ok || rev < 1 || payload == "" || keys[0] != base+":v:"+strconv.FormatInt(rev, 10) {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	h := f.Hash(keys[0])
	h["rev"] = strconv.FormatInt(rev, 10)
	h["payload"] = payload
	h["recorded_ms"] = strconv.FormatInt(nowMs, 10)
	f.ZSet(keys[1])[strconv.FormatInt(rev, 10)] = rev
	return int64(1), nil
}

func writeExlLease(f *Server, leaseKey, expKey, key, holderID string, fence, expMs, nowMs int64) {
	h := f.Hash(leaseKey)
	h["key"] = key
	h["state"] = "held"
	h["holder"] = holderID
	h["fence"] = strconv.FormatInt(fence, 10)
	h["last_fence"] = strconv.FormatInt(fence, 10)
	h["exp_ms"] = strconv.FormatInt(expMs, 10)
	h["updated_ms"] = strconv.FormatInt(nowMs, 10)
	f.ZSet(expKey)[key] = expMs
}

func mirrorControlExlAcquire(f *Server, keys, args []string) (any, *ReplyError) {
	if len(keys) < 2 || len(args) < 5 {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	nowMs, expMs := atoi(args[0]), atoi(args[1])
	key, holderID, fence := args[2], args[3], atoi(args[4])
	base, ok := poolShapeBase(keys[1], ":exp")
	if !ok || expMs <= nowMs || key == "" || holderID == "" || fence < 1 || keys[0] != base+":lease:"+key {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	h := f.DB[keys[0]]
	lastFence := atoi(h["last_fence"])
	if h["state"] == "held" && atoi(h["exp_ms"]) > nowMs {
		if h["holder"] == holderID && atoi(h["fence"]) == fence {
			h["exp_ms"] = strconv.FormatInt(expMs, 10)
			h["updated_ms"] = strconv.FormatInt(nowMs, 10)
			f.ZSet(keys[1])[key] = expMs
			return int64(0), nil
		}
		if fence <= lastFence {
			return nil, ErrReply("ERR_FENCE_MISMATCH")
		}
		return nil, ErrReply("ERR_LEASE_HELD")
	}
	if fence <= lastFence {
		return nil, ErrReply("ERR_FENCE_MISMATCH")
	}
	writeExlLease(f, keys[0], keys[1], key, holderID, fence, expMs, nowMs)
	return int64(1), nil
}

func mirrorControlExlAcquireNext(f *Server, keys, args []string) (any, *ReplyError) {
	if len(keys) < 2 || len(args) < 4 {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	nowMs, expMs := atoi(args[0]), atoi(args[1])
	key, holderID := args[2], args[3]
	base, ok := poolShapeBase(keys[1], ":exp")
	if !ok || expMs <= nowMs || key == "" || holderID == "" || keys[0] != base+":lease:"+key {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	h := f.DB[keys[0]]
	lastFence := atoi(h["last_fence"])
	if h["state"] == "held" && atoi(h["exp_ms"]) > nowMs {
		return nil, ErrReply("ERR_LEASE_HELD")
	}
	if lastFence >= 9007199254740991 {
		return nil, ErrReply("ERR_FENCE_MISMATCH")
	}
	fence := lastFence + 1
	writeExlLease(f, keys[0], keys[1], key, holderID, fence, expMs, nowMs)
	return fence, nil
}

func validateHeldExl(h map[string]string, holderID string, fence, nowMs int64) (int64, *ReplyError) {
	if h["state"] != "held" {
		return 0, ErrReply("ERR_NO_LEASE")
	}
	if atoi(h["fence"]) != fence {
		return 0, ErrReply("ERR_FENCE_MISMATCH")
	}
	if h["holder"] != holderID {
		return 0, ErrReply("ERR_NOT_HOLDER")
	}
	curExp := atoi(h["exp_ms"])
	if nowMs >= curExp {
		return 0, ErrReply("ERR_LEASE_EXPIRED")
	}
	return curExp, nil
}

func mirrorControlExlRenew(f *Server, keys, args []string) (any, *ReplyError) {
	if len(keys) < 2 || len(args) < 5 {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	nowMs, expMs := atoi(args[0]), atoi(args[1])
	key, holderID, fence := args[2], args[3], atoi(args[4])
	base, ok := poolShapeBase(keys[1], ":exp")
	if !ok || expMs <= nowMs || key == "" || holderID == "" || fence < 1 || keys[0] != base+":lease:"+key {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	h := f.DB[keys[0]]
	curExp, rerr := validateHeldExl(h, holderID, fence, nowMs)
	if rerr != nil {
		return nil, rerr
	}
	if expMs <= curExp {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	h["exp_ms"] = strconv.FormatInt(expMs, 10)
	h["updated_ms"] = strconv.FormatInt(nowMs, 10)
	f.ZSet(keys[1])[key] = expMs
	return int64(1), nil
}

func mirrorControlExlVerify(f *Server, keys, args []string) (any, *ReplyError) {
	if len(keys) < 1 || len(args) < 4 {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	nowMs, key, holderID, fence := atoi(args[0]), args[1], args[2], atoi(args[3])
	base, ok := poolShapeBase(keys[0], ":lease:"+key)
	if !ok || base == "" || key == "" || holderID == "" || fence < 1 {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	h := f.DB[keys[0]]
	if _, rerr := validateHeldExl(h, holderID, fence, nowMs); rerr != nil {
		return nil, rerr
	}
	return int64(1), nil
}

func mirrorControlExlRelease(f *Server, keys, args []string) (any, *ReplyError) {
	if len(keys) < 2 || len(args) < 4 {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	nowMs, key, holderID, fence := atoi(args[0]), args[1], args[2], atoi(args[3])
	base, ok := poolShapeBase(keys[1], ":exp")
	if !ok || key == "" || holderID == "" || fence < 1 || keys[0] != base+":lease:"+key {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	h := f.DB[keys[0]]
	if _, rerr := validateHeldExl(h, holderID, fence, nowMs); rerr != nil {
		return nil, rerr
	}
	h["state"] = "released"
	h["updated_ms"] = strconv.FormatInt(nowMs, 10)
	delete(h, "holder")
	delete(h, "exp_ms")
	delete(f.ZSets[keys[1]], key)
	return int64(1), nil
}

func mirrorControlExlReap(f *Server, keys, args []string) (any, *ReplyError) {
	n := len(keys) - 1
	base, ok := poolShapeBase(keys[0], ":exp")
	if !ok || n < 0 || len(args) != n+1 {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	nowMs := atoi(args[0])
	for i := 1; i <= n; i++ {
		if !validID(args[i]) || keys[i] != base+":lease:"+args[i] {
			return nil, ErrReply("ERR_BAD_INPUT")
		}
	}
	var reaped int64
	for i := 1; i <= n; i++ {
		k := args[i]
		exp, exists := f.ZSets[keys[0]][k]
		if !exists || exp > nowMs {
			continue
		}
		h := f.DB[keys[i]]
		if h["state"] == "held" && atoi(h["exp_ms"]) <= nowMs {
			h["state"] = "expired"
			h["updated_ms"] = strconv.FormatInt(nowMs, 10)
			delete(h, "holder")
			delete(h, "exp_ms")
			reaped++
		}
		delete(f.ZSets[keys[0]], k)
	}
	return reaped, nil
}

func mirrorControlIdemBegin(f *Server, keys, args []string) (any, *ReplyError) {
	if len(keys) < 1 || len(args) < 5 {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	nowMs, ttlMs := atoi(args[0]), atoi(args[1])
	reqHash, resourceID, poolID := args[2], args[3], args[4]
	newExpMs, expOK := safeAddExpiry(nowMs, ttlMs)
	if !expOK || reqHash == "" {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	if res, rerr, handled := checkExistingIdem(f.DB[keys[0]], nowMs, newExpMs, reqHash); handled {
		return res, rerr
	}
	h := f.Hash(keys[0])
	h["state"] = "IN_PROGRESS"
	h["req_hash"] = reqHash
	h["resource_id"] = resourceID
	h["pool_id"] = poolID
	h["exp_ms"] = strconv.FormatInt(newExpMs, 10)
	delete(h, "status")
	delete(h, "etag")
	delete(h, "body")
	return []any{"STARTED", resourceID, poolID}, nil
}

func checkExistingIdem(cur map[string]string, nowMs, newExpMs int64, reqHash string) (any, *ReplyError, bool) {
	state, prevHash, expMs := cur["state"], cur["req_hash"], atoi(cur["exp_ms"])
	if state == "DONE" && expMs > nowMs {
		if prevHash != reqHash {
			return nil, ErrReply("ERR_IDEM_MISMATCH"), true
		}
		return []any{"REPLAY", cur["status"], cur["etag"], cur["body"]}, nil, true
	}
	if state == "IN_PROGRESS" && expMs > nowMs {
		if prevHash != reqHash {
			return nil, ErrReply("ERR_IDEM_MISMATCH"), true
		}
		return nil, ErrReply("ERR_IDEM_INFLIGHT"), true
	}
	if state == "IN_PROGRESS" && expMs <= nowMs && prevHash == reqHash && cur["resource_id"] != "" {
		cur["exp_ms"] = strconv.FormatInt(newExpMs, 10)
		return []any{"RECOVER", cur["resource_id"], cur["pool_id"]}, nil, true
	}
	return nil, nil, false
}

func mirrorControlIdemCommit(f *Server, keys, args []string) (any, *ReplyError) {
	if len(keys) < 1 || len(args) < 6 {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	nowMs, ttlMs := atoi(args[0]), atoi(args[1])
	reqHash, status, etag, body := args[2], args[3], args[4], args[5]
	newExpMs, expOK := safeAddExpiry(nowMs, ttlMs)
	if !expOK || reqHash == "" || status == "" {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	if prevHash, ok := fakeGet(f, keys[0], "req_hash"); ok && prevHash != reqHash {
		return nil, ErrReply("ERR_IDEM_MISMATCH")
	}
	h := f.Hash(keys[0])
	h["state"] = "DONE"
	h["req_hash"] = reqHash
	h["status"] = status
	h["etag"] = etag
	h["body"] = body
	h["exp_ms"] = strconv.FormatInt(newExpMs, 10)
	return int64(1), nil
}

func mirrorControlIdemAbort(f *Server, keys, args []string) (any, *ReplyError) {
	if len(keys) < 1 || len(args) < 1 || args[0] == "" {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	h := f.DB[keys[0]]
	if h["state"] == "IN_PROGRESS" && h["req_hash"] == args[0] {
		delete(f.DB, keys[0])
		return int64(1), nil
	}
	return int64(0), nil
}

func mirrorControlOutboxAppend(f *Server, keys, args []string) (any, *ReplyError) {
	if len(keys) < 2 || len(args) < 2 {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	id, payload := args[0], args[1]
	base, ok := poolShapeBase(keys[1], ":pending")
	if !ok || id == "" || payload == "" || keys[0] != base+":items" {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	f.Hash(keys[0])[id] = payload
	f.ZSet(keys[1])[id] = 0
	return int64(1), nil
}

func mirrorControlOutboxAck(f *Server, keys, args []string) (any, *ReplyError) {
	if len(keys) < 2 || len(args) < 1 {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	base, ok := poolShapeBase(keys[1], ":pending")
	if !ok || keys[0] != base+":items" {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	var acked int64
	for _, id := range args {
		if id == "" {
			return nil, ErrReply("ERR_BAD_INPUT")
		}
		if _, exists := f.ZSets[keys[1]][id]; exists {
			delete(f.ZSets[keys[1]], id)
			acked++
		}
		delete(f.DB[keys[0]], id)
	}
	return acked, nil
}

type bridgeEvent struct {
	id, eventType, payload string
}

func mirrorControlOutboxBridge(f *Server, keys, args []string) (any, *ReplyError) {
	nowMs, streamMaxLen, count, rerr := parseOutboxBridgeInput(keys, args)
	if rerr != nil {
		return nil, rerr
	}
	events, rerr := collectBridgeEvents(f, keys, args, count)
	if rerr != nil {
		return nil, rerr
	}
	if len(events) == 0 {
		return int64(0), nil
	}
	lastMs, lastSeq, rerr := parseOutboxLastID(f.Hash(keys[3])["last_id"])
	if rerr != nil {
		return nil, rerr
	}
	return commitBridgeEvents(f, keys, events, nowMs, streamMaxLen, lastMs, lastSeq), nil
}

func parseOutboxBridgeInput(keys, args []string) (nowMs, streamMaxLen int64, count int, rerr *ReplyError) {
	if len(keys) != 4 || len(args) < 3 {
		return 0, 0, 0, ErrReply("ERR_BAD_INPUT")
	}
	var err1, err2, err3 error
	nowMs, err1 = strconv.ParseInt(args[0], 10, 64)
	streamMaxLen, err2 = strconv.ParseInt(args[1], 10, 64)
	count64, err3 := strconv.ParseInt(args[2], 10, 64)
	base, ok := poolShapeBase(keys[3], ":stream_meta")
	if err1 != nil || nowMs < 0 || err2 != nil || streamMaxLen < 1 ||
		err3 != nil || count64 < 1 || count64 > int64((len(args)-3)/2) || len(args) != 3+int(count64)*2 ||
		!ok || keys[0] != base+":items" || keys[1] != base+":pending" || keys[2] != base+":stream" {
		return 0, 0, 0, ErrReply("ERR_BAD_INPUT")
	}
	return nowMs, streamMaxLen, int(count64), nil
}

func collectBridgeEvents(f *Server, keys, args []string, count int) ([]bridgeEvent, *ReplyError) {
	events := make([]bridgeEvent, 0, count)
	for i := range count {
		id, eventType := args[3+i*2], args[4+i*2]
		if id == "" || eventType == "" {
			return nil, ErrReply("ERR_BAD_INPUT")
		}
		stored, storedOK := fakeGet(f, keys[0], id)
		_, pendingOK := f.ZSets[keys[1]][id]
		switch {
		case storedOK && pendingOK:
			events = append(events, bridgeEvent{id: id, eventType: eventType, payload: stored})
		case !storedOK && !pendingOK:
		default:
			return nil, ErrReply("ERR_OUTBOX_INCONSISTENT")
		}
	}
	return events, nil
}

func parseOutboxLastID(lastID string) (int64, int64, *ReplyError) {
	if lastID == "" {
		return -1, -1, nil
	}
	msPart, seqPart, ok := strings.Cut(lastID, "-")
	if !ok {
		return 0, 0, ErrReply("ERR_OUTBOX_INCONSISTENT")
	}
	lastMs, err1 := strconv.ParseInt(msPart, 10, 64)
	lastSeq, err2 := strconv.ParseInt(seqPart, 10, 64)
	if err1 != nil || err2 != nil || lastMs < 0 || lastSeq < 0 {
		return 0, 0, ErrReply("ERR_OUTBOX_INCONSISTENT")
	}
	return lastMs, lastSeq, nil
}

func commitBridgeEvents(f *Server, keys []string, events []bridgeEvent, nowMs, streamMaxLen, lastMs, lastSeq int64) int64 {
	var bridged int64
	for _, event := range events {
		if nowMs > lastMs {
			lastMs = nowMs
			lastSeq = 0
		} else {
			lastSeq++
		}
		streamID := strconv.FormatInt(lastMs, 10) + "-" + strconv.FormatInt(lastSeq, 10)
		stream := append(f.Streams[keys[2]], map[string]string{
			"id":         streamID,
			"event_id":   event.id,
			"event_type": event.eventType,
			"payload":    event.payload,
		})
		if int64(len(stream)) > streamMaxLen {
			stream = stream[len(stream)-int(streamMaxLen):]
		}
		f.Streams[keys[2]] = stream
		f.Hash(keys[3])["last_id"] = streamID
		delete(f.ZSets[keys[1]], event.id)
		delete(f.DB[keys[0]], event.id)
		bridged++
	}
	return bridged
}
