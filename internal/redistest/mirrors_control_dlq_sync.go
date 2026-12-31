package redistest

import (
	"encoding/json"
	"strconv"
	"strings"
)

func validDLQKey(key string) bool {
	return strings.HasPrefix(key, "{dlq:") && strings.HasSuffix(key, "}") && len(key) > len("{dlq:}")
}

func dlqIndexMemberFromRaw(raw, id string) (string, bool) {
	var entry map[string]any
	if err := json.Unmarshal([]byte(raw), &entry); err != nil {
		return "", false
	}
	ts, _ := entry["FirstFailedAt"].(string)
	if !strings.HasSuffix(ts, "Z") || len(ts) < 20 {
		return "", false
	}
	base, frac, hasDot := strings.Cut(ts[:len(ts)-1], ".")
	if len(base) != 19 {
		return "", false
	}
	if !hasDot {
		frac = ""
	}
	if len(frac) > 9 {
		frac = frac[:9]
	} else if len(frac) < 9 {
		frac += strings.Repeat("0", 9-len(frac))
	}
	return base + "." + frac + "Z|" + id, true
}

func validWebhookDLQPutInput(keys, args []string) bool {
	if len(keys) != 3 || (len(args) != 3 && len(args) != 5) || !validDLQKey(keys[0]) {
		return false
	}
	return keys[1] == keys[0]+":idx" && keys[2] == keys[0]+":idx:ready" &&
		args[0] != "" && args[1] != "" && args[2] != ""
}

func mirrorControlWebhookDLQPut(f *Server, keys, args []string) (any, *ReplyError) {
	if !validWebhookDLQPutInput(keys, args) {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	hasBounds := len(args) == 5
	var maxEntries int64
	var cutoffTS string
	if hasBounds {
		var ok bool
		maxEntries, ok = parseRetentionInt(args[3])
		if !ok || maxEntries < 0 {
			return nil, ErrReply("ERR_BAD_INPUT")
		}
		cutoffTS = args[4]
	}
	wasEmpty := len(f.DB[keys[0]]) == 0
	if prev, ok := fakeGet(f, keys[0], args[0]); ok {
		if prevMember, ok := dlqIndexMemberFromRaw(prev, args[0]); ok && prevMember != args[2] {
			delete(f.ZSet(keys[1]), prevMember)
		}
	}
	f.Hash(keys[0])[args[0]] = args[1]
	f.ZSet(keys[1])[args[2]] = 0
	if wasEmpty {
		f.Hash(keys[2])["v"] = "1"
	}
	if !hasBounds {
		return int64(1), nil
	}
	evicted := evictDLQBounds(f, keys[0], keys[1], keys[2], maxEntries, cutoffTS, 1024, args[2])
	return []any{int64(1), evicted}, nil
}

func mirrorControlWebhookDLQUpdate(f *Server, keys, args []string) (any, *ReplyError) {
	if len(keys) != 1 || len(args) != 4 || !validDLQKey(keys[0]) || args[0] == "" || args[1] == "" {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	status, err := strconv.ParseInt(args[3], 10, 64)
	if err != nil || status < 0 {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	raw, ok := fakeGet(f, keys[0], args[0])
	if !ok {
		return int64(0), nil
	}
	var entry map[string]any
	if unmarshalErr := json.Unmarshal([]byte(raw), &entry); unmarshalErr != nil {
		return int64(0), nil //nolint:nilerr // Lua mirror returns 0 for corrupt DLQ JSON entry
	}
	attempts, _ := entry["Attempts"].(float64)
	entry["Attempts"] = max(attempts, 0) + 1
	entry["LastFailedAt"] = args[1]
	entry["LastError"] = args[2]
	entry["StatusCode"] = status
	updated, err := json.Marshal(entry)
	if err != nil {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	f.Hash(keys[0])[args[0]] = string(updated)
	return int64(1), nil
}

func mirrorControlWebhookDLQDelete(f *Server, keys, args []string) (any, *ReplyError) {
	if len(keys) != 3 || len(args) != 1 || !validDLQKey(keys[0]) ||
		keys[1] != keys[0]+":idx" || keys[2] != keys[0]+":idx:ready" || args[0] == "" {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	h := f.Hash(keys[0])
	var deleted int64
	if prev, ok := h[args[0]]; ok {
		if prevMember, ok := dlqIndexMemberFromRaw(prev, args[0]); ok {
			delete(f.ZSet(keys[1]), prevMember)
		}
		delete(h, args[0])
		deleted = 1
	}
	if len(h) == 0 {
		delete(f.DB, keys[2])
	}
	return deleted, nil
}

func mirrorControlWebhookDLQBackfill(f *Server, keys, args []string) (any, *ReplyError) {
	if len(keys) != 3 || len(args) < 1 || (len(args)-1)%2 != 0 || !validDLQKey(keys[0]) ||
		keys[1] != keys[0]+":idx" || keys[2] != keys[0]+":idx:ready" || (args[0] != "0" && args[0] != "1") {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	var indexed int64
	for i := 1; i < len(args); i += 2 {
		id, member := args[i], args[i+1]
		if id == "" || member == "" {
			return nil, ErrReply("ERR_BAD_INPUT")
		}
		if _, ok := fakeGet(f, keys[0], id); ok {
			f.ZSet(keys[1])[member] = 0
			indexed++
		}
	}
	if args[0] == "1" && len(f.DB[keys[0]]) > 0 {
		f.Hash(keys[2])["v"] = "1"
	}
	return indexed, nil
}

func mirrorControlPoolSyncSys(f *Server, keys, args []string) (any, *ReplyError) {
	if len(keys) != 1 || len(args) < 10 || args[0] == "" ||
		atoi(args[1]) < 1 || atoi(args[2]) < 1 || atoi(args[3]) < 1 || atoi(args[4]) < 1 || atoi(args[5]) < 0 {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	modes, isolations, capabilities, ok := parseSyncSysLists(args[6:])
	if !ok {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	rev := atoi(args[1])
	h := f.Hash(keys[0])
	currentRev := atoi(h["entity_rev"])
	if currentRev > rev || (currentRev == rev && args[0] != "decommissioned") {
		return int64(0), nil
	}
	writeSyncedSysFields(h, args, rev, modes, isolations, capabilities)
	return int64(1), nil
}

func parseSyncSysLists(rest []string) (modes, isolations, capabilities []string, ok bool) {
	idx := 0
	readList := func() ([]string, bool) {
		if idx >= len(rest) {
			return nil, false
		}
		n64 := atoi(rest[idx])
		idx++
		if n64 < 0 || n64 > int64(len(rest)-idx) {
			return nil, false
		}
		n := int(n64)
		out := append([]string{}, rest[idx:idx+n]...)
		idx += n
		return out, true
	}
	if modes, ok = readList(); !ok {
		return nil, nil, nil, false
	}
	if isolations, ok = readList(); !ok {
		return nil, nil, nil, false
	}
	if capabilities, ok = readList(); !ok || idx != len(rest) {
		return nil, nil, nil, false
	}
	return modes, isolations, capabilities, true
}

func writeSyncedSysFields(h map[string]string, args []string, rev int64, modes, isolations, capabilities []string) {
	for field := range h {
		if strings.HasPrefix(field, "hm:") || strings.HasPrefix(field, "iso:") || strings.HasPrefix(field, "cap:") {
			delete(h, field)
		}
	}
	h["status"] = args[0]
	h["entity_rev"] = strconv.FormatInt(rev, 10)
	h["max_concurrency"] = strconv.FormatInt(atoi(args[2]), 10)
	h["capacity_cpu_millis"] = strconv.FormatInt(atoi(args[3]), 10)
	h["capacity_memory_bytes"] = strconv.FormatInt(atoi(args[4]), 10)
	h["capacity_disk_bytes"] = strconv.FormatInt(atoi(args[5]), 10)
	for _, mode := range modes {
		h["hm:"+mode] = "1"
	}
	for _, isolation := range isolations {
		h["iso:"+isolation] = "1"
	}
	for _, capability := range capabilities {
		h["cap:"+capability] = "1"
	}
}

func mirrorControlPoolJobMeta(f *Server, keys, args []string) (any, *ReplyError) {
	if len(keys) < 1 || len(args) < 2 || args[1] == "" {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	h := f.Hash(keys[0])
	h["job_id"] = args[1]
	h["created_ms"] = strconv.FormatInt(atoi(args[0]), 10)
	return int64(1), nil
}

func mirrorControlBudgetSync(f *Server, keys, args []string) (any, *ReplyError) {
	if len(keys) < 1 || len(args) < 2 || atoi(args[0]) < 1 || atoi(args[1]) < 1 {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	rev := atoi(args[1])
	h := f.Hash(keys[0])
	if atoi(h["entity_rev"]) >= rev {
		return int64(0), nil
	}
	h["limit"] = strconv.FormatInt(atoi(args[0]), 10)
	h["entity_rev"] = strconv.FormatInt(rev, 10)
	return int64(1), nil
}

func mirrorControlCredHandlePut(f *Server, keys, args []string) (any, *ReplyError) {
	if len(keys) < 1 || len(args) < 3 {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	handleID, sealed := args[0], args[1]
	ttlMs, err := strconv.ParseInt(args[2], 10, 64)
	if handleID == "" || sealed == "" || err != nil || ttlMs < 1 || ttlMs > 9007199254740991 {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	f.Hash(keys[0])[handleID] = sealed
	if f.PTTL == nil {
		f.PTTL = map[string]int64{}
	}
	if current, ok := f.PTTL[keys[0]]; !ok || current < ttlMs {
		f.PTTL[keys[0]] = ttlMs
	}
	return int64(1), nil
}

func mirrorControlCredHandleDel(f *Server, keys, args []string) (any, *ReplyError) {
	if len(keys) < 1 || len(args) < 1 || args[0] == "" {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	h, ok := f.DB[keys[0]]
	if !ok {
		return int64(0), nil
	}
	if _, exists := h[args[0]]; !exists {
		return int64(0), nil
	}
	delete(h, args[0])
	if len(h) == 0 {
		delete(f.DB, keys[0])
		delete(f.PTTL, keys[0])
	}
	return int64(1), nil
}

type triggerDLQInput struct {
	nowMs     int64
	group     string
	msgID     string
	dlqMaxLen int64
}

func parseTriggerDLQInput(keys, args []string) (triggerDLQInput, *ReplyError) {
	if len(keys) != 2 || len(args) != 9 {
		return triggerDLQInput{}, ErrReply("ERR_BAD_INPUT")
	}
	nowMs, err := strconv.ParseInt(args[0], 10, 64)
	if err != nil || nowMs < 0 {
		return triggerDLQInput{}, ErrReply("ERR_BAD_INPUT")
	}
	group, msgID := args[1], args[2]
	if group == "" || msgID == "" {
		return triggerDLQInput{}, ErrReply("ERR_BAD_INPUT")
	}
	dlqMaxLen, err := strconv.ParseInt(args[3], 10, 64)
	if err != nil || dlqMaxLen < 1 {
		return triggerDLQInput{}, ErrReply("ERR_BAD_INPUT")
	}
	deliveryCount, err := strconv.ParseInt(args[8], 10, 64)
	if err != nil || deliveryCount < 1 {
		return triggerDLQInput{}, ErrReply("ERR_BAD_INPUT")
	}
	base, ok := poolShapeBase(keys[0], ":stream")
	if !ok || keys[1] != base+":trigger_dlq" {
		return triggerDLQInput{}, ErrReply("ERR_BAD_INPUT")
	}
	return triggerDLQInput{nowMs: nowMs, group: group, msgID: msgID, dlqMaxLen: dlqMaxLen}, nil
}

func nextTriggerDLQID(existing []map[string]string, nowMs int64) (string, *ReplyError) {
	lastMs, lastSeq := int64(-1), int64(-1)
	if len(existing) > 0 {
		parts := strings.SplitN(existing[len(existing)-1]["id"], "-", 2)
		if len(parts) != 2 {
			return "", ErrReply("ERR_OUTBOX_INCONSISTENT")
		}
		var err error
		lastMs, err = strconv.ParseInt(parts[0], 10, 64)
		if err != nil {
			return "", ErrReply("ERR_OUTBOX_INCONSISTENT")
		}
		lastSeq, err = strconv.ParseInt(parts[1], 10, 64)
		if err != nil || lastMs < 0 || lastSeq < 0 {
			return "", ErrReply("ERR_OUTBOX_INCONSISTENT")
		}
	}
	if nowMs > lastMs {
		lastMs = nowMs
		lastSeq = 0
	} else {
		lastSeq++
	}
	return strconv.FormatInt(lastMs, 10) + "-" + strconv.FormatInt(lastSeq, 10), nil
}

func mirrorControlEventTriggerDLQ(f *Server, keys, args []string) (any, *ReplyError) {
	in, errReply := parseTriggerDLQInput(keys, args)
	if errReply != nil {
		return nil, errReply
	}
	if _, wrongType := f.DB[keys[1]]; wrongType {
		return nil, ErrReply("WRONGTYPE Operation against a key holding the wrong kind of value")
	}
	ackKey := keys[0] + ":fake_acked:" + in.group
	if f.DB[ackKey] != nil && f.DB[ackKey][in.msgID] == "1" {
		return "", nil
	}
	f.Hash(ackKey)[in.msgID] = "1"
	dlqID, errReply := nextTriggerDLQID(f.Streams[keys[1]], in.nowMs)
	if errReply != nil {
		return nil, errReply
	}
	dlq := append(f.Streams[keys[1]], map[string]string{
		"id":                  dlqID,
		"source_message_id":   in.msgID,
		"group":               in.group,
		"event_id":            args[4],
		"event_type":          args[5],
		"payload":             args[6],
		"reason":              args[7],
		"delivery_count":      args[8],
		"dead_lettered_at_ms": args[0],
	})
	if int64(len(dlq)) > in.dlqMaxLen {
		dlq = dlq[len(dlq)-int(in.dlqMaxLen):]
	}
	f.Streams[keys[1]] = dlq
	return dlqID, nil
}
