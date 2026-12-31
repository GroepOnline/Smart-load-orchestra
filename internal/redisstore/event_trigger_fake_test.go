package redisstore

import (
	"encoding/json"
	"strconv"
	"strings"
)

func init() {
	controlScriptImpls["control_event_trigger_create_lifecycle"] = mirrorControlEventTriggerCreateLifecycle
	controlScriptImpls["control_event_trigger_save"] = mirrorControlEventTriggerSave
	controlScriptImpls["control_event_trigger_save_journal"] = mirrorControlEventTriggerSaveJournal
	controlScriptImpls["control_event_trigger_remove"] = mirrorControlEventTriggerRemove
	controlScriptImpls["control_event_trigger_remove_journal"] = mirrorControlEventTriggerRemoveJournal
	controlScriptImpls["control_event_trigger_enabled_index_prune"] = mirrorControlEventTriggerEnabledIndexPrune
	controlScriptImpls["control_event_trigger_index_backfill_entry"] = mirrorControlEventTriggerIndexBackfillEntry
	controlScriptImpls["control_event_trigger_index_backfill_complete"] = mirrorControlEventTriggerIndexBackfillComplete
	controlScriptImpls["control_event_trigger_dlq"] = mirrorControlEventTriggerDLQ
}

func fakeValidEventTriggerEnabledOrNone(key, prefix string) bool {
	if key == prefix+"none" {
		return true
	}
	if !strings.HasPrefix(key, prefix) {
		return false
	}
	return validLowerHexSHA256(strings.TrimPrefix(key, prefix))
}

func mirrorControlEventTriggerCreateLifecycle(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(keys) != 4 || len(args) != 4 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	id, payload, isEnabled := args[1], args[2], args[3]
	if id == "" || payload == "" || (isEnabled != "0" && isEnabled != "1") {
		return nil, errReply("ERR_BAD_INPUT")
	}
	base, ok := poolShapeBase(keys[1], ":idx")
	enabledPrefix := base + ":idx:enabled:"
	if !ok || keys[0] != base+":ent:"+id || keys[2] != base+":life:"+id ||
		!fakeValidEventTriggerEnabledOrNone(keys[3], enabledPrefix) {
		return nil, errReply("ERR_BAD_INPUT")
	}
	if _, exists := f.db[keys[0]]; exists {
		return nil, errReply("ERR_ALREADY_EXISTS")
	}
	res, rerr := mirrorControlEntityCreateLifecycle(f, keys[:3], args[:3])
	if rerr != nil {
		return nil, rerr
	}
	if isEnabled == "1" && keys[3] != enabledPrefix+"none" {
		f.zset(keys[3])[id] = 0
	}
	return res, nil
}

func mirrorControlEventTriggerSave(f *fakeServer, keys, args []string) (any, *replyError) {
	return mirrorEventTriggerSaveCommon(f, keys, args, 2, 4, mirrorControlEntitySave)
}

func mirrorControlEventTriggerSaveJournal(f *fakeServer, keys, args []string) (any, *replyError) {
	return mirrorEventTriggerSaveCommon(f, keys, args, 6, 8, mirrorControlEntitySaveJournal)
}

func mirrorEventTriggerSaveCommon(
	f *fakeServer,
	keys, args []string,
	baseKeyCount, baseArgCount int,
	saveFn func(*fakeServer, []string, []string) (any, *replyError),
) (any, *replyError) {
	if len(keys) != baseKeyCount+2 || len(args) != baseArgCount+1 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	id := args[1]
	isEnabled := args[baseArgCount]
	if id == "" || (isEnabled != "0" && isEnabled != "1") {
		return nil, errReply("ERR_BAD_INPUT")
	}
	base, ok := poolShapeBase(keys[1], ":idx")
	enabledPrefix := base + ":idx:enabled:"
	oldKey := keys[baseKeyCount]
	newKey := keys[baseKeyCount+1]
	if !ok || !fakeValidEventTriggerEnabledOrNone(oldKey, enabledPrefix) ||
		!fakeValidEventTriggerEnabledOrNone(newKey, enabledPrefix) {
		return nil, errReply("ERR_BAD_INPUT")
	}
	res, rerr := saveFn(f, keys[:baseKeyCount], args[:baseArgCount])
	if rerr != nil {
		return nil, rerr
	}
	noneKey := enabledPrefix + "none"
	if oldKey != noneKey && oldKey != newKey {
		delete(f.zset(oldKey), id)
	}
	if newKey != noneKey {
		if isEnabled == "1" {
			f.zset(newKey)[id] = 0
		} else {
			delete(f.zset(newKey), id)
		}
	}
	return res, nil
}

func mirrorControlEventTriggerRemove(f *fakeServer, keys, args []string) (any, *replyError) {
	return mirrorEventTriggerRemoveCommon(f, keys, args, 2, 2, mirrorControlEntityRemove)
}

func mirrorControlEventTriggerRemoveJournal(f *fakeServer, keys, args []string) (any, *replyError) {
	return mirrorEventTriggerRemoveCommon(f, keys, args, 6, 7, mirrorControlEntityRemoveJournal)
}

func mirrorEventTriggerRemoveCommon(
	f *fakeServer,
	keys, args []string,
	baseKeyCount, baseArgCount int,
	removeFn func(*fakeServer, []string, []string) (any, *replyError),
) (any, *replyError) {
	if len(keys) != baseKeyCount+1 || len(args) != baseArgCount {
		return nil, errReply("ERR_BAD_INPUT")
	}
	id := args[0]
	if id == "" {
		return nil, errReply("ERR_BAD_INPUT")
	}
	base, ok := poolShapeBase(keys[1], ":idx")
	enabledPrefix := base + ":idx:enabled:"
	enabledKey := keys[baseKeyCount]
	if !ok || !fakeValidEventTriggerEnabledOrNone(enabledKey, enabledPrefix) {
		return nil, errReply("ERR_BAD_INPUT")
	}
	res, rerr := removeFn(f, keys[:baseKeyCount], args)
	if rerr != nil {
		return nil, rerr
	}
	if enabledKey != enabledPrefix+"none" {
		delete(f.zset(enabledKey), id)
	}
	return res, nil
}

func mirrorControlEventTriggerEnabledIndexPrune(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(keys) < 1 || len(args) != len(keys)+1 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	source, tenantID := args[0], args[1]
	if source == "" || tenantID == "" {
		return nil, errReply("ERR_BAD_INPUT")
	}
	const marker = ":idx:enabled:"
	pos := strings.Index(keys[0], marker)
	if pos <= 0 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	base := keys[0][:pos]
	digest := keys[0][pos+len(marker):]
	if !strings.HasPrefix(base, "{") || !strings.HasSuffix(base, "}") || !validLowerHexSHA256(digest) {
		return nil, errReply("ERR_BAD_INPUT")
	}
	if len(keys) == 1 {
		return int64(0), nil
	}
	for i := 1; i < len(keys); i++ {
		id := args[i+1]
		if id == "" || keys[i] != base+":ent:"+id {
			return nil, errReply("ERR_BAD_INPUT")
		}
	}
	var pruned int64
	zset := f.zset(keys[0])
	for i := 1; i < len(keys); i++ {
		id := args[i+1]
		raw, _ := fakeGet(f, keys[i], "payload")
		stillMember := false
		if raw != "" {
			var doc struct {
				ID          string `json:"id"`
				Enabled     bool   `json:"enabled"`
				EventSource string `json:"event_source"`
				TenantID    string `json:"tenant_id"`
			}
			if err := json.Unmarshal([]byte(raw), &doc); err == nil &&
				doc.ID == id && doc.Enabled &&
				doc.EventSource == source && doc.TenantID == tenantID {
				stillMember = true
			}
		}
		if !stillMember {
			if _, exists := zset[id]; exists {
				delete(zset, id)
				pruned++
			}
		}
	}
	return pruned, nil
}

func mirrorControlEventTriggerIndexBackfillEntry(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(keys) != 2 || len(args) != 3 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	id, expectedSource, expectedTenant := args[0], args[1], args[2]
	if id == "" || expectedSource == "" || expectedTenant == "" {
		return nil, errReply("ERR_BAD_INPUT")
	}
	base, ok := poolShapeBase(keys[0], ":ent:"+id)
	prefix := base + ":idx:enabled:"
	if !ok || !strings.HasPrefix(keys[1], prefix) || !validLowerHexSHA256(strings.TrimPrefix(keys[1], prefix)) {
		return nil, errReply("ERR_BAD_INPUT")
	}
	raw, exists := fakeGet(f, keys[0], "payload")
	if !exists || raw == "" {
		return eventTriggerBackfillUnindexed, nil
	}
	var doc struct {
		ID          string `json:"id"`
		Enabled     bool   `json:"enabled"`
		EventSource string `json:"event_source"`
		TenantID    string `json:"tenant_id"`
	}
	if err := json.Unmarshal([]byte(raw), &doc); err != nil ||
		doc.ID != id || doc.EventSource == "" || doc.TenantID == "" {
		return eventTriggerBackfillSkipped, nil
	}
	if !doc.Enabled {
		return eventTriggerBackfillUnindexed, nil
	}
	if doc.EventSource != expectedSource || doc.TenantID != expectedTenant {
		return eventTriggerBackfillRetry, nil
	}
	f.zset(keys[1])[id] = 0
	return eventTriggerBackfillIndexed, nil
}

func mirrorControlEventTriggerIndexBackfillComplete(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(keys) != 1 || len(args) != 0 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	const suffix = ":idx-enabled-backfill-complete"
	base, ok := poolShapeBase(keys[0], suffix)
	if !ok || base == "" {
		return nil, errReply("ERR_BAD_INPUT")
	}
	f.hash(keys[0])["__str__"] = eventTriggerIndexBackfillMarkerVersion
	return int64(1), nil
}

func mirrorControlEventTriggerDLQ(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(keys) != 2 || len(args) != 9 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	nowMs, err := strconv.ParseInt(args[0], 10, 64)
	if err != nil || nowMs < 0 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	group, msgID := args[1], args[2]
	if group == "" || msgID == "" {
		return nil, errReply("ERR_BAD_INPUT")
	}
	dlqMaxLen, err := strconv.ParseInt(args[3], 10, 64)
	if err != nil || dlqMaxLen < 1 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	deliveryCount, err := strconv.ParseInt(args[8], 10, 64)
	if err != nil || deliveryCount < 1 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	base, ok := poolShapeBase(keys[0], ":stream")
	if !ok || keys[1] != base+":trigger_dlq" {
		return nil, errReply("ERR_BAD_INPUT")
	}
	if _, wrongType := f.db[keys[1]]; wrongType {
		return nil, errReply("WRONGTYPE Operation against a key holding the wrong kind of value")
	}
	ackKey := keys[0] + ":fake_acked:" + group
	if f.db[ackKey] != nil && f.db[ackKey][msgID] == "1" {
		return "", nil
	}
	f.hash(ackKey)[msgID] = "1"
	lastMs, lastSeq := int64(-1), int64(-1)
	if existing := f.streams[keys[1]]; len(existing) > 0 {
		lastID := existing[len(existing)-1]["id"]
		parts := strings.SplitN(lastID, "-", 2)
		if len(parts) != 2 {
			return nil, errReply("ERR_OUTBOX_INCONSISTENT")
		}
		lastMs, err = strconv.ParseInt(parts[0], 10, 64)
		if err != nil {
			return nil, errReply("ERR_OUTBOX_INCONSISTENT")
		}
		lastSeq, err = strconv.ParseInt(parts[1], 10, 64)
		if err != nil || lastMs < 0 || lastSeq < 0 {
			return nil, errReply("ERR_OUTBOX_INCONSISTENT")
		}
	}
	if nowMs > lastMs {
		lastMs = nowMs
		lastSeq = 0
	} else {
		lastSeq++
	}
	dlqID := strconv.FormatInt(lastMs, 10) + "-" + strconv.FormatInt(lastSeq, 10)
	dlq := append(f.streams[keys[1]], map[string]string{
		"id":                  dlqID,
		"source_message_id":   msgID,
		"group":               group,
		"event_id":            args[4],
		"event_type":          args[5],
		"payload":             args[6],
		"reason":              args[7],
		"delivery_count":      args[8],
		"dead_lettered_at_ms": args[0],
	})
	if int64(len(dlq)) > dlqMaxLen {
		dlq = dlq[len(dlq)-int(dlqMaxLen):]
	}
	f.streams[keys[1]] = dlq
	return dlqID, nil
}
