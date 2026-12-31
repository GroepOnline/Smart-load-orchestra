package redistest

import (
	"encoding/json"
	"strings"
)

const (
	eventTriggerBackfillUnindexed          int64 = 0
	eventTriggerBackfillIndexed            int64 = 1
	eventTriggerBackfillRetry              int64 = 2
	eventTriggerBackfillSkipped            int64 = 3
	eventTriggerIndexBackfillMarkerVersion       = "1"
)

func extractApprovalConsumedToken(raw string) string {
	if raw == "" {
		return ""
	}
	var doc struct {
		Consumption *struct {
			Token string `json:"token"`
		} `json:"consumption"`
	}
	if err := json.Unmarshal([]byte(raw), &doc); err != nil || doc.Consumption == nil {
		return ""
	}
	return doc.Consumption.Token
}

func checkApprovalConsumedTokenOwner(f *Server, consumedKey, id, consumedToken string) *ReplyError {
	if consumedToken == "" {
		return nil
	}
	if owner, ok := fakeGet(f, consumedKey, consumedToken); ok && owner != id {
		return ErrReply("ERR_ALREADY_EXISTS")
	}
	return nil
}

func approvalSavePreconditionsMatch(f *Server, entKey string, args []string, baseArgCount int) bool {
	cur, exists := fakeGet(f, entKey, "rev")
	if !exists || atoi(cur) != atoi(args[2]) {
		return false
	}
	if baseArgCount == 8 && args[7] != "" {
		gen, ok := fakeGet(f, entKey, "generation")
		return ok && gen == args[7]
	}
	return true
}

func validApprovalCreateKeys(keys []string, id, payload, isActive string) (string, bool) {
	base, ok := poolShapeBase(keys[1], ":idx")
	activePrefix := base + ":idx:active:"
	if !ok || id == "" || payload == "" || (isActive != "0" && isActive != "1") {
		return "", false
	}
	if keys[0] != base+":ent:"+id || keys[2] != base+":life:"+id ||
		!validSHA256OrNoneKey(activePrefix, keys[3]) || keys[4] != base+":idx:consumed" {
		return "", false
	}
	return activePrefix, true
}

func mirrorControlApprovalCreateLifecycle(f *Server, keys, args []string) (any, *ReplyError) {
	if len(keys) != 5 || len(args) != 5 {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	id, payload, isActive, consumedToken := args[1], args[2], args[3], args[4]
	activePrefix, ok := validApprovalCreateKeys(keys, id, payload, isActive)
	if !ok {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	if _, exists := f.DB[keys[0]]; exists {
		return nil, ErrReply("ERR_ALREADY_EXISTS")
	}
	if rerr := checkApprovalConsumedTokenOwner(f, keys[4], id, consumedToken); rerr != nil {
		return nil, rerr
	}
	res, rerr := mirrorControlEntityCreateLifecycle(f, keys[:3], args[:3])
	if rerr != nil {
		return nil, rerr
	}
	if isActive == "1" && keys[3] != activePrefix+"none" {
		f.ZSet(keys[3])[id] = 0
	}
	if consumedToken != "" {
		f.Hash(keys[4])[consumedToken] = id
	}
	return res, nil
}

func mirrorControlApprovalSave(f *Server, keys, args []string) (any, *ReplyError) {
	return mirrorApprovalSaveCommon(f, keys, args, 2, 4, mirrorControlEntitySave)
}

func mirrorControlApprovalSaveJournal(f *Server, keys, args []string) (any, *ReplyError) {
	return mirrorApprovalSaveCommon(f, keys, args, 6, 8, mirrorControlEntitySaveJournal)
}

func mirrorApprovalSaveCommon(f *Server, keys, args []string, baseKeyCount, baseArgCount int, saveFn scriptImpl) (any, *ReplyError) {
	if len(keys) != baseKeyCount+3 || len(args) != baseArgCount+2 {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	id, isActive, consumedToken := args[1], args[baseArgCount], args[baseArgCount+1]
	base, ok := poolShapeBase(keys[1], ":idx")
	activePrefix := base + ":idx:active:"
	oldActiveKey, newActiveKey, consumedKey := keys[baseKeyCount], keys[baseKeyCount+1], keys[baseKeyCount+2]
	if !ok || (isActive != "0" && isActive != "1") || keys[0] != base+":ent:"+id ||
		!validSHA256OrNoneKey(activePrefix, oldActiveKey) || !validSHA256OrNoneKey(activePrefix, newActiveKey) ||
		consumedKey != base+":idx:consumed" {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	if approvalSavePreconditionsMatch(f, keys[0], args, baseArgCount) {
		if rerr := checkApprovalConsumedTokenOwner(f, consumedKey, id, consumedToken); rerr != nil {
			return nil, rerr
		}
	}
	oldPayload, _ := fakeGet(f, keys[0], "payload")
	oldToken := extractApprovalConsumedToken(oldPayload)
	res, rerr := saveFn(f, keys[:baseKeyCount], args[:baseArgCount])
	if rerr != nil {
		return nil, rerr
	}
	updateApprovalSecondaryIndexes(f, id, activePrefix, oldActiveKey, newActiveKey, consumedKey, isActive, oldToken, consumedToken)
	return res, nil
}

func updateApprovalSecondaryIndexes(f *Server, id, activePrefix, oldActiveKey, newActiveKey, consumedKey, isActive, oldToken, consumedToken string) {
	activeNone := activePrefix + "none"
	if oldActiveKey != activeNone && oldActiveKey != newActiveKey {
		delete(f.ZSet(oldActiveKey), id)
	}
	if newActiveKey != activeNone {
		if isActive == "1" {
			f.ZSet(newActiveKey)[id] = 0
		} else {
			delete(f.ZSet(newActiveKey), id)
		}
	}
	if oldToken != "" && oldToken != consumedToken && f.Hash(consumedKey)[oldToken] == id {
		delete(f.Hash(consumedKey), oldToken)
	}
	if consumedToken != "" {
		f.Hash(consumedKey)[consumedToken] = id
	}
}

func mirrorControlApprovalRemove(f *Server, keys, args []string) (any, *ReplyError) {
	return mirrorApprovalRemoveCommon(f, keys, args, 2, 2, mirrorControlEntityRemove)
}

func mirrorControlApprovalRemoveJournal(f *Server, keys, args []string) (any, *ReplyError) {
	return mirrorApprovalRemoveCommon(f, keys, args, 6, 7, mirrorControlEntityRemoveJournal)
}

func mirrorApprovalRemoveCommon(f *Server, keys, args []string, baseKeyCount, baseArgCount int, removeFn scriptImpl) (any, *ReplyError) {
	if len(keys) != baseKeyCount+2 || len(args) != baseArgCount {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	id := args[0]
	base, ok := poolShapeBase(keys[1], ":idx")
	activePrefix := base + ":idx:active:"
	activeKey, consumedKey := keys[baseKeyCount], keys[baseKeyCount+1]
	if !ok || keys[0] != base+":ent:"+id || !validSHA256OrNoneKey(activePrefix, activeKey) || consumedKey != base+":idx:consumed" {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	oldPayload, _ := fakeGet(f, keys[0], "payload")
	oldToken := extractApprovalConsumedToken(oldPayload)
	res, rerr := removeFn(f, keys[:baseKeyCount], args[:baseArgCount])
	if rerr != nil {
		return nil, rerr
	}
	if activeKey != activePrefix+"none" {
		delete(f.ZSet(activeKey), id)
	}
	if oldToken != "" && f.Hash(consumedKey)[oldToken] == id {
		delete(f.Hash(consumedKey), oldToken)
	}
	return res, nil
}

func mirrorControlApprovalIndexBackfillEntry(f *Server, keys, args []string) (any, *ReplyError) {
	if len(keys) != 3 || len(args) != 5 || args[0] == "" || args[1] == "" || args[2] == "" || args[3] == "" {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	approvalID := args[0]
	base, ok := poolShapeBase(keys[2], ":idx:consumed")
	activePrefix := base + ":idx:active:"
	if !ok || keys[0] != base+":ent:"+approvalID || !validSHA256OrNoneKey(activePrefix, keys[1]) {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	raw, exists := fakeGet(f, keys[0], "payload")
	if !exists || raw == "" {
		return []any{int64(0), int64(0), int64(0)}, nil
	}
	return applyApprovalBackfill(f, keys, args, activePrefix, raw)
}

func applyApprovalBackfill(f *Server, keys, args []string, activePrefix, raw string) (any, *ReplyError) {
	var doc struct {
		ID          string `json:"id"`
		Action      string `json:"action"`
		ResourceID  string `json:"resource_id"`
		Status      string `json:"status"`
		Consumption *struct {
			Token string `json:"token"`
		} `json:"consumption"`
	}
	approvalID := args[0]
	if err := json.Unmarshal([]byte(raw), &doc); err != nil || doc.ID != approvalID {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	token := ""
	if doc.Consumption != nil {
		token = doc.Consumption.Token
	}
	if doc.Action != args[1] || doc.ResourceID != args[2] || doc.Status != args[3] || token != args[4] {
		return []any{int64(0), int64(0), int64(1)}, nil
	}
	var activeIndexed, consumedIndexed int64
	if token == "" && (doc.Status == "pending" || doc.Status == "approved") {
		if keys[1] != activePrefix+"none" {
			f.ZSet(keys[1])[approvalID] = 0
			activeIndexed = 1
		}
	} else if token != "" && doc.Status == "approved" {
		f.Hash(keys[2])[token] = approvalID
		consumedIndexed = 1
	}
	return []any{activeIndexed, consumedIndexed, int64(0)}, nil
}

func mirrorControlApprovalIndexBackfillComplete(f *Server, keys, args []string) (any, *ReplyError) {
	return mirrorBackfillMarker(f, keys, args, ":idx-backfill-complete", "1")
}

func mirrorControlApprovalActiveIndexPrune(f *Server, keys, args []string) (any, *ReplyError) {
	if len(args) < 2 || args[0] == "" || args[1] == "" {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	action, resourceID := args[0], args[1]
	return pruneIndexedZSet(f, keys, args, ":idx:active:", func(id, raw string) bool {
		var decoded struct {
			ID          string          `json:"id"`
			Action      string          `json:"action"`
			ResourceID  string          `json:"resource_id"`
			Status      string          `json:"status"`
			Consumption json.RawMessage `json:"consumption"`
		}
		if err := json.Unmarshal([]byte(raw), &decoded); err != nil {
			return false
		}
		unconsumed := len(decoded.Consumption) == 0 || string(decoded.Consumption) == "null"
		return decoded.ID == id && decoded.Action == action && decoded.ResourceID == resourceID &&
			(decoded.Status == "pending" || decoded.Status == "approved") && unconsumed
	})
}

func mirrorControlDecisionStatusIndexBackfillBatch(f *Server, keys, args []string) (any, *ReplyError) {
	if len(args) < 1 || len(keys) != len(args)+3 {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	base, ok := poolShapeBase(keys[0], ":idx:status:pending")
	if !ok || keys[1] != base+":idx:status:approved" || keys[2] != base+":idx:status:rejected" {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	statuses, rerr := loadDecisionBatchStatuses(f, base, keys, args)
	if rerr != nil {
		return nil, rerr
	}
	var indexed int64
	for i, id := range args {
		if syncDecisionStatusIndex(f, keys[:3], id, statuses[i]) {
			indexed++
		}
	}
	return indexed, nil
}

func loadDecisionBatchStatuses(f *Server, base string, keys, args []string) ([]string, *ReplyError) {
	statuses := make([]string, len(args))
	for i, id := range args {
		if id == "" || keys[i+3] != base+":ent:"+id {
			return nil, ErrReply("ERR_BAD_INPUT")
		}
		raw, exists := fakeGet(f, keys[i+3], "payload")
		if !exists || raw == "" {
			continue
		}
		var doc struct {
			ID     string `json:"id"`
			Status string `json:"status"`
		}
		if err := json.Unmarshal([]byte(raw), &doc); err != nil || doc.ID != id {
			return nil, ErrReply("ERR_BAD_INPUT")
		}
		if doc.Status != "pending" && doc.Status != "approved" && doc.Status != "rejected" {
			return nil, ErrReply("ERR_BAD_INPUT")
		}
		statuses[i] = doc.Status
	}
	return statuses, nil
}

func syncDecisionStatusIndex(f *Server, statusKeys []string, id, status string) bool {
	delete(f.ZSet(statusKeys[0]), id)
	delete(f.ZSet(statusKeys[1]), id)
	delete(f.ZSet(statusKeys[2]), id)
	switch status {
	case "pending":
		f.ZSet(statusKeys[0])[id] = 0
		return true
	case "approved":
		f.ZSet(statusKeys[1])[id] = 0
		return true
	case "rejected":
		f.ZSet(statusKeys[2])[id] = 0
		return true
	default:
		return false
	}
}

func mirrorControlEventTriggerCreateLifecycle(f *Server, keys, args []string) (any, *ReplyError) {
	if len(keys) != 4 || len(args) != 4 {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	id, payload, isEnabled := args[1], args[2], args[3]
	base, ok := poolShapeBase(keys[1], ":idx")
	enabledPrefix := base + ":idx:enabled:"
	if !ok || id == "" || payload == "" || (isEnabled != "0" && isEnabled != "1") ||
		keys[0] != base+":ent:"+id || keys[2] != base+":life:"+id || !validSHA256OrNoneKey(enabledPrefix, keys[3]) {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	if _, exists := f.DB[keys[0]]; exists {
		return nil, ErrReply("ERR_ALREADY_EXISTS")
	}
	res, rerr := mirrorControlEntityCreateLifecycle(f, keys[:3], args[:3])
	if rerr != nil {
		return nil, rerr
	}
	if isEnabled == "1" && keys[3] != enabledPrefix+"none" {
		f.ZSet(keys[3])[id] = 0
	}
	return res, nil
}

func mirrorControlEventTriggerSave(f *Server, keys, args []string) (any, *ReplyError) {
	return mirrorEventTriggerSaveCommon(f, keys, args, 2, 4, mirrorControlEntitySave)
}

func mirrorControlEventTriggerSaveJournal(f *Server, keys, args []string) (any, *ReplyError) {
	return mirrorEventTriggerSaveCommon(f, keys, args, 6, 8, mirrorControlEntitySaveJournal)
}

func mirrorEventTriggerSaveCommon(f *Server, keys, args []string, baseKeyCount, baseArgCount int, saveFn scriptImpl) (any, *ReplyError) {
	if len(keys) != baseKeyCount+2 || len(args) != baseArgCount+1 {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	id, isEnabled := args[1], args[baseArgCount]
	base, ok := poolShapeBase(keys[1], ":idx")
	enabledPrefix := base + ":idx:enabled:"
	oldKey, newKey := keys[baseKeyCount], keys[baseKeyCount+1]
	if !ok || id == "" || (isEnabled != "0" && isEnabled != "1") ||
		!validSHA256OrNoneKey(enabledPrefix, oldKey) || !validSHA256OrNoneKey(enabledPrefix, newKey) {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	res, rerr := saveFn(f, keys[:baseKeyCount], args[:baseArgCount])
	if rerr != nil {
		return nil, rerr
	}
	syncConditionalIndex(f, oldKey, newKey, enabledPrefix+"none", id, isEnabled == "1")
	return res, nil
}

func mirrorControlEventTriggerRemove(f *Server, keys, args []string) (any, *ReplyError) {
	return mirrorEventTriggerRemoveCommon(f, keys, args, 2, 2, mirrorControlEntityRemove)
}

func mirrorControlEventTriggerRemoveJournal(f *Server, keys, args []string) (any, *ReplyError) {
	return mirrorEventTriggerRemoveCommon(f, keys, args, 6, 7, mirrorControlEntityRemoveJournal)
}

func mirrorEventTriggerRemoveCommon(f *Server, keys, args []string, baseKeyCount, baseArgCount int, removeFn scriptImpl) (any, *ReplyError) {
	if len(keys) != baseKeyCount+1 || len(args) != baseArgCount || args[0] == "" {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	base, ok := poolShapeBase(keys[1], ":idx")
	enabledPrefix := base + ":idx:enabled:"
	enabledKey := keys[baseKeyCount]
	if !ok || !validSHA256OrNoneKey(enabledPrefix, enabledKey) {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	res, rerr := removeFn(f, keys[:baseKeyCount], args)
	if rerr != nil {
		return nil, rerr
	}
	if enabledKey != enabledPrefix+"none" {
		delete(f.ZSet(enabledKey), args[0])
	}
	return res, nil
}

func mirrorControlEventTriggerEnabledIndexPrune(f *Server, keys, args []string) (any, *ReplyError) {
	if len(args) < 2 || args[0] == "" || args[1] == "" {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	source, tenantID := args[0], args[1]
	return pruneIndexedZSet(f, keys, args, ":idx:enabled:", func(id, raw string) bool {
		var doc struct {
			ID          string `json:"id"`
			Enabled     bool   `json:"enabled"`
			EventSource string `json:"event_source"`
			TenantID    string `json:"tenant_id"`
		}
		return json.Unmarshal([]byte(raw), &doc) == nil &&
			doc.ID == id && doc.Enabled && doc.EventSource == source && doc.TenantID == tenantID
	})
}

type eventTriggerBackfillDoc struct {
	ID          string `json:"id"`
	Enabled     bool   `json:"enabled"`
	EventSource string `json:"event_source"`
	TenantID    string `json:"tenant_id"`
}

func decodeEventTriggerBackfillDoc(raw, id string) (eventTriggerBackfillDoc, bool) {
	var doc eventTriggerBackfillDoc
	if json.Unmarshal([]byte(raw), &doc) != nil || doc.ID != id || doc.EventSource == "" || doc.TenantID == "" {
		return eventTriggerBackfillDoc{}, false
	}
	return doc, true
}

func mirrorControlEventTriggerIndexBackfillEntry(f *Server, keys, args []string) (any, *ReplyError) {
	if len(keys) != 2 || len(args) != 3 || args[0] == "" || args[1] == "" || args[2] == "" {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	id, expectedSource, expectedTenant := args[0], args[1], args[2]
	base, ok := poolShapeBase(keys[0], ":ent:"+id)
	prefix := base + ":idx:enabled:"
	if !ok || !strings.HasPrefix(keys[1], prefix) || !validLowerHexSHA256(strings.TrimPrefix(keys[1], prefix)) {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	raw, exists := fakeGet(f, keys[0], "payload")
	if !exists || raw == "" {
		return eventTriggerBackfillUnindexed, nil
	}
	doc, valid := decodeEventTriggerBackfillDoc(raw, id)
	if !valid {
		return eventTriggerBackfillSkipped, nil
	}
	if !doc.Enabled {
		return eventTriggerBackfillUnindexed, nil
	}
	if doc.EventSource != expectedSource || doc.TenantID != expectedTenant {
		return eventTriggerBackfillRetry, nil
	}
	f.ZSet(keys[1])[id] = 0
	return eventTriggerBackfillIndexed, nil
}

func mirrorControlEventTriggerIndexBackfillComplete(f *Server, keys, args []string) (any, *ReplyError) {
	return mirrorBackfillMarker(f, keys, args, ":idx-enabled-backfill-complete", eventTriggerIndexBackfillMarkerVersion)
}
