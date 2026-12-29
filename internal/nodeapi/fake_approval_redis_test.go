package nodeapi

import (
	"encoding/json"
	"strings"
)

func fakeValidApprovalLowerHexSHA256(v string) bool {
	if len(v) != 64 {
		return false
	}
	for _, r := range v {
		if (r < '0' || r > '9') && (r < 'a' || r > 'f') {
			return false
		}
	}
	return true
}

func fakeValidApprovalActiveOrNone(key, prefix string) bool {
	if key == prefix+"none" {
		return true
	}
	if !strings.HasPrefix(key, prefix) {
		return false
	}
	return fakeValidApprovalLowerHexSHA256(strings.TrimPrefix(key, prefix))
}

func fakeExtractApprovalConsumedToken(raw string) string {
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

func fakeCheckApprovalConsumedTokenOwner(f *fakeServer, consumedKey, id, consumedToken string) *replyError {
	if consumedToken == "" {
		return nil
	}
	if owner, ok := fakeGet(f, consumedKey, consumedToken); ok && owner != id {
		return errReply("ERR_ALREADY_EXISTS")
	}
	return nil
}

func fakeApprovalSavePreconditionsMatch(f *fakeServer, entKey string, args []string, baseArgCount int) bool {
	cur, exists := fakeGet(f, entKey, "rev")
	if !exists || atoi(cur) != atoi(args[2]) {
		return false
	}
	if baseArgCount == 8 && args[7] != "" {
		gen, ok := fakeGet(f, entKey, "generation")
		if !ok || gen != args[7] {
			return false
		}
	}
	return true
}

func mirrorControlApprovalCreateLifecycle(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(keys) != 5 || len(args) != 5 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	id, payload, isActive, consumedToken := args[1], args[2], args[3], args[4]
	if id == "" || payload == "" || (isActive != "0" && isActive != "1") {
		return nil, errReply("ERR_BAD_INPUT")
	}
	base, ok := poolShapeBase(keys[1], ":idx")
	activePrefix := base + ":idx:active:"
	if !ok || keys[0] != base+":ent:"+id || keys[2] != base+":life:"+id ||
		!fakeValidApprovalActiveOrNone(keys[3], activePrefix) || keys[4] != base+":idx:consumed" {
		return nil, errReply("ERR_BAD_INPUT")
	}
	if _, exists := f.db[keys[0]]; exists {
		return nil, errReply("ERR_ALREADY_EXISTS")
	}
	if rerr := fakeCheckApprovalConsumedTokenOwner(f, keys[4], id, consumedToken); rerr != nil {
		return nil, rerr
	}
	res, rerr := mirrorControlEntityCreateLifecycle(f, keys[:3], args[:3])
	if rerr != nil {
		return nil, rerr
	}
	if isActive == "1" && keys[3] != activePrefix+"none" {
		f.zset(keys[3])[id] = 0
	}
	if consumedToken != "" {
		f.hash(keys[4])[consumedToken] = id
	}
	return res, nil
}

func mirrorControlApprovalSave(f *fakeServer, keys, args []string) (any, *replyError) {
	return mirrorApprovalSaveCommon(f, keys, args, 2, 4, mirrorControlEntitySave)
}

func mirrorControlApprovalSaveJournal(f *fakeServer, keys, args []string) (any, *replyError) {
	return mirrorApprovalSaveCommon(f, keys, args, 6, 8, mirrorControlEntitySaveJournal)
}

func mirrorApprovalSaveCommon(f *fakeServer, keys, args []string, baseKeyCount, baseArgCount int, saveFn func(*fakeServer, []string, []string) (any, *replyError)) (any, *replyError) {
	if len(keys) != baseKeyCount+3 || len(args) != baseArgCount+2 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	id, isActive, consumedToken := args[1], args[baseArgCount], args[baseArgCount+1]
	if isActive != "0" && isActive != "1" {
		return nil, errReply("ERR_BAD_INPUT")
	}
	base, ok := poolShapeBase(keys[1], ":idx")
	activePrefix := base + ":idx:active:"
	oldActiveKey, newActiveKey, consumedKey := keys[baseKeyCount], keys[baseKeyCount+1], keys[baseKeyCount+2]
	if !ok || keys[0] != base+":ent:"+id ||
		!fakeValidApprovalActiveOrNone(oldActiveKey, activePrefix) ||
		!fakeValidApprovalActiveOrNone(newActiveKey, activePrefix) ||
		consumedKey != base+":idx:consumed" {
		return nil, errReply("ERR_BAD_INPUT")
	}
	if fakeApprovalSavePreconditionsMatch(f, keys[0], args, baseArgCount) {
		if rerr := fakeCheckApprovalConsumedTokenOwner(f, consumedKey, id, consumedToken); rerr != nil {
			return nil, rerr
		}
	}
	oldPayload, _ := fakeGet(f, keys[0], "payload")
	oldToken := fakeExtractApprovalConsumedToken(oldPayload)
	res, rerr := saveFn(f, keys[:baseKeyCount], args[:baseArgCount])
	if rerr != nil {
		return nil, rerr
	}
	mirrorApprovalUpdateSecondaryIndexes(f, id, activePrefix, oldActiveKey, newActiveKey, consumedKey, isActive, oldToken, consumedToken)
	return res, nil
}

func mirrorApprovalUpdateSecondaryIndexes(f *fakeServer, id, activePrefix, oldActiveKey, newActiveKey, consumedKey, isActive, oldToken, consumedToken string) {
	activeNone := activePrefix + "none"
	if oldActiveKey != activeNone && oldActiveKey != newActiveKey {
		delete(f.zset(oldActiveKey), id)
	}
	if newActiveKey != activeNone {
		if isActive == "1" {
			f.zset(newActiveKey)[id] = 0
		} else {
			delete(f.zset(newActiveKey), id)
		}
	}
	if oldToken != "" && oldToken != consumedToken {
		if f.hash(consumedKey)[oldToken] == id {
			delete(f.hash(consumedKey), oldToken)
		}
	}
	if consumedToken != "" {
		f.hash(consumedKey)[consumedToken] = id
	}
}

func mirrorControlApprovalRemove(f *fakeServer, keys, args []string) (any, *replyError) {
	return mirrorApprovalRemoveCommon(f, keys, args, 2, 2, mirrorControlEntityRemove)
}

func mirrorControlApprovalRemoveJournal(f *fakeServer, keys, args []string) (any, *replyError) {
	return mirrorApprovalRemoveCommon(f, keys, args, 6, 7, mirrorControlEntityRemoveJournal)
}

func mirrorApprovalRemoveCommon(f *fakeServer, keys, args []string, baseKeyCount, baseArgCount int, removeFn func(*fakeServer, []string, []string) (any, *replyError)) (any, *replyError) {
	if len(keys) != baseKeyCount+2 || len(args) != baseArgCount {
		return nil, errReply("ERR_BAD_INPUT")
	}
	id := args[0]
	base, ok := poolShapeBase(keys[1], ":idx")
	activePrefix := base + ":idx:active:"
	activeKey, consumedKey := keys[baseKeyCount], keys[baseKeyCount+1]
	if !ok || keys[0] != base+":ent:"+id ||
		!fakeValidApprovalActiveOrNone(activeKey, activePrefix) ||
		consumedKey != base+":idx:consumed" {
		return nil, errReply("ERR_BAD_INPUT")
	}
	oldPayload, _ := fakeGet(f, keys[0], "payload")
	oldToken := fakeExtractApprovalConsumedToken(oldPayload)
	res, rerr := removeFn(f, keys[:baseKeyCount], args[:baseArgCount])
	if rerr != nil {
		return nil, rerr
	}
	if activeKey != activePrefix+"none" {
		delete(f.zset(activeKey), id)
	}
	if oldToken != "" && f.hash(consumedKey)[oldToken] == id {
		delete(f.hash(consumedKey), oldToken)
	}
	return res, nil
}

func mirrorControlApprovalIndexBackfillEntry(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(keys) != 3 || len(args) != 5 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	approvalID, expectedAction, expectedResourceID, expectedStatus, expectedToken := args[0], args[1], args[2], args[3], args[4]
	if approvalID == "" || expectedAction == "" || expectedResourceID == "" || expectedStatus == "" {
		return nil, errReply("ERR_BAD_INPUT")
	}
	base, ok := poolShapeBase(keys[2], ":idx:consumed")
	activePrefix := base + ":idx:active:"
	if !ok || keys[0] != base+":ent:"+approvalID || !fakeValidApprovalActiveOrNone(keys[1], activePrefix) {
		return nil, errReply("ERR_BAD_INPUT")
	}
	raw, exists := fakeGet(f, keys[0], "payload")
	if !exists || raw == "" {
		return []any{int64(0), int64(0), int64(0)}, nil
	}
	var doc struct {
		ID          string `json:"id"`
		Action      string `json:"action"`
		ResourceID  string `json:"resource_id"`
		Status      string `json:"status"`
		Consumption *struct {
			Token string `json:"token"`
		} `json:"consumption"`
	}
	if err := json.Unmarshal([]byte(raw), &doc); err != nil || doc.ID != approvalID {
		return nil, errReply("ERR_BAD_INPUT")
	}
	token := ""
	if doc.Consumption != nil {
		token = doc.Consumption.Token
	}
	if doc.Action != expectedAction || doc.ResourceID != expectedResourceID ||
		doc.Status != expectedStatus || token != expectedToken {
		return []any{int64(0), int64(0), int64(1)}, nil
	}
	var activeIndexed, consumedIndexed int64
	if token == "" && (doc.Status == "pending" || doc.Status == "approved") {
		if keys[1] != activePrefix+"none" {
			f.zset(keys[1])[approvalID] = 0
			activeIndexed = 1
		}
	} else if token != "" && doc.Status == "approved" {
		f.hash(keys[2])[token] = approvalID
		consumedIndexed = 1
	}
	return []any{activeIndexed, consumedIndexed, int64(0)}, nil
}

func mirrorControlApprovalIndexBackfillComplete(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(keys) != 1 || len(args) != 0 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	if _, ok := poolShapeBase(keys[0], ":idx-backfill-complete"); !ok {
		return nil, errReply("ERR_BAD_INPUT")
	}
	f.hash(keys[0])["__str__"] = "1"
	return int64(1), nil
}

func init() {
	controlScriptImpls["control_decision_status_index_backfill_batch"] = mirrorControlDecisionStatusIndexBackfillBatch
}

func mirrorControlDecisionStatusIndexBackfillBatch(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(args) < 1 || len(keys) != len(args)+3 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	base, ok := poolShapeBase(keys[0], ":idx:status:pending")
	if !ok || keys[1] != base+":idx:status:approved" || keys[2] != base+":idx:status:rejected" {
		return nil, errReply("ERR_BAD_INPUT")
	}
	for i, id := range args {
		if id == "" || keys[i+3] != base+":ent:"+id {
			return nil, errReply("ERR_BAD_INPUT")
		}
	}
	statuses := make([]string, len(args))
	for i, id := range args {
		raw, exists := fakeGet(f, keys[i+3], "payload")
		if !exists || raw == "" {
			continue
		}
		var doc struct {
			ID     string `json:"id"`
			Status string `json:"status"`
		}
		if err := json.Unmarshal([]byte(raw), &doc); err != nil || doc.ID != id {
			return nil, errReply("ERR_BAD_INPUT")
		}
		switch doc.Status {
		case "pending", "approved", "rejected":
			statuses[i] = doc.Status
		default:
			return nil, errReply("ERR_BAD_INPUT")
		}
	}
	var indexed int64
	for i, id := range args {
		switch statuses[i] {
		case "":
			delete(f.zset(keys[0]), id)
			delete(f.zset(keys[1]), id)
			delete(f.zset(keys[2]), id)
		case "pending":
			f.zset(keys[0])[id] = 0
			delete(f.zset(keys[1]), id)
			delete(f.zset(keys[2]), id)
			indexed++
		case "approved":
			f.zset(keys[1])[id] = 0
			delete(f.zset(keys[0]), id)
			delete(f.zset(keys[2]), id)
			indexed++
		case "rejected":
			f.zset(keys[2])[id] = 0
			delete(f.zset(keys[0]), id)
			delete(f.zset(keys[1]), id)
			indexed++
		}
	}
	return indexed, nil
}
