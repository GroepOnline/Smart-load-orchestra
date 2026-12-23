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
	if len(keys) != 5 || len(args) != 6 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	id, isActive, consumedToken := args[1], args[4], args[5]
	if isActive != "0" && isActive != "1" {
		return nil, errReply("ERR_BAD_INPUT")
	}
	base, ok := poolShapeBase(keys[1], ":idx")
	activePrefix := base + ":idx:active:"
	if !ok || keys[0] != base+":ent:"+id ||
		!fakeValidApprovalActiveOrNone(keys[2], activePrefix) ||
		!fakeValidApprovalActiveOrNone(keys[3], activePrefix) ||
		keys[4] != base+":idx:consumed" {
		return nil, errReply("ERR_BAD_INPUT")
	}
	oldPayload, _ := fakeGet(f, keys[0], "payload")
	oldToken := fakeExtractApprovalConsumedToken(oldPayload)
	res, rerr := mirrorControlEntitySave(f, keys[:2], args[:4])
	if rerr != nil {
		return nil, rerr
	}
	mirrorApprovalUpdateSecondaryIndexes(f, id, activePrefix, keys[2], keys[3], keys[4], isActive, oldToken, consumedToken)
	return res, nil
}

func mirrorControlApprovalSaveJournal(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(keys) != 9 || len(args) != 10 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	id, isActive, consumedToken := args[1], args[8], args[9]
	if isActive != "0" && isActive != "1" {
		return nil, errReply("ERR_BAD_INPUT")
	}
	base, ok := poolShapeBase(keys[1], ":idx")
	activePrefix := base + ":idx:active:"
	if !ok || keys[0] != base+":ent:"+id ||
		!fakeValidApprovalActiveOrNone(keys[6], activePrefix) ||
		!fakeValidApprovalActiveOrNone(keys[7], activePrefix) ||
		keys[8] != base+":idx:consumed" {
		return nil, errReply("ERR_BAD_INPUT")
	}
	oldPayload, _ := fakeGet(f, keys[0], "payload")
	oldToken := fakeExtractApprovalConsumedToken(oldPayload)
	res, rerr := mirrorControlEntitySaveJournal(f, keys[:6], args[:8])
	if rerr != nil {
		return nil, rerr
	}
	mirrorApprovalUpdateSecondaryIndexes(f, id, activePrefix, keys[6], keys[7], keys[8], isActive, oldToken, consumedToken)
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
	if len(keys) != 4 || len(args) != 2 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	id := args[0]
	base, ok := poolShapeBase(keys[1], ":idx")
	activePrefix := base + ":idx:active:"
	if !ok || keys[0] != base+":ent:"+id ||
		!fakeValidApprovalActiveOrNone(keys[2], activePrefix) ||
		keys[3] != base+":idx:consumed" {
		return nil, errReply("ERR_BAD_INPUT")
	}
	oldPayload, _ := fakeGet(f, keys[0], "payload")
	oldToken := fakeExtractApprovalConsumedToken(oldPayload)
	res, rerr := mirrorControlEntityRemove(f, keys[:2], args[:2])
	if rerr != nil {
		return nil, rerr
	}
	if keys[2] != activePrefix+"none" {
		delete(f.zset(keys[2]), id)
	}
	if oldToken != "" && f.hash(keys[3])[oldToken] == id {
		delete(f.hash(keys[3]), oldToken)
	}
	return res, nil
}

func mirrorControlApprovalRemoveJournal(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(keys) != 8 || len(args) != 7 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	id := args[0]
	base, ok := poolShapeBase(keys[1], ":idx")
	activePrefix := base + ":idx:active:"
	if !ok || keys[0] != base+":ent:"+id ||
		!fakeValidApprovalActiveOrNone(keys[6], activePrefix) ||
		keys[7] != base+":idx:consumed" {
		return nil, errReply("ERR_BAD_INPUT")
	}
	oldPayload, _ := fakeGet(f, keys[0], "payload")
	oldToken := fakeExtractApprovalConsumedToken(oldPayload)
	res, rerr := mirrorControlEntityRemoveJournal(f, keys[:6], args[:7])
	if rerr != nil {
		return nil, rerr
	}
	if keys[6] != activePrefix+"none" {
		delete(f.zset(keys[6]), id)
	}
	if oldToken != "" && f.hash(keys[7])[oldToken] == id {
		delete(f.hash(keys[7]), oldToken)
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
