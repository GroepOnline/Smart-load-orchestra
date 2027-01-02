package redistest

import (
	"encoding/json"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redistest/cachemirror"
)

func mirrorControlPoolIndexBackfillEntry(f *Server, keys, args []string) (any, *ReplyError) {
	if len(keys) != 2 || len(args) != 2 || args[0] == "" || args[1] == "" {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	id, expectedPool := args[0], args[1]
	base, ok := poolShapeBase(keys[0], ":ent:"+id)
	if !ok || keys[1] != base+":idx:pool:"+expectedPool {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	raw, exists := fakeGet(f, keys[0], "payload")
	if !exists || raw == "" {
		return int64(0), nil
	}
	var decoded struct {
		ID     string `json:"id"`
		PoolID string `json:"pool_id"`
	}
	if err := json.Unmarshal([]byte(raw), &decoded); err != nil || decoded.ID != id || decoded.PoolID == "" {
		return int64(3), nil //nolint:nilerr // Lua mirror returns sentinel 3 for corrupt payload
	}
	if decoded.PoolID != expectedPool {
		return int64(2), nil
	}
	f.ZSet(keys[1])[id] = 0
	return int64(1), nil
}

func mirrorControlPoolIndexPrune(f *Server, keys, args []string) (any, *ReplyError) {
	if len(keys) < 2 || len(keys) != len(args) || args[0] == "" {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	poolID := args[0]
	base, ok := poolShapeBase(keys[0], ":idx:pool:"+poolID)
	if !ok {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	for i := 1; i < len(keys); i++ {
		if args[i] == "" || keys[i] != base+":ent:"+args[i] {
			return nil, ErrReply("ERR_BAD_INPUT")
		}
	}
	var pruned int64
	z := f.ZSet(keys[0])
	for i := 1; i < len(keys); i++ {
		id := args[i]
		if poolMemberMatches(f, keys[i], id, poolID) {
			continue
		}
		if _, present := z[id]; present {
			delete(z, id)
			pruned++
		}
	}
	return pruned, nil
}

func poolMemberMatches(f *Server, key, id, poolID string) bool {
	raw, exists := fakeGet(f, key, "payload")
	if !exists || raw == "" {
		return false
	}
	var decoded struct {
		ID     string `json:"id"`
		PoolID string `json:"pool_id"`
	}
	return json.Unmarshal([]byte(raw), &decoded) == nil && decoded.ID == id && decoded.PoolID == poolID
}

func mirrorControlSystemDrainingIndexBackfillEntry(f *Server, keys, args []string) (any, *ReplyError) {
	if len(keys) != 2 || len(args) != 3 || args[0] == "" || args[1] == "" {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	id, expectedDeadline := args[0], args[1]
	deadlineMs := atoi(args[2])
	base, ok := poolShapeBase(keys[0], ":ent:"+id)
	if !ok || keys[1] != base+":idx:draining" {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	raw, exists := fakeGet(f, keys[0], "payload")
	if !exists || raw == "" {
		return int64(0), nil
	}
	var decoded struct {
		ID              string `json:"id"`
		Status          string `json:"status"`
		DrainDeadlineAt string `json:"drain_deadline_at"`
	}
	if err := json.Unmarshal([]byte(raw), &decoded); err != nil || decoded.ID != id {
		return int64(3), nil //nolint:nilerr // Lua mirror returns sentinel 3 for corrupt payload
	}
	if decoded.Status != "draining" || decoded.DrainDeadlineAt == "" {
		return int64(0), nil
	}
	if decoded.DrainDeadlineAt != expectedDeadline {
		return int64(2), nil
	}
	f.ZSet(keys[1])[id] = deadlineMs
	return int64(1), nil
}

func pruneControlIndex(f *Server, keys, args []string, minKeys int, suffix string, keep func(*Server, string, string) bool) (any, *ReplyError) {
	if len(keys) < minKeys || len(args) != len(keys)-1 {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	base, ok := poolShapeBase(keys[0], suffix)
	if !ok {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	for i := 1; i < len(keys); i++ {
		if args[i-1] == "" || keys[i] != base+":ent:"+args[i-1] {
			return nil, ErrReply("ERR_BAD_INPUT")
		}
	}
	var pruned int64
	z := f.ZSet(keys[0])
	for i := 1; i < len(keys); i++ {
		id := args[i-1]
		if keep(f, keys[i], id) {
			continue
		}
		if _, present := z[id]; present {
			delete(z, id)
			pruned++
		}
	}
	return pruned, nil
}

func mirrorControlSystemDrainingIndexPrune(f *Server, keys, args []string) (any, *ReplyError) {
	return pruneControlIndex(f, keys, args, 2, ":idx:draining", systemIsStillDraining)
}

func systemIsStillDraining(f *Server, key, id string) bool {
	raw, exists := fakeGet(f, key, "payload")
	if !exists || raw == "" {
		return false
	}
	var decoded struct {
		ID              string `json:"id"`
		Status          string `json:"status"`
		DrainDeadlineAt string `json:"drain_deadline_at"`
	}
	return json.Unmarshal([]byte(raw), &decoded) == nil && decoded.ID == id && decoded.Status == "draining" && decoded.DrainDeadlineAt != ""
}

func mirrorControlTenantQuotaIndexSync(f *Server, keys, args []string) (any, *ReplyError) {
	if len(keys) != 2 || len(args) != 1 {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	const marker = ":idx:tenant:"
	idx1, idx2 := strings.Index(keys[0], marker), strings.Index(keys[1], marker)
	if idx1 <= 0 || idx2 <= 0 {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	base1, base2 := keys[0][:idx1], keys[1][:idx2]
	if base1 != base2 || !strings.HasPrefix(base1, "{") || !strings.HasSuffix(base1, "}") {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	idxPrefix := base1 + marker
	if !validSHA256OrNoneKey(idxPrefix, keys[0]) || !validSHA256OrNoneKey(idxPrefix, keys[1]) {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	id := args[0]
	if id == "" || strings.Contains(id, marker) {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	swapZSetIndex(f, keys[0], keys[1], idxPrefix+"none", id)
	return int64(1), nil
}

func mirrorControlTenantQuotaIndexBackfillEntry(f *Server, keys, args []string) (any, *ReplyError) {
	if len(keys) != 2 || len(args) != 2 || args[0] == "" || args[1] == "" {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	id, expectedTenant := args[0], args[1]
	base, ok := poolShapeBase(keys[0], ":ent:"+id)
	idxPrefix := base + ":idx:tenant:"
	if !ok || keys[1] == idxPrefix+"none" || !validSHA256OrNoneKey(idxPrefix, keys[1]) {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	raw, exists := fakeGet(f, keys[0], "payload")
	if !exists || raw == "" {
		return int64(0), nil
	}
	var decoded struct {
		ID       string `json:"id"`
		TenantID string `json:"tenant_id"`
	}
	if err := json.Unmarshal([]byte(raw), &decoded); err != nil || decoded.ID != id || decoded.TenantID == "" {
		return int64(3), nil //nolint:nilerr // Lua mirror returns sentinel 3 for corrupt payload
	}
	if decoded.TenantID != expectedTenant {
		return int64(2), nil
	}
	f.ZSet(keys[1])[id] = 0
	return int64(1), nil
}

func mirrorControlTenantQuotaCreate(f *Server, keys, args []string) (any, *ReplyError) {
	if len(keys) != 4 || len(args) < 3 {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	base, ok := poolShapeBase(keys[1], ":idx")
	idxPrefix := base + ":idx:tenant:"
	if !ok || keys[3] == idxPrefix+"none" || !validSHA256OrNoneKey(idxPrefix, keys[3]) {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	res, rerr := mirrorControlEntityCreateLifecycle(f, keys[:3], args)
	if rerr != nil {
		return nil, rerr
	}
	f.ZSet(keys[3])[args[1]] = 0
	return res, nil
}

func mirrorControlTenantQuotaSaveJournal(f *Server, keys, args []string) (any, *ReplyError) {
	if len(keys) != 8 || len(args) < 8 {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	base, ok := poolShapeBase(keys[1], ":idx")
	idxPrefix := base + ":idx:tenant:"
	if !ok || !validSHA256OrNoneKey(idxPrefix, keys[6]) || keys[7] == idxPrefix+"none" || !validSHA256OrNoneKey(idxPrefix, keys[7]) {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	res, rerr := mirrorControlEntitySaveJournal(f, keys[:6], args)
	if rerr != nil {
		return nil, rerr
	}
	swapZSetIndex(f, keys[6], keys[7], idxPrefix+"none", args[1])
	return res, nil
}

func mirrorControlTenantQuotaRemoveJournal(f *Server, keys, args []string) (any, *ReplyError) {
	if len(keys) != 7 || len(args) < 7 {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	base, ok := poolShapeBase(keys[1], ":idx")
	idxPrefix := base + ":idx:tenant:"
	if !ok || !validSHA256OrNoneKey(idxPrefix, keys[6]) {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	res, rerr := mirrorControlEntityRemoveJournal(f, keys[:6], args)
	if rerr != nil {
		return nil, rerr
	}
	if keys[6] != idxPrefix+"none" {
		delete(f.ZSet(keys[6]), args[0])
	}
	return res, nil
}

func mirrorControlTenantQuotaIndexPrune(f *Server, keys, args []string) (any, *ReplyError) {
	if len(keys) < 1 || len(keys) != len(args) || args[0] == "" {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	tenantID := args[0]
	base, ok := parseIndexedZSetBase(keys[0], ":idx:tenant:")
	if !ok {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	for i := 1; i < len(keys); i++ {
		if args[i] == "" || keys[i] != base+":ent:"+args[i] {
			return nil, ErrReply("ERR_BAD_INPUT")
		}
	}
	var pruned int64
	z := f.ZSet(keys[0])
	for i := 1; i < len(keys); i++ {
		id := args[i]
		if tenantMemberMatches(f, keys[i], id, tenantID) {
			continue
		}
		if _, present := z[id]; present {
			delete(z, id)
			pruned++
		}
	}
	return pruned, nil
}

func tenantMemberMatches(f *Server, key, id, tenantID string) bool {
	raw, exists := fakeGet(f, key, "payload")
	if !exists || raw == "" {
		return false
	}
	var decoded struct {
		ID       string `json:"id"`
		TenantID string `json:"tenant_id"`
	}
	return json.Unmarshal([]byte(raw), &decoded) == nil && decoded.ID == id && decoded.TenantID == tenantID
}

func mirrorControlAttemptCreateLifecycle(f *Server, keys, args []string) (any, *ReplyError) {
	if len(keys) != 6 || len(args) != 4 {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	id, isActive := args[1], args[3]
	base, ok := poolShapeBase(keys[1], ":idx")
	if !ok || (isActive != "0" && isActive != "1") || keys[2] != base+":life:"+id || !validNonEmptyPrefix(keys[3], base+":idx:job:") || keys[4] != base+":idx:active" || keys[5] != base+":rollup:cache_telemetry" {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	res, rerr := mirrorControlEntityCreateLifecycle(f, keys[:3], args[:3])
	if rerr != nil {
		return nil, rerr
	}
	if keys[3] != base+":idx:job:none" {
		f.ZSet(keys[3])[id] = 0
	}
	if isActive == "1" {
		f.ZSet(keys[4])[id] = 0
	}
	cachemirror.ApplyRollupDelta(f.Hash(keys[5]), "", args[2])
	return res, nil
}

func mirrorControlAttemptSave(f *Server, keys, args []string) (any, *ReplyError) {
	return mirrorAttemptSaveCommon(f, keys, args, 2, 4, mirrorControlEntitySave)
}
func mirrorControlAttemptSaveJournal(f *Server, keys, args []string) (any, *ReplyError) {
	return mirrorAttemptSaveCommon(f, keys, args, 6, 8, mirrorControlEntitySaveJournal)
}
func mirrorAttemptSaveCommon(f *Server, keys, args []string, baseKeyCount, baseArgCount int, saveFn scriptImpl) (any, *ReplyError) {
	if len(keys) != baseKeyCount+2 || len(args) != baseArgCount+1 {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	id, isActive := args[1], args[baseArgCount]
	base, ok := poolShapeBase(keys[1], ":idx")
	if !ok || (isActive != "0" && isActive != "1") || keys[baseKeyCount] != base+":idx:active" || keys[baseKeyCount+1] != base+":rollup:cache_telemetry" {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	prevPayload, _ := fakeGet(f, keys[0], "payload")
	res, rerr := saveFn(f, keys[:baseKeyCount], args[:baseArgCount])
	if rerr != nil {
		return nil, rerr
	}
	if isActive == "1" {
		f.ZSet(keys[baseKeyCount])[id] = 0
	} else {
		delete(f.ZSets[keys[baseKeyCount]], id)
	}
	cachemirror.ApplyRollupDelta(f.Hash(keys[baseKeyCount+1]), prevPayload, args[3])
	return res, nil
}
func mirrorControlAttemptRemove(f *Server, keys, args []string) (any, *ReplyError) {
	return mirrorAttemptRemoveCommon(f, keys, args, 2, 2, mirrorControlEntityRemove)
}
func mirrorControlAttemptRemoveJournal(f *Server, keys, args []string) (any, *ReplyError) {
	return mirrorAttemptRemoveCommon(f, keys, args, 6, 7, mirrorControlEntityRemoveJournal)
}
func mirrorAttemptRemoveCommon(f *Server, keys, args []string, baseKeyCount, baseArgCount int, removeFn scriptImpl) (any, *ReplyError) {
	if len(keys) != baseKeyCount+3 || len(args) != baseArgCount {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	id := args[0]
	base, ok := poolShapeBase(keys[1], ":idx")
	jobKey, activeKey, rollupKey := keys[baseKeyCount], keys[baseKeyCount+1], keys[baseKeyCount+2]
	if !ok || !validNonEmptyPrefix(jobKey, base+":idx:job:") || activeKey != base+":idx:active" || rollupKey != base+":rollup:cache_telemetry" {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	prevPayload, _ := fakeGet(f, keys[0], "payload")
	res, rerr := removeFn(f, keys[:baseKeyCount], args[:baseArgCount])
	if rerr != nil {
		return nil, rerr
	}
	if jobKey != base+":idx:job:none" {
		delete(f.ZSets[jobKey], id)
	}
	delete(f.ZSets[activeKey], id)
	cachemirror.ApplyRollupDelta(f.Hash(rollupKey), prevPayload, "")
	return res, nil
}
func mirrorControlAttemptActiveIndexPrune(f *Server, keys, args []string) (any, *ReplyError) {
	return pruneControlIndex(f, keys, args, 1, ":idx:active", attemptEntityIsActive)
}

func attemptEntityIsActive(f *Server, key, id string) bool {
	raw, exists := fakeGet(f, key, "payload")
	if !exists || raw == "" {
		return false
	}
	var decoded struct {
		ID    string              `json:"id"`
		State domain.AttemptState `json:"state"`
	}
	return json.Unmarshal([]byte(raw), &decoded) == nil && decoded.ID == id && decoded.State.IsActive()
}

func pruneIndexedZSet(f *Server, keys, args []string, marker string, keep func(id, raw string) bool) (any, *ReplyError) {
	if len(keys) < 1 || len(args) != len(keys)+1 {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	base, ok := parseIndexedZSetBase(keys[0], marker)
	if !ok {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	for i := 1; i < len(keys); i++ {
		id := args[i+1]
		if id == "" || keys[i] != base+":ent:"+id {
			return nil, ErrReply("ERR_BAD_INPUT")
		}
	}
	var pruned int64
	z := f.ZSet(keys[0])
	for i := 1; i < len(keys); i++ {
		id := args[i+1]
		if raw, exists := fakeGet(f, keys[i], "payload"); exists && raw != "" && keep(id, raw) {
			continue
		}
		if _, present := z[id]; present {
			delete(z, id)
			pruned++
		}
	}
	return pruned, nil
}

func parseIndexedZSetBase(key, marker string) (string, bool) {
	base, _, found := strings.Cut(key, marker)
	if !found {
		return "", false
	}
	idxPrefix := base + marker
	if !strings.HasPrefix(base, "{") || !strings.HasSuffix(base, "}") || len(base) < 3 ||
		strings.ContainsAny(base[1:len(base)-1], "{}") ||
		key == idxPrefix+"none" || !validSHA256OrNoneKey(idxPrefix, key) {
		return "", false
	}
	return base, true
}

func mirrorControlEventFilterIndexPrune(f *Server, keys, args []string) (any, *ReplyError) {
	if len(args) < 2 || args[1] == "" {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	filterKind, filterValue := args[0], args[1]
	var marker string
	switch filterKind {
	case "type":
		marker = ":idx:type:"
	case "job_id":
		marker = ":idx:job:"
	default:
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	return pruneIndexedZSet(f, keys, args, marker, func(id, raw string) bool {
		var decoded struct {
			ID   string         `json:"id"`
			Type string         `json:"type"`
			Data map[string]any `json:"data"`
		}
		if err := json.Unmarshal([]byte(raw), &decoded); err != nil || decoded.ID != id {
			return false
		}
		if filterKind == "type" {
			return decoded.Type == filterValue
		}
		jobID, _ := decoded.Data["job_id"].(string)
		return jobID == filterValue
	})
}
