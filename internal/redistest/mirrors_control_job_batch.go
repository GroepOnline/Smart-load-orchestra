package redistest

import (
	"encoding/json"
	"strconv"
	"strings"
)

type jobBatchScriptItem struct {
	ID      string `json:"id"`
	Payload string `json:"payload"`
	DepKeys []int  `json:"dep_keys,omitempty"`
}

type jobBatchMatrixScriptGroup struct {
	GroupID     string   `json:"group_id"`
	Members     []string `json:"members"`
	FailFast    int      `json:"fail_fast"`
	MaxParallel int64    `json:"max_parallel"`
	Active      []string `json:"active"`
	Pending     []string `json:"pending"`
}

type jobBatchAdmissionParsed struct {
	nowMs         int64
	tenant        string
	maxQueued     int64
	maxActive     int64
	base          string
	items         []jobBatchScriptItem
	matrixGroups  []jobBatchMatrixScriptGroup
	depOffset     int
	depCount      int
	lineageOffset int
	matrixOffset  int
}

func parseNonNegInt(raw string) (int64, bool) {
	v, err := strconv.ParseInt(raw, 10, 64)
	return v, err == nil && v >= 0
}

func validJobBatchKeys(keys []string) (string, bool) {
	base, ok := poolShapeBase(keys[0], ":idx")
	if !ok || keys[1] != base+":adm" || keys[2] != base+":adm_members" || keys[3] != base+":idx:deps_waiting" {
		return "", false
	}
	return base, true
}

func parseJobBatchAdmissionInput(keys, args []string) (jobBatchAdmissionParsed, *ReplyError) {
	if (len(args) != 5 && len(args) != 6) || len(keys) < 12 || args[1] == "" {
		return jobBatchAdmissionParsed{}, ErrReply("ERR_BAD_INPUT")
	}
	nowMs, err := strconv.ParseInt(args[0], 10, 64)
	maxQueued, okQ := parseNonNegInt(args[2])
	maxActive, okA := parseNonNegInt(args[3])
	base, ok := validJobBatchKeys(keys)
	if err != nil || !okQ || !okA || !ok {
		return jobBatchAdmissionParsed{}, ErrReply("ERR_BAD_INPUT")
	}
	var items []jobBatchScriptItem
	if err := json.Unmarshal([]byte(args[4]), &items); err != nil || len(items) == 0 || len(items) > 64 {
		return jobBatchAdmissionParsed{}, ErrReply("ERR_BAD_INPUT")
	}
	var matrixGroups []jobBatchMatrixScriptGroup
	matrixTail := 0
	if len(args) == 6 && args[5] != "" {
		if err := json.Unmarshal([]byte(args[5]), &matrixGroups); err != nil || len(matrixGroups) == 0 || len(matrixGroups) > 64 {
			return jobBatchAdmissionParsed{}, ErrReply("ERR_BAD_INPUT")
		}
		matrixTail = 1 + len(matrixGroups)
	}
	depOffset := 4 + len(items)*8
	if len(keys) < depOffset+matrixTail || (len(keys)-depOffset-matrixTail)%2 != 0 {
		return jobBatchAdmissionParsed{}, ErrReply("ERR_BAD_INPUT")
	}
	depCount := (len(keys) - depOffset - matrixTail) / 2
	return jobBatchAdmissionParsed{
		nowMs: nowMs, tenant: args[1], maxQueued: maxQueued, maxActive: maxActive,
		base: base, items: items, matrixGroups: matrixGroups,
		depOffset: depOffset, depCount: depCount, lineageOffset: depOffset + depCount,
		matrixOffset: depOffset + depCount*2,
	}, nil
}

func validateJobBatchAdmissionKeys(f *Server, keys []string, in jobBatchAdmissionParsed) *ReplyError {
	downPrefix := in.base + ":dep:down:"
	lineagePrefix := in.base + ":dep:lineage:"
	for j := range in.depCount {
		downKey, lineageKey := keys[in.depOffset+j], keys[in.lineageOffset+j]
		if !validNonEmptyPrefix(downKey, downPrefix) || lineageKey != lineagePrefix+downKey[len(downPrefix):] {
			return ErrReply("ERR_BAD_INPUT")
		}
	}
	seen := make(map[string]struct{}, len(in.items))
	for i, item := range in.items {
		if rerr := validateJobBatchItem(f, keys, in, i, item, seen); rerr != nil {
			return rerr
		}
	}
	return validateJobBatchMatrixKeys(keys, in)
}

func validateJobBatchMatrixKeys(keys []string, in jobBatchAdmissionParsed) *ReplyError {
	if len(in.matrixGroups) == 0 {
		return nil
	}
	if keys[in.matrixOffset] != in.base+":idx:matrix_active" {
		return ErrReply("ERR_BAD_INPUT")
	}
	seenGroups := make(map[string]struct{}, len(in.matrixGroups))
	for g, grp := range in.matrixGroups {
		if grp.GroupID == "" || len(grp.Members) == 0 || grp.MaxParallel < 0 || (grp.FailFast != 0 && grp.FailFast != 1) {
			return ErrReply("ERR_BAD_INPUT")
		}
		if _, dup := seenGroups[grp.GroupID]; dup {
			return ErrReply("ERR_BAD_INPUT")
		}
		seenGroups[grp.GroupID] = struct{}{}
		if keys[in.matrixOffset+1+g] != in.base+":matrix:"+grp.GroupID {
			return ErrReply("ERR_BAD_INPUT")
		}
	}
	return nil
}

func validateJobBatchItem(f *Server, keys []string, in jobBatchAdmissionParsed, i int, item jobBatchScriptItem, seen map[string]struct{}) *ReplyError {
	if item.ID == "" || item.Payload == "" {
		return ErrReply("ERR_BAD_INPUT")
	}
	if _, dup := seen[item.ID]; dup {
		return ErrReply("ERR_BAD_INPUT")
	}
	seen[item.ID] = struct{}{}
	kbase := 4 + i*8
	if keys[kbase] != in.base+":ent:"+item.ID || keys[kbase+1] != in.base+":life:"+item.ID {
		return ErrReply("ERR_BAD_INPUT")
	}
	for _, dk := range item.DepKeys {
		if dk < 1 || dk > in.depCount {
			return ErrReply("ERR_BAD_INPUT")
		}
	}
	if _, exists := f.DB[keys[kbase]]; exists {
		return ErrReply("ERR_ALREADY_EXISTS")
	}
	return nil
}

func mirrorControlJobBatchAdmission(f *Server, keys, args []string) (any, *ReplyError) {
	in, rerr := parseJobBatchAdmissionInput(keys, args)
	if rerr != nil {
		return nil, rerr
	}
	if rerr := validateJobBatchAdmissionKeys(f, keys, in); rerr != nil {
		return nil, rerr
	}
	n := len(in.items)
	tenantJSON, _ := json.Marshal(in.tenant)
	tenantKey := string(tenantJSON)
	adm := f.Hash(keys[1])
	curQueued, curActive := atoi(adm[tenantKey+":queued"]), atoi(adm[tenantKey+":active"])
	if (in.maxActive > 0 && curActive >= in.maxActive) || (in.maxQueued > 0 && curQueued+int64(n) > in.maxQueued) {
		return nil, ErrReply("ERR_QUOTA_EXCEEDED")
	}
	members := f.Hash(keys[2])
	for i, item := range in.items {
		writeJobBatchItem(f, keys, members, tenantKey, in, i, item)
	}
	adm[tenantKey+":queued"] = strconv.FormatInt(curQueued+int64(n), 10)
	for g, grp := range in.matrixGroups {
		gh := f.Hash(keys[in.matrixOffset+1+g])
		gh["members"] = marshalFakeIDList(grp.Members)
		gh["fail_fast"] = strconv.Itoa(grp.FailFast)
		gh["max_parallel"] = strconv.FormatInt(grp.MaxParallel, 10)
		gh["active"] = marshalFakeIDList(grp.Active)
		gh["pending"] = marshalFakeIDList(grp.Pending)
		if grp.FailFast == 1 || grp.MaxParallel > 0 {
			f.ZSet(keys[in.matrixOffset])[grp.GroupID] = 0
		}
	}
	return int64(n), nil
}

func writeJobBatchItem(f *Server, keys []string, members map[string]string, tenantKey string, in jobBatchAdmissionParsed, i int, item jobBatchScriptItem) {
	kbase := 4 + i*8
	life := f.Hash(keys[kbase+1])
	gen := atoi(life["value"]) + 1
	life["value"] = strconv.FormatInt(gen, 10)
	ent := f.Hash(keys[kbase])
	ent["id"] = item.ID
	ent["rev"] = "1"
	ent["generation"] = strconv.FormatInt(gen, 10)
	ent["payload"] = item.Payload
	ent["created_ms"] = strconv.FormatInt(in.nowMs, 10)
	ent["updated_ms"] = strconv.FormatInt(in.nowMs, 10)
	f.ZSet(keys[0])[item.ID] = 0
	members[tenantKey+":"+item.ID] = "queued"
	for _, idxKey := range keys[kbase+2 : kbase+8] {
		if !strings.HasSuffix(idxKey, ":none") {
			f.ZSet(idxKey)[item.ID] = 0
		}
	}
	if len(item.DepKeys) > 0 {
		f.ZSet(keys[3])[item.ID] = 0
		for _, dk := range item.DepKeys {
			f.ZSet(keys[in.depOffset+dk-1])[item.ID] = 0
			f.ZSet(keys[in.lineageOffset+dk-1])[item.ID] = 0
		}
	}
}

func mirrorControlJobDepsRegister(f *Server, keys, args []string) (any, *ReplyError) {
	if len(keys) < 5 || len(keys) > 67 || (len(keys)-3)%2 != 0 || len(args) != 1 {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	jobID := args[0]
	base, ok := poolShapeBase(keys[0], ":idx")
	if !ok || jobID == "" || keys[1] != base+":ent:"+jobID || keys[2] != base+":idx:deps_waiting" {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	if rerr := validateJobDepsRegisterKeys(base, keys); rerr != nil {
		return nil, rerr
	}
	raw, exists := fakeGet(f, keys[1], "payload")
	if !exists {
		return nil, ErrReply("ERR_NOT_FOUND")
	}
	var decoded struct {
		State string `json:"state"`
	}
	if err := json.Unmarshal([]byte(raw), &decoded); err != nil {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	if decoded.State != "queued" {
		return int64(0), nil
	}
	for i := 3; i < len(keys); i++ {
		f.ZSet(keys[i])[jobID] = 0
	}
	f.ZSet(keys[2])[jobID] = 0
	return int64(1), nil
}

func validateJobDepsRegisterKeys(base string, keys []string) *ReplyError {
	downPrefix := base + ":dep:down:"
	lineagePrefix := base + ":dep:lineage:"
	depCount := (len(keys) - 3) / 2
	for i := range depCount {
		downKey, lineageKey := keys[3+i], keys[3+depCount+i]
		if !validNonEmptyPrefix(downKey, downPrefix) || lineageKey != lineagePrefix+downKey[len(downPrefix):] {
			return ErrReply("ERR_BAD_INPUT")
		}
	}
	return nil
}

func mirrorControlJobDepsPrune(f *Server, keys, args []string) (any, *ReplyError) {
	if len(keys) < 3 || len(keys) > 35 || len(args) != 2 {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	jobID, force := args[0], args[1]
	base, ok := poolShapeBase(keys[0], ":idx")
	if !ok || jobID == "" || (force != "0" && force != "1") || keys[1] != base+":ent:"+jobID || keys[2] != base+":idx:deps_waiting" {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	downPrefix := base + ":dep:down:"
	for i := 3; i < len(keys); i++ {
		if !validNonEmptyPrefix(keys[i], downPrefix) {
			return nil, ErrReply("ERR_BAD_INPUT")
		}
	}
	if force == "1" || !isQueuedJobEntity(f, keys[1]) {
		return removeJobDepsWaiting(f, keys, jobID), nil
	}
	return int64(0), nil
}

func isQueuedJobEntity(f *Server, key string) bool {
	raw, ok := fakeGet(f, key, "payload")
	if !ok {
		return false
	}
	var decoded struct {
		State string `json:"state"`
	}
	return json.Unmarshal([]byte(raw), &decoded) == nil && decoded.State == "queued"
}

func removeJobDepsWaiting(f *Server, keys []string, jobID string) int64 {
	for i := 3; i < len(keys); i++ {
		if z := f.ZSets[keys[i]]; z != nil {
			delete(z, jobID)
		}
	}
	z := f.ZSets[keys[2]]
	if z == nil {
		return 0
	}
	if _, exists := z[jobID]; !exists {
		return 0
	}
	delete(z, jobID)
	return 1
}

func mirrorPoolBacklogBase(keys []string, tenantID string) (string, bool) {
	if len(keys) != 5 {
		return "", false
	}
	base, ok := strings.CutSuffix(keys[0], ":backlog")
	if !ok || !strings.HasPrefix(base, "{") || !strings.HasSuffix(base, "}") {
		return "", false
	}
	if keys[1] != base+":backlog:enqueued" || keys[2] != base+":backlog:tenants" ||
		keys[3] != base+":backlog:tenant:"+tenantID || keys[4] != base+":backlog:preempt" {
		return "", false
	}
	return base, true
}

func mirrorPoolBacklogEnqueue(f *Server, keys, args []string) (any, *ReplyError) {
	if len(keys) != 5 || len(args) != 5 {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	nowMs, err1 := strconv.ParseInt(args[0], 10, 64)
	jobID, tenantID := args[1], args[2]
	score, err2 := strconv.ParseInt(args[3], 10, 64)
	front := args[4]
	if err1 != nil || err2 != nil || jobID == "" || tenantID == "" || (front != "0" && front != "1") {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	if _, ok := mirrorPoolBacklogBase(keys, tenantID); !ok {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	enqHash := f.Hash(keys[1])
	_, existed := enqHash[jobID]
	f.ZSet(keys[0])[jobID] = score
	f.ZSet(keys[3])[jobID] = score
	if front == "1" {
		f.Hash(keys[4])["front:"+jobID] = "1"
	}
	if existed {
		return int64(0), nil
	}
	enqHash[jobID] = strconv.FormatInt(nowMs, 10)
	tenantsHash := f.Hash(keys[2])
	cur, _ := strconv.ParseInt(tenantsHash[tenantID], 10, 64)
	tenantsHash[tenantID] = strconv.FormatInt(cur+1, 10)
	return int64(1), nil
}

func mirrorPoolBacklogRemove(f *Server, keys, args []string) (any, *ReplyError) {
	if len(keys) != 5 || len(args) != 2 || args[0] == "" || args[1] == "" {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	jobID, tenantID := args[0], args[1]
	if _, ok := mirrorPoolBacklogBase(keys, tenantID); !ok {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	hadEnq := deleteHashEntry(f.DB[keys[1]], jobID)
	hadZ := deleteZSetEntry(f.ZSets[keys[0]], jobID)
	deleteZSetEntry(f.ZSets[keys[3]], jobID)
	deleteHashEntry(f.DB[keys[4]], "front:"+jobID)
	if !hadEnq && !hadZ {
		return int64(0), nil
	}
	tenantsHash := f.Hash(keys[2])
	cur, _ := strconv.ParseInt(tenantsHash[tenantID], 10, 64)
	if cur-1 <= 0 {
		delete(tenantsHash, tenantID)
	} else {
		tenantsHash[tenantID] = strconv.FormatInt(cur-1, 10)
	}
	return int64(1), nil
}

func deleteHashEntry(h map[string]string, key string) bool {
	if h == nil {
		return false
	}
	if _, ok := h[key]; !ok {
		return false
	}
	delete(h, key)
	return true
}

func deleteZSetEntry(z map[string]int64, key string) bool {
	if z == nil {
		return false
	}
	if _, ok := z[key]; !ok {
		return false
	}
	delete(z, key)
	return true
}

func mirrorPoolBacklogPreempt(f *Server, keys, args []string) (any, *ReplyError) {
	if len(keys) != 1 || len(args) != 2 || args[0] == "" || args[1] == "" {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	base, ok := strings.CutSuffix(keys[0], ":backlog:preempt")
	if !ok || !strings.HasPrefix(base, "{") || !strings.HasSuffix(base, "}") {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	h := f.Hash(keys[0])
	if _, exists := h[args[0]]; exists {
		return int64(0), nil
	}
	h[args[0]] = args[1]
	return int64(1), nil
}

func marshalFakeIDList(ids []string) string {
	if len(ids) == 0 {
		return "[]"
	}
	raw, _ := json.Marshal(ids)
	return string(raw)
}

func decodeFakeIDList(raw string) ([]string, bool) {
	if raw == "" {
		return []string{}, true
	}
	var ids []string
	if err := json.Unmarshal([]byte(raw), &ids); err != nil {
		return nil, false
	}
	if ids == nil {
		return []string{}, true
	}
	return ids, true
}

func filterFakeTerminalIDs(ids []string, termSet map[string]struct{}) []string {
	out := make([]string, 0, len(ids))
	for _, id := range ids {
		if _, done := termSet[id]; !done {
			out = append(out, id)
		}
	}
	return out
}

func mirrorControlJobMatrixReconcile(f *Server, keys, args []string) (any, *ReplyError) {
	if len(keys) != 3 || len(args) != 3 {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	groupID, terminalJSON, prune := args[0], args[1], args[2]
	base, ok := poolShapeBase(keys[0], ":idx")
	if !ok || groupID == "" || terminalJSON == "" || (prune != "0" && prune != "1") ||
		keys[1] != base+":matrix:"+groupID || keys[2] != base+":idx:matrix_active" {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	var terminalList []string
	if err := json.Unmarshal([]byte(terminalJSON), &terminalList); err != nil {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	if _, exists := f.DB[keys[1]]; !exists {
		if prune == "1" {
			delete(f.ZSet(keys[2]), groupID)
		}
		return "[]", nil
	}
	termSet := make(map[string]struct{}, len(terminalList))
	for _, id := range terminalList {
		if id == "" {
			return nil, ErrReply("ERR_BAD_INPUT")
		}
		termSet[id] = struct{}{}
	}
	return applyMatrixReconcile(f, keys, groupID, prune, termSet)
}

func applyMatrixReconcile(f *Server, keys []string, groupID, prune string, termSet map[string]struct{}) (any, *ReplyError) {
	gh := f.Hash(keys[1])
	maxParallel := atoi(gh["max_parallel"])
	active, okA := decodeFakeIDList(gh["active"])
	pending, okP := decodeFakeIDList(gh["pending"])
	if !okA || !okP {
		return nil, ErrReply("ERR_CONCURRENCY_CONFLICT")
	}
	nextActive := filterFakeTerminalIDs(active, termSet)
	nextPending := filterFakeTerminalIDs(pending, termSet)
	var promoted []string
	if prune != "1" && maxParallel > 0 {
		for int64(len(nextActive)) < maxParallel && len(nextPending) > 0 {
			promoted = append(promoted, nextPending[0])
			nextActive = append(nextActive, nextPending[0])
			nextPending = nextPending[1:]
		}
	}
	gh["active"] = marshalFakeIDList(nextActive)
	gh["pending"] = marshalFakeIDList(nextPending)
	if prune == "1" {
		delete(f.ZSet(keys[2]), groupID)
	}
	return marshalFakeIDList(promoted), nil
}
