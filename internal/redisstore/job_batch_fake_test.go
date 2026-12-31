package redisstore

import (
	"encoding/json"
	"strconv"
	"strings"
)

func init() {
	controlScriptImpls["control_job_batch_admission"] = mirrorControlJobBatchAdmission
	controlScriptImpls["control_job_matrix_reconcile"] = mirrorControlJobMatrixReconcile
	controlScriptImpls["pool_backlog_enqueue"] = mirrorPoolBacklogEnqueue
	controlScriptImpls["pool_backlog_remove"] = mirrorPoolBacklogRemove
	controlScriptImpls["pool_backlog_preempt"] = mirrorPoolBacklogPreempt
	for _, s := range ControlScripts {
		impl := controlScriptImpls[s.Name]
		if impl == nil {
			panic("redisstore: no fake mirror for control script " + s.Name)
		}
		shaToName[s.SHA] = s.Name
		scriptImpls[s.Name] = impl
	}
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

func parseJobBatchAdmissionInput(keys, args []string) (jobBatchAdmissionParsed, *replyError) {
	if (len(args) != 5 && len(args) != 6) || len(keys) < 12 {
		return jobBatchAdmissionParsed{}, errReply("ERR_BAD_INPUT")
	}
	nowMs, err := strconv.ParseInt(args[0], 10, 64)
	if err != nil {
		return jobBatchAdmissionParsed{}, errReply("ERR_BAD_INPUT")
	}
	tenant := args[1]
	maxQueued, errQ := strconv.ParseInt(args[2], 10, 64)
	maxActive, errA := strconv.ParseInt(args[3], 10, 64)
	if tenant == "" || errQ != nil || maxQueued < 0 || errA != nil || maxActive < 0 {
		return jobBatchAdmissionParsed{}, errReply("ERR_BAD_INPUT")
	}
	base, ok := poolShapeBase(keys[0], ":idx")
	if !ok || keys[1] != base+":adm" || keys[2] != base+":adm_members" || keys[3] != base+":idx:deps_waiting" {
		return jobBatchAdmissionParsed{}, errReply("ERR_BAD_INPUT")
	}
	var items []jobBatchScriptItem
	if err := json.Unmarshal([]byte(args[4]), &items); err != nil || len(items) == 0 || len(items) > 64 {
		return jobBatchAdmissionParsed{}, errReply("ERR_BAD_INPUT")
	}
	var matrixGroups []jobBatchMatrixScriptGroup
	matrixTail := 0
	if len(args) == 6 && args[5] != "" {
		if err := json.Unmarshal([]byte(args[5]), &matrixGroups); err != nil || len(matrixGroups) == 0 || len(matrixGroups) > 64 {
			return jobBatchAdmissionParsed{}, errReply("ERR_BAD_INPUT")
		}
		matrixTail = 1 + len(matrixGroups)
	}
	depOffset := 4 + len(items)*8
	if len(keys) < depOffset+matrixTail || (len(keys)-depOffset-matrixTail)%2 != 0 {
		return jobBatchAdmissionParsed{}, errReply("ERR_BAD_INPUT")
	}
	depCount := (len(keys) - depOffset - matrixTail) / 2
	return jobBatchAdmissionParsed{
		nowMs:         nowMs,
		tenant:        tenant,
		maxQueued:     maxQueued,
		maxActive:     maxActive,
		base:          base,
		items:         items,
		matrixGroups:  matrixGroups,
		depOffset:     depOffset,
		depCount:      depCount,
		lineageOffset: depOffset + depCount,
		matrixOffset:  depOffset + depCount*2,
	}, nil
}

func validateJobBatchAdmissionKeys(f *fakeServer, keys []string, in jobBatchAdmissionParsed) *replyError {
	downPrefix := in.base + ":dep:down:"
	lineagePrefix := in.base + ":dep:lineage:"
	for j := range in.depCount {
		downKey := keys[in.depOffset+j]
		lineageKey := keys[in.lineageOffset+j]
		if !strings.HasPrefix(downKey, downPrefix) || len(downKey) <= len(downPrefix) {
			return errReply("ERR_BAD_INPUT")
		}
		if lineageKey != lineagePrefix+downKey[len(downPrefix):] {
			return errReply("ERR_BAD_INPUT")
		}
	}
	seen := make(map[string]struct{}, len(in.items))
	for i, item := range in.items {
		if item.ID == "" || item.Payload == "" {
			return errReply("ERR_BAD_INPUT")
		}
		if _, dup := seen[item.ID]; dup {
			return errReply("ERR_BAD_INPUT")
		}
		seen[item.ID] = struct{}{}
		kbase := 4 + i*8
		if keys[kbase] != in.base+":ent:"+item.ID || keys[kbase+1] != in.base+":life:"+item.ID {
			return errReply("ERR_BAD_INPUT")
		}
		for _, dk := range item.DepKeys {
			if dk < 1 || dk > in.depCount {
				return errReply("ERR_BAD_INPUT")
			}
		}
		if _, exists := f.db[keys[kbase]]; exists {
			return errReply("ERR_ALREADY_EXISTS")
		}
	}
	if len(in.matrixGroups) > 0 {
		if keys[in.matrixOffset] != in.base+":idx:matrix_active" {
			return errReply("ERR_BAD_INPUT")
		}
		seenGroups := make(map[string]struct{}, len(in.matrixGroups))
		for g, grp := range in.matrixGroups {
			if grp.GroupID == "" || len(grp.Members) == 0 || grp.MaxParallel < 0 || (grp.FailFast != 0 && grp.FailFast != 1) {
				return errReply("ERR_BAD_INPUT")
			}
			if _, dup := seenGroups[grp.GroupID]; dup {
				return errReply("ERR_BAD_INPUT")
			}
			seenGroups[grp.GroupID] = struct{}{}
			if keys[in.matrixOffset+1+g] != in.base+":matrix:"+grp.GroupID {
				return errReply("ERR_BAD_INPUT")
			}
		}
	}
	return nil
}

func mirrorControlJobBatchAdmission(f *fakeServer, keys, args []string) (any, *replyError) {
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
	adm := f.hash(keys[1])
	curQueued := atoi(adm[tenantKey+":queued"])
	curActive := atoi(adm[tenantKey+":active"])
	if in.maxActive > 0 && curActive >= in.maxActive {
		return nil, errReply("ERR_QUOTA_EXCEEDED")
	}
	if in.maxQueued > 0 && curQueued+int64(n) > in.maxQueued {
		return nil, errReply("ERR_QUOTA_EXCEEDED")
	}
	members := f.hash(keys[2])
	for i, item := range in.items {
		kbase := 4 + i*8
		life := f.hash(keys[kbase+1])
		gen := atoi(life["value"]) + 1
		life["value"] = strconv.FormatInt(gen, 10)
		ent := f.hash(keys[kbase])
		ent["id"] = item.ID
		ent["rev"] = "1"
		ent["generation"] = strconv.FormatInt(gen, 10)
		ent["payload"] = item.Payload
		ent["created_ms"] = strconv.FormatInt(in.nowMs, 10)
		ent["updated_ms"] = strconv.FormatInt(in.nowMs, 10)
		f.zset(keys[0])[item.ID] = 0
		members[tenantKey+":"+item.ID] = "queued"
		for _, idxKey := range keys[kbase+2 : kbase+8] {
			if !strings.HasSuffix(idxKey, ":none") {
				f.zset(idxKey)[item.ID] = 0
			}
		}
		if len(item.DepKeys) > 0 {
			f.zset(keys[3])[item.ID] = 0
			for _, dk := range item.DepKeys {
				f.zset(keys[in.depOffset+dk-1])[item.ID] = 0
				f.zset(keys[in.lineageOffset+dk-1])[item.ID] = 0
			}
		}
	}
	adm[tenantKey+":queued"] = strconv.FormatInt(curQueued+int64(n), 10)
	for g, grp := range in.matrixGroups {
		gh := f.hash(keys[in.matrixOffset+1+g])
		gh["members"] = marshalFakeIDList(grp.Members)
		gh["fail_fast"] = strconv.Itoa(grp.FailFast)
		gh["max_parallel"] = strconv.FormatInt(grp.MaxParallel, 10)
		gh["active"] = marshalFakeIDList(grp.Active)
		gh["pending"] = marshalFakeIDList(grp.Pending)
		if grp.FailFast == 1 || grp.MaxParallel > 0 {
			f.zset(keys[in.matrixOffset])[grp.GroupID] = 0
		}
	}
	return int64(n), nil
}

func marshalFakeIDList(ids []string) string {
	if len(ids) == 0 {
		return "[]"
	}
	raw, _ := json.Marshal(ids)
	return string(raw)
}

func mirrorControlJobMatrixReconcile(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(keys) != 3 || len(args) != 3 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	groupID, terminalJSON, prune := args[0], args[1], args[2]
	if groupID == "" || terminalJSON == "" || (prune != "0" && prune != "1") {
		return nil, errReply("ERR_BAD_INPUT")
	}
	base, ok := poolShapeBase(keys[0], ":idx")
	if !ok || keys[1] != base+":matrix:"+groupID || keys[2] != base+":idx:matrix_active" {
		return nil, errReply("ERR_BAD_INPUT")
	}
	var terminalList []string
	if err := json.Unmarshal([]byte(terminalJSON), &terminalList); err != nil {
		return nil, errReply("ERR_BAD_INPUT")
	}
	if _, exists := f.db[keys[1]]; !exists {
		if prune == "1" {
			delete(f.zset(keys[2]), groupID)
		}
		return "[]", nil
	}
	termSet := make(map[string]struct{}, len(terminalList))
	for _, id := range terminalList {
		if id == "" {
			return nil, errReply("ERR_BAD_INPUT")
		}
		termSet[id] = struct{}{}
	}
	gh := f.hash(keys[1])
	maxParallel := atoi(gh["max_parallel"])
	active, err := decodeMatrixIDList(gh["active"])
	if err != nil {
		return nil, errReply("ERR_CONCURRENCY_CONFLICT")
	}
	pending, err := decodeMatrixIDList(gh["pending"])
	if err != nil {
		return nil, errReply("ERR_CONCURRENCY_CONFLICT")
	}
	nextActive := make([]string, 0, len(active))
	for _, id := range active {
		if _, done := termSet[id]; !done {
			nextActive = append(nextActive, id)
		}
	}
	nextPending := make([]string, 0, len(pending))
	for _, id := range pending {
		if _, done := termSet[id]; !done {
			nextPending = append(nextPending, id)
		}
	}
	var promoted []string
	if prune != "1" && maxParallel > 0 {
		for int64(len(nextActive)) < maxParallel && len(nextPending) > 0 {
			cand := nextPending[0]
			nextPending = nextPending[1:]
			nextActive = append(nextActive, cand)
			promoted = append(promoted, cand)
		}
	}
	gh["active"] = marshalFakeIDList(nextActive)
	gh["pending"] = marshalFakeIDList(nextPending)
	if prune == "1" {
		delete(f.zset(keys[2]), groupID)
	}
	return marshalFakeIDList(promoted), nil
}
