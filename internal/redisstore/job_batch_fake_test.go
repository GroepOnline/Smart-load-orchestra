package redisstore

import (
	"encoding/json"
	"strconv"
	"strings"
)

func init() {
	controlScriptImpls["control_job_batch_admission"] = mirrorControlJobBatchAdmission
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
	depOffset     int
	depCount      int
	lineageOffset int
}

func parseJobBatchAdmissionInput(keys, args []string) (jobBatchAdmissionParsed, *replyError) {
	if len(args) != 5 || len(keys) < 12 {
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
	depOffset := 4 + len(items)*8
	if len(keys) < depOffset || (len(keys)-depOffset)%2 != 0 {
		return jobBatchAdmissionParsed{}, errReply("ERR_BAD_INPUT")
	}
	depCount := (len(keys) - depOffset) / 2
	return jobBatchAdmissionParsed{
		nowMs:         nowMs,
		tenant:        tenant,
		maxQueued:     maxQueued,
		maxActive:     maxActive,
		base:          base,
		items:         items,
		depOffset:     depOffset,
		depCount:      depCount,
		lineageOffset: depOffset + depCount,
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
	return int64(n), nil
}
