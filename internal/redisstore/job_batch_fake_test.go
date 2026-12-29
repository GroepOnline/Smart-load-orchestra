package redisstore

import (
	"encoding/json"
	"strconv"
	"strings"
)

var _ = func() bool {
	controlScriptImpls["control_job_batch_admission"] = mirrorControlJobBatchAdmission
	return true
}()

func validateControlJobBatchDepKeys(keys []string, base string, depOffset, depCount, lineageOffset int) *replyError {
	downPrefix := base + ":dep:down:"
	lineagePrefix := base + ":dep:lineage:"
	for j := range depCount {
		downKey := keys[depOffset+j]
		lineageKey := keys[lineageOffset+j]
		if !strings.HasPrefix(downKey, downPrefix) || len(downKey) <= len(downPrefix) {
			return errReply("ERR_BAD_INPUT")
		}
		upID := downKey[len(downPrefix):]
		if lineageKey != lineagePrefix+upID {
			return errReply("ERR_BAD_INPUT")
		}
	}
	return nil
}

func validateControlJobBatchItems(f *fakeServer, keys []string, base string, items []jobBatchScriptItem, depCount int) *replyError {
	seen := make(map[string]struct{}, len(items))
	for i, item := range items {
		if item.ID == "" || item.Payload == "" {
			return errReply("ERR_BAD_INPUT")
		}
		if _, dup := seen[item.ID]; dup {
			return errReply("ERR_BAD_INPUT")
		}
		seen[item.ID] = struct{}{}
		kbase := 4 + i*8
		if keys[kbase] != base+":ent:"+item.ID || keys[kbase+1] != base+":life:"+item.ID {
			return errReply("ERR_BAD_INPUT")
		}
		for _, dk := range item.DepKeys {
			if dk < 1 || dk > depCount {
				return errReply("ERR_BAD_INPUT")
			}
		}
		if _, exists := f.db[keys[kbase]]; exists {
			return errReply("ERR_ALREADY_EXISTS")
		}
	}
	return nil
}

func commitControlJobBatchItems(f *fakeServer, keys []string, items []jobBatchScriptItem, tenantKey string, nowMs int64, depOffset, lineageOffset int) {
	members := f.hash(keys[2])
	for i, item := range items {
		kbase := 4 + i*8
		life := f.hash(keys[kbase+1])
		gen := atoi(life["value"]) + 1
		life["value"] = strconv.FormatInt(gen, 10)
		ent := f.hash(keys[kbase])
		ent["id"] = item.ID
		ent["rev"] = "1"
		ent["generation"] = strconv.FormatInt(gen, 10)
		ent["payload"] = item.Payload
		ent["created_ms"] = strconv.FormatInt(nowMs, 10)
		ent["updated_ms"] = strconv.FormatInt(nowMs, 10)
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
				f.zset(keys[depOffset+dk-1])[item.ID] = 0
				f.zset(keys[lineageOffset+dk-1])[item.ID] = 0
			}
		}
	}
}

func mirrorControlJobBatchAdmission(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(args) != 5 || len(keys) < 12 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	nowMs, err := strconv.ParseInt(args[0], 10, 64)
	if err != nil {
		return nil, errReply("ERR_BAD_INPUT")
	}
	tenant := args[1]
	maxQueued, errQ := strconv.ParseInt(args[2], 10, 64)
	maxActive, errA := strconv.ParseInt(args[3], 10, 64)
	if tenant == "" || errQ != nil || maxQueued < 0 || errA != nil || maxActive < 0 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	base, ok := poolShapeBase(keys[0], ":idx")
	if !ok || keys[1] != base+":adm" || keys[2] != base+":adm_members" || keys[3] != base+":idx:deps_waiting" {
		return nil, errReply("ERR_BAD_INPUT")
	}
	var items []jobBatchScriptItem
	if err := json.Unmarshal([]byte(args[4]), &items); err != nil || len(items) == 0 || len(items) > 64 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	n := len(items)
	depOffset := 4 + n*8
	if len(keys) < depOffset || (len(keys)-depOffset)%2 != 0 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	depCount := (len(keys) - depOffset) / 2
	lineageOffset := depOffset + depCount
	if rep := validateControlJobBatchDepKeys(keys, base, depOffset, depCount, lineageOffset); rep != nil {
		return nil, rep
	}
	if rep := validateControlJobBatchItems(f, keys, base, items, depCount); rep != nil {
		return nil, rep
	}
	tenantJSON, _ := json.Marshal(tenant)
	tenantKey := string(tenantJSON)
	adm := f.hash(keys[1])
	curQueued := atoi(adm[tenantKey+":queued"])
	curActive := atoi(adm[tenantKey+":active"])
	if (maxActive > 0 && curActive >= maxActive) || (maxQueued > 0 && curQueued+int64(n) > maxQueued) {
		return nil, errReply("ERR_QUOTA_EXCEEDED")
	}
	commitControlJobBatchItems(f, keys, items, tenantKey, nowMs, depOffset, lineageOffset)
	adm[tenantKey+":queued"] = strconv.FormatInt(curQueued+int64(n), 10)
	return int64(n), nil
}
