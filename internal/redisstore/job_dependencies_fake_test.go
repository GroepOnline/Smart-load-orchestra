package redisstore

import (
	"encoding/json"
	"strings"
)

func mirrorControlJobDepsRegister(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(keys) < 5 || len(keys) > 67 || (len(keys)-3)%2 != 0 || len(args) != 1 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	jobID := args[0]
	base, ok := poolShapeBase(keys[0], ":idx")
	if !ok || jobID == "" || keys[1] != base+":ent:"+jobID || keys[2] != base+":idx:deps_waiting" {
		return nil, errReply("ERR_BAD_INPUT")
	}
	downPrefix := base + ":dep:down:"
	lineagePrefix := base + ":dep:lineage:"
	depCount := (len(keys) - 3) / 2
	for i := 0; i < depCount; i++ {
		downKey := keys[3+i]
		lineageKey := keys[3+depCount+i]
		if !strings.HasPrefix(downKey, downPrefix) || len(downKey) <= len(downPrefix) {
			return nil, errReply("ERR_BAD_INPUT")
		}
		upID := downKey[len(downPrefix):]
		if lineageKey != lineagePrefix+upID {
			return nil, errReply("ERR_BAD_INPUT")
		}
	}
	ent := f.db[keys[1]]
	if ent == nil {
		return nil, errReply("ERR_NOT_FOUND")
	}
	raw, ok := ent["payload"]
	if !ok {
		return nil, errReply("ERR_NOT_FOUND")
	}
	var decoded struct {
		State string `json:"state"`
	}
	if err := json.Unmarshal([]byte(raw), &decoded); err != nil {
		return nil, errReply("ERR_BAD_INPUT")
	}
	if decoded.State != "queued" {
		return int64(0), nil
	}
	for i := 3; i < len(keys); i++ {
		f.zset(keys[i])[jobID] = 0
	}
	f.zset(keys[2])[jobID] = 0
	return int64(1), nil
}

func mirrorControlJobDepsPrune(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(keys) < 3 || len(keys) > 35 || len(args) != 2 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	jobID, force := args[0], args[1]
	if jobID == "" || (force != "0" && force != "1") {
		return nil, errReply("ERR_BAD_INPUT")
	}
	base, ok := poolShapeBase(keys[0], ":idx")
	if !ok || keys[1] != base+":ent:"+jobID || keys[2] != base+":idx:deps_waiting" {
		return nil, errReply("ERR_BAD_INPUT")
	}
	downPrefix := base + ":dep:down:"
	for i := 3; i < len(keys); i++ {
		if !strings.HasPrefix(keys[i], downPrefix) || len(keys[i]) <= len(downPrefix) {
			return nil, errReply("ERR_BAD_INPUT")
		}
	}
	remove := func() int64 {
		for i := 3; i < len(keys); i++ {
			if z := f.zsets[keys[i]]; z != nil {
				delete(z, jobID)
			}
		}
		z := f.zsets[keys[2]]
		if z == nil {
			return 0
		}
		if _, exists := z[jobID]; !exists {
			return 0
		}
		delete(z, jobID)
		return 1
	}
	if force == "1" {
		return remove(), nil
	}
	ent := f.db[keys[1]]
	if ent == nil {
		return remove(), nil
	}
	raw, ok := ent["payload"]
	if !ok {
		return remove(), nil
	}
	var decoded struct {
		State string `json:"state"`
	}
	if err := json.Unmarshal([]byte(raw), &decoded); err != nil || decoded.State != "queued" {
		return remove(), nil
	}
	return int64(0), nil
}
