package redisstore

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
)

func mirrorControlJobBatchCreate(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(args) != 4 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	nowMs := atoi(args[0])
	tenant := args[1]
	maxQueued := atoi(args[2])
	if tenant == "" || maxQueued < 0 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	var items []jobBatchScriptItem
	if err := json.Unmarshal([]byte(args[3]), &items); err != nil || len(items) == 0 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	count := len(items)
	depKeysStart := 5 + count*8 // 0-based index corresponding to Lua 1-based 6+count*8
	if len(keys) < depKeysStart {
		return nil, errReply("ERR_BAD_INPUT")
	}
	base, ok := poolShapeBase(keys[0], ":idx")
	if !ok ||
		keys[1] != base+":adm" ||
		keys[2] != base+":adm_members" ||
		keys[3] != base+":idx:deps_waiting" ||
		keys[4] != base+":idx:state:queued" {
		return nil, errReply("ERR_BAD_INPUT")
	}
	downPrefix := base + ":dep:down:"
	for k := depKeysStart; k < len(keys); k++ {
		if !strings.HasPrefix(keys[k], downPrefix) || len(keys[k]) <= len(downPrefix) {
			return nil, errReply("ERR_BAD_INPUT")
		}
	}
	seen := make(map[string]struct{}, count)
	for i, item := range items {
		if item.ID == "" || item.Payload == "" {
			return nil, errReply("ERR_BAD_INPUT")
		}
		if _, dup := seen[item.ID]; dup {
			return nil, errReply("ERR_BAD_INPUT")
		}
		seen[item.ID] = struct{}{}
		b := 5 + i*8
		if keys[b] != base+":ent:"+item.ID || keys[b+1] != base+":life:"+item.ID {
			return nil, errReply("ERR_BAD_INPUT")
		}
		if _, exists := f.db[keys[b]]; exists {
			return nil, errReply("ERR_ALREADY_EXISTS")
		}
		if keys[b+7] != base+":pr-cancel:none" {
			if _, active := f.db[keys[b+7]]; active {
				return nil, errReply("ERR_STATE_CONFLICT")
			}
		}
		for _, idx := range item.DepKeyIndices {
			if idx < depKeysStart+1 || idx > len(keys) {
				return nil, errReply("ERR_BAD_INPUT")
			}
		}
	}
	tenantKey := fmt.Sprintf("%d:%s", len(tenant), tenant)
	adm := f.hash(keys[1])
	curQueued := atoi(adm[tenantKey+":queued"])
	if maxQueued > 0 && curQueued+int64(count) > maxQueued {
		return nil, errReply("ERR_QUOTA_EXCEEDED")
	}
	members := f.hash(keys[2])
	for i, item := range items {
		b := 5 + i*8
		life := f.hash(keys[b+1])
		gen := atoi(life["value"]) + 1
		life["value"] = strconv.FormatInt(gen, 10)
		ent := f.hash(keys[b])
		ent["id"] = item.ID
		ent["rev"] = "1"
		ent["generation"] = strconv.FormatInt(gen, 10)
		ent["payload"] = item.Payload
		ent["created_ms"] = strconv.FormatInt(nowMs, 10)
		ent["updated_ms"] = strconv.FormatInt(nowMs, 10)
		f.zset(keys[0])[item.ID] = 0
		members[tenantKey+":"+item.ID] = "queued"
		f.zset(keys[4])[item.ID] = 0
		for _, idxPos := range []struct {
			key    string
			suffix string
		}{
			{keys[b+2], ":idx:pr:none"},
			{keys[b+3], ":idx:dedupe:none"},
			{keys[b+4], ":idx:tenant:none"},
			{keys[b+5], ":idx:repo:none"},
			{keys[b+6], ":idx:pool:none"},
		} {
			if idxPos.key != base+idxPos.suffix {
				f.zset(idxPos.key)[item.ID] = 0
			}
		}
		if len(item.DepKeyIndices) > 0 {
			for _, depIdx := range item.DepKeyIndices {
				f.zset(keys[depIdx-1])[item.ID] = 0
			}
			f.zset(keys[3])[item.ID] = 0
		}
	}
	adm[tenantKey+":queued"] = strconv.FormatInt(curQueued+int64(count), 10)
	return int64(count), nil
}
