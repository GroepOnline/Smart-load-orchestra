package redisstore

import (
	"encoding/json"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func validAttemptJobKey(key, base string) bool {
	prefix := base + ":idx:job:"
	return strings.HasPrefix(key, prefix) && len(key) > len(prefix)
}

func mirrorControlAttemptCreateLifecycle(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(keys) != 5 || len(args) != 4 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	id, isActive := args[1], args[3]
	if isActive != "0" && isActive != "1" {
		return nil, errReply("ERR_BAD_INPUT")
	}
	base, ok := poolShapeBase(keys[1], ":idx")
	if !ok || keys[2] != base+":life:"+id || !validAttemptJobKey(keys[3], base) || keys[4] != base+":idx:active" {
		return nil, errReply("ERR_BAD_INPUT")
	}
	res, rerr := mirrorControlEntityCreateLifecycle(f, keys[:3], args[:3])
	if rerr != nil {
		return nil, rerr
	}
	if keys[3] != base+":idx:job:none" {
		f.zset(keys[3])[id] = 0
	}
	if isActive == "1" {
		f.zset(keys[4])[id] = 0
	}
	return res, nil
}

func mirrorControlAttemptSave(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(keys) != 3 || len(args) != 5 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	id, isActive := args[1], args[4]
	if isActive != "0" && isActive != "1" {
		return nil, errReply("ERR_BAD_INPUT")
	}
	base, ok := poolShapeBase(keys[1], ":idx")
	if !ok || keys[2] != base+":idx:active" {
		return nil, errReply("ERR_BAD_INPUT")
	}
	res, rerr := mirrorControlEntitySave(f, keys[:2], args[:4])
	if rerr != nil {
		return nil, rerr
	}
	if isActive == "1" {
		f.zset(keys[2])[id] = 0
	} else {
		delete(f.zsets[keys[2]], id)
	}
	return res, nil
}

func mirrorControlAttemptSaveJournal(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(keys) != 7 || len(args) != 9 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	id, isActive := args[1], args[8]
	if isActive != "0" && isActive != "1" {
		return nil, errReply("ERR_BAD_INPUT")
	}
	base, ok := poolShapeBase(keys[1], ":idx")
	if !ok || keys[6] != base+":idx:active" {
		return nil, errReply("ERR_BAD_INPUT")
	}
	res, rerr := mirrorControlEntitySaveJournal(f, keys[:6], args[:8])
	if rerr != nil {
		return nil, rerr
	}
	if isActive == "1" {
		f.zset(keys[6])[id] = 0
	} else {
		delete(f.zsets[keys[6]], id)
	}
	return res, nil
}

func mirrorControlAttemptRemove(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(keys) != 4 || len(args) != 2 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	id := args[0]
	base, ok := poolShapeBase(keys[1], ":idx")
	if !ok || !validAttemptJobKey(keys[2], base) || keys[3] != base+":idx:active" {
		return nil, errReply("ERR_BAD_INPUT")
	}
	res, rerr := mirrorControlEntityRemove(f, keys[:2], args[:2])
	if rerr != nil {
		return nil, rerr
	}
	if keys[2] != base+":idx:job:none" {
		delete(f.zsets[keys[2]], id)
	}
	delete(f.zsets[keys[3]], id)
	return res, nil
}

func mirrorControlAttemptRemoveJournal(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(keys) != 8 || len(args) != 7 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	id := args[0]
	base, ok := poolShapeBase(keys[1], ":idx")
	if !ok || !validAttemptJobKey(keys[6], base) || keys[7] != base+":idx:active" {
		return nil, errReply("ERR_BAD_INPUT")
	}
	res, rerr := mirrorControlEntityRemoveJournal(f, keys[:6], args[:7])
	if rerr != nil {
		return nil, rerr
	}
	if keys[6] != base+":idx:job:none" {
		delete(f.zsets[keys[6]], id)
	}
	delete(f.zsets[keys[7]], id)
	return res, nil
}

func mirrorControlAttemptActiveIndexPrune(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(keys) < 1 || len(args) != len(keys)-1 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	base, ok := poolShapeBase(keys[0], ":idx:active")
	if !ok {
		return nil, errReply("ERR_BAD_INPUT")
	}
	if len(keys) == 1 {
		return int64(0), nil
	}
	for i := 1; i < len(keys); i++ {
		id := args[i-1]
		if id == "" || keys[i] != base+":ent:"+id {
			return nil, errReply("ERR_BAD_INPUT")
		}
	}
	var pruned int64
	z := f.zset(keys[0])
	for i := 1; i < len(keys); i++ {
		id := args[i-1]
		raw, exists := fakeGet(f, keys[i], "payload")
		stillActive := false
		if exists && raw != "" {
			var decoded struct {
				ID    string              `json:"id"`
				State domain.AttemptState `json:"state"`
			}
			if err := json.Unmarshal([]byte(raw), &decoded); err == nil && decoded.ID == id && decoded.State.IsActive() {
				stillActive = true
			}
		}
		if !stillActive {
			if _, present := z[id]; present {
				delete(z, id)
				pruned++
			}
		}
	}
	return pruned, nil
}
