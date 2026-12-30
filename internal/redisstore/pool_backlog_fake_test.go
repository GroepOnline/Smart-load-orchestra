package redisstore

import (
	"strconv"
	"strings"
)

func mirrorPoolBacklogBase(keys []string, tenantID string) (string, bool) {
	if len(keys) != 5 {
		return "", false
	}
	base, ok := strings.CutSuffix(keys[0], ":backlog")
	if !ok || !strings.HasPrefix(base, "{") || !strings.HasSuffix(base, "}") {
		return "", false
	}
	if keys[1] != base+":backlog:enqueued" ||
		keys[2] != base+":backlog:tenants" ||
		keys[3] != base+":backlog:tenant:"+tenantID ||
		keys[4] != base+":backlog:preempt" {
		return "", false
	}
	return base, true
}

func mirrorPoolBacklogEnqueue(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(keys) != 5 || len(args) != 5 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	nowMs, err := strconv.ParseInt(args[0], 10, 64)
	if err != nil {
		return nil, errReply("ERR_BAD_INPUT")
	}
	jobID, tenantID := args[1], args[2]
	score, err := strconv.ParseInt(args[3], 10, 64)
	if err != nil || jobID == "" || tenantID == "" {
		return nil, errReply("ERR_BAD_INPUT")
	}
	front := args[4]
	if front != "0" && front != "1" {
		return nil, errReply("ERR_BAD_INPUT")
	}
	if _, ok := mirrorPoolBacklogBase(keys, tenantID); !ok {
		return nil, errReply("ERR_BAD_INPUT")
	}

	enqHash := f.hash(keys[1])
	_, existed := enqHash[jobID]
	f.zset(keys[0])[jobID] = score
	f.zset(keys[3])[jobID] = score
	if front == "1" {
		f.hash(keys[4])["front:"+jobID] = "1"
	}
	if existed {
		return int64(0), nil
	}
	enqHash[jobID] = strconv.FormatInt(nowMs, 10)
	tenantsHash := f.hash(keys[2])
	cur, _ := strconv.ParseInt(tenantsHash[tenantID], 10, 64)
	tenantsHash[tenantID] = strconv.FormatInt(cur+1, 10)
	return int64(1), nil
}

func mirrorPoolBacklogRemove(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(keys) != 5 || len(args) != 2 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	jobID, tenantID := args[0], args[1]
	if jobID == "" || tenantID == "" {
		return nil, errReply("ERR_BAD_INPUT")
	}
	if _, ok := mirrorPoolBacklogBase(keys, tenantID); !ok {
		return nil, errReply("ERR_BAD_INPUT")
	}

	var hadEnq, hadZ bool
	if h := f.db[keys[1]]; h != nil {
		if _, ok := h[jobID]; ok {
			delete(h, jobID)
			hadEnq = true
		}
	}
	if z := f.zsets[keys[0]]; z != nil {
		if _, ok := z[jobID]; ok {
			delete(z, jobID)
			hadZ = true
		}
	}
	if z := f.zsets[keys[3]]; z != nil {
		delete(z, jobID)
	}
	if h := f.db[keys[4]]; h != nil {
		delete(h, "front:"+jobID)
	}
	if !hadEnq && !hadZ {
		return int64(0), nil
	}
	tenantsHash := f.hash(keys[2])
	cur, _ := strconv.ParseInt(tenantsHash[tenantID], 10, 64)
	if cur-1 <= 0 {
		delete(tenantsHash, tenantID)
	} else {
		tenantsHash[tenantID] = strconv.FormatInt(cur-1, 10)
	}
	return int64(1), nil
}

func mirrorPoolBacklogPreempt(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(keys) != 1 || len(args) != 2 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	field, payload := args[0], args[1]
	if field == "" || payload == "" {
		return nil, errReply("ERR_BAD_INPUT")
	}
	base, ok := strings.CutSuffix(keys[0], ":backlog:preempt")
	if !ok || !strings.HasPrefix(base, "{") || !strings.HasSuffix(base, "}") {
		return nil, errReply("ERR_BAD_INPUT")
	}
	h := f.hash(keys[0])
	if _, exists := h[field]; exists {
		return int64(0), nil
	}
	h[field] = payload
	return int64(1), nil
}
