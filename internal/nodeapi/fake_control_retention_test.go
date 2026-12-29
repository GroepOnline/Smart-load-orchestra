package nodeapi

import (
	"slices"
	"strconv"
	"strings"
)

func mirrorControlEventReap(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(args) < 4 || len(keys) != 3+(len(args)-3)*4 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	return int64(0), nil
}

func mirrorControlDecisionTraceReap(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(args) < 5 || len(keys) != 1+(len(args)-4)*2 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	return int64(0), nil
}

func mirrorControlWebhookDLQReap(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(keys) != 3 || len(args) != 3 || !validDLQKey(keys[0]) || keys[1] != keys[0]+":idx" || keys[2] != keys[0]+":idx:ready" {
		return nil, errReply("ERR_BAD_INPUT")
	}
	maxEntries, err := strconv.ParseInt(args[0], 10, 64)
	if err != nil || maxEntries < 0 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	batchSize, err := strconv.Atoi(args[2])
	if err != nil || batchSize < 1 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	zs := f.zset(keys[1])
	h := f.hash(keys[0])
	var evicted int64
	if args[1] != "" {
		var expired []string
		for m := range zs {
			if m < args[1] {
				expired = append(expired, m)
			}
		}
		slices.Sort(expired)
		if len(expired) > batchSize {
			expired = expired[:batchSize]
		}
		for _, m := range expired {
			delete(zs, m)
			if _, id, ok := strings.Cut(m, "|"); ok && id != "" {
				delete(h, id)
			}
			evicted++
		}
	}
	if evicted > 0 && len(h) == 0 {
		delete(f.db, keys[2])
	}
	return evicted, nil
}
