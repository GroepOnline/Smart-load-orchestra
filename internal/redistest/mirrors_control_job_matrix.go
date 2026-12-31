package redistest

import (
	"encoding/json"
	"strconv"
)

func writeJobBatchMatrixGroups(f *Server, keys []string, in jobBatchAdmissionParsed) {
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
