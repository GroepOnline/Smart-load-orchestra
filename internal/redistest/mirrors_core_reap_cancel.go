package redistest

import (
	"slices"
	"strconv"
	"strings"
)

type reapLeasesInput struct {
	base          string
	now           int64
	aids          []string
	sids          []string
	unaddressable []string
}

func parseReapLeasesInput(keys, args []string) (reapLeasesInput, *ReplyError) {
	if len(keys) < 3 || len(args) < 2 {
		return reapLeasesInput{}, ErrReply("ERR_BAD_INPUT")
	}
	n, err := strconv.Atoi(args[1])
	if err != nil || n < 0 || n > len(keys)-3 {
		return reapLeasesInput{}, ErrReply("ERR_BAD_INPUT")
	}
	m := len(keys) - 3 - n
	base, ok := poolShapeBase(keys[1], ":leases")
	if !ok || len(args) < 2+n+m || keys[0] != base+":ctr" || keys[2] != base+":budget_actions" {
		return reapLeasesInput{}, ErrReply("ERR_BAD_INPUT")
	}
	return reapLeasesInput{
		base:          base,
		now:           atoi(args[0]),
		aids:          args[2 : 2+n],
		sids:          args[2+n : 2+n+m],
		unaddressable: args[2+n+m:],
	}, nil
}

func mirrorReapLeases(f *Server, keys, args []string) (any, *ReplyError) {
	in, rerr := parseReapLeasesInput(keys, args)
	if rerr != nil {
		return nil, rerr
	}
	sysLeaseKeys, rerr := validateReapLeaseIDs(in.base, keys, in.aids, in.sids, in.unaddressable)
	if rerr != nil {
		return nil, rerr
	}
	reaped := []any{}
	for i, aid := range in.aids {
		if reapOneLease(f, keys, keys[i+3], sysLeaseKeys, aid, in.now) {
			reaped = append(reaped, aid)
		}
	}
	for _, member := range in.unaddressable {
		if exp, ok := f.ZSets[keys[1]][member]; ok && exp <= in.now {
			delete(f.ZSet(keys[1]), member)
		}
	}
	return reaped, nil
}

func validateReapLeaseIDs(base string, keys, aids, sids, unaddressable []string) (map[string]string, *ReplyError) {
	for i, aid := range aids {
		if !validID(aid) || keys[i+3] != base+":att:"+aid {
			return nil, ErrReply("ERR_BAD_INPUT")
		}
	}
	sysLeaseKeys := make(map[string]string, len(sids))
	for k, sid := range sids {
		kIdx := 3 + len(aids) + k
		if !validID(sid) || keys[kIdx] != base+":sys:"+sid+":leases" {
			return nil, ErrReply("ERR_BAD_INPUT")
		}
		sysLeaseKeys[sid] = keys[kIdx]
	}
	if slices.ContainsFunc(unaddressable, validID) {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	return sysLeaseKeys, nil
}

func reapOneLease(f *Server, keys []string, attKey string, sysLeaseKeys map[string]string, aid string, now int64) bool {
	exp, ok := f.ZSets[keys[1]][aid]
	if !ok || exp > now {
		return false
	}
	att := f.Hash(attKey)
	oldState := att["state"]
	holder := att["sys"]
	reaped := false
	switch oldState {
	case "offered":
		reapOfferedAttempt(f, keys[0], att, now)
		reaped = true
	case "claimed", "running":
		reapActiveAttempt(f, keys[0], att, now)
		reaped = true
	}
	if oldState == "offered" || ((oldState == "claimed" || oldState == "running") && att["budget_id"] != "") {
		att["budget_action"] = "release"
	}
	if oldState == "offered" || oldState == "claimed" || oldState == "running" {
		f.ZSet(keys[2])[aid] = now
	}
	delete(f.ZSet(keys[1]), aid)
	if sysKey, ok := sysLeaseKeys[holder]; ok && holder != "" {
		delete(f.ZSet(sysKey), aid)
	}
	return reaped
}

func reapOfferedAttempt(f *Server, ctrKey string, att map[string]string, now int64) {
	att["state"] = "cancelled"
	att["completed_ms"] = strconv.FormatInt(now, 10)
	att["outcome_reason"] = "accept_lease_expired"
	att["outcome_class"] = "cancelled"
	att["measured_usage"] = "0"
	att["revision"] = strconv.FormatInt(atoi(att["revision"])+1, 10)
	delete(att, "lease_exp")
	if att["capacity_reserved"] == "1" {
		ctr := f.Hash(ctrKey)
		reservedField := "reserved:" + att["sys"]
		if atoi(ctr[reservedField]) > 0 {
			ctr[reservedField] = strconv.FormatInt(atoi(ctr[reservedField])-1, 10)
		}
		delete(att, "capacity_reserved")
	}
}

func reapActiveAttempt(f *Server, ctrKey string, att map[string]string, now int64) {
	ctr := f.Hash(ctrKey)
	fence := atoi(ctr["seq"]) + 1
	ctr["seq"] = strconv.FormatInt(fence, 10)
	att["state"] = "reconciling"
	att["fence"] = strconv.FormatInt(fence, 10)
	att["reconciled_ms"] = strconv.FormatInt(now, 10)
	delete(att, "lease_exp")
	if atoi(ctr["inflight"]) > 0 {
		ctr["inflight"] = strconv.FormatInt(atoi(ctr["inflight"])-1, 10)
	}
}

func mirrorEnqueueBudgetAction(f *Server, keys, args []string) (any, *ReplyError) {
	if len(keys) != 1 || len(args) != 2 || !strings.HasSuffix(keys[0], ":budget_actions") ||
		!poolBasePattern.MatchString(strings.TrimSuffix(keys[0], ":budget_actions")) || !validID(args[0]) {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	due := atoi(args[1])
	if due < 0 {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	if current, ok := f.ZSet(keys[0])[args[0]]; !ok || due < current {
		f.ZSet(keys[0])[args[0]] = due
	}
	return int64(1), nil
}

func mirrorRequestAttemptCancellation(f *Server, keys, args []string) (any, *ReplyError) {
	if len(keys) != 3 || len(args) != 4 {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	now, aid, jobID, mode := atoi(args[0]), args[1], args[2], args[3]
	base, ok := poolShapeBase(keys[0], ":ctr")
	if !ok || (mode != "pending" && mode != "active") || aid == "" || jobID == "" ||
		keys[1] != base+":att:"+aid || keys[2] != base+":cancel_actions" {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	att, ok := f.DB[keys[1]]
	if !ok {
		return "missing", nil
	}
	return applyAttemptCancellation(f, keys[2], att, now, aid, jobID, mode)
}

func applyAttemptCancellation(f *Server, cancelKey string, att map[string]string, now int64, aid, jobID, mode string) (any, *ReplyError) {
	state, exists := att["state"]
	if !exists {
		if existingJob, hasJob := att["job"]; hasJob && existingJob != jobID {
			return nil, ErrReply("ERR_ATTEMPT_CONFLICT")
		}
		return "missing", nil
	}
	if att["job"] != jobID {
		return nil, ErrReply("ERR_ATTEMPT_CONFLICT")
	}
	if state == "succeeded" || state == "failed" || state == "cancelled" {
		return state, nil
	}
	if state != "offered" && state != "claimed" && state != "running" && state != "reconciling" {
		return nil, ErrReply("ERR_ATTEMPT_STATE")
	}
	if markCancellationFlags(att, mode) {
		f.ZSet(cancelKey)[aid] = now
	}
	return state, nil
}

func markCancellationFlags(att map[string]string, mode string) bool {
	if mode == "active" {
		if att["cancel_requested"] == "1" {
			return false
		}
		att["cancel_requested"] = "1"
		delete(att, "cancel_pending")
		att["revision"] = strconv.FormatInt(atoi(att["revision"])+1, 10)
		return true
	}
	if att["cancel_requested"] != "1" && att["cancel_pending"] != "1" {
		att["cancel_pending"] = "1"
		return true
	}
	return false
}

func mirrorCancelOfferedAttempt(f *Server, keys, args []string) (any, *ReplyError) {
	if len(keys) != 7 || len(args) != 4 {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	now, aid, jobID, sysID := atoi(args[0]), args[1], args[2], args[3]
	if !validCancelOfferedKeys(keys, aid, jobID, sysID) {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	att := f.Hash(keys[1])
	state, exists := att["state"]
	if !exists {
		return nil, ErrReply("ERR_NO_ATTEMPT")
	}
	if att["job"] != jobID {
		return nil, ErrReply("ERR_ATTEMPT_CONFLICT")
	}
	if state != "offered" {
		return state, nil
	}
	if holder := att["sys"]; holder != "" && holder != sysID {
		return nil, ErrReply("ERR_ATTEMPT_CONFLICT")
	}
	commitCancelOfferedAttempt(f, keys, att, now, aid)
	return "cancelled", nil
}

func validCancelOfferedKeys(keys []string, aid, jobID, sysID string) bool {
	base, ok := poolShapeBase(keys[0], ":ctr")
	return ok && aid != "" && jobID != "" && sysID != "" &&
		keys[1] == base+":att:"+aid && keys[2] == base+":leases" &&
		keys[3] == base+":budget_actions" && keys[4] == base+":cancel_actions" &&
		keys[5] == base+":sys:"+sysID+":offers" &&
		keys[6] == base+":sys:"+sysID+":leases"
}

func commitCancelOfferedAttempt(f *Server, keys []string, att map[string]string, now int64, aid string) {
	att["state"] = "cancelled"
	att["completed_ms"] = strconv.FormatInt(now, 10)
	att["outcome_reason"] = "canonical_job_cancelled"
	att["outcome_class"] = "cancelled"
	att["measured_usage"] = "0"
	att["budget_action"] = "release"
	att["revision"] = strconv.FormatInt(atoi(att["revision"])+1, 10)
	delete(att, "lease_exp")
	if att["capacity_reserved"] == "1" {
		if holder := att["sys"]; holder != "" {
			ctr := f.Hash(keys[0])
			key := "reserved:" + holder
			if reserved := atoi(ctr[key]); reserved > 0 {
				ctr[key] = strconv.FormatInt(reserved-1, 10)
			}
		}
		delete(att, "capacity_reserved")
	}
	delete(f.ZSet(keys[2]), aid)
	f.ZSet(keys[3])[aid] = now
	delete(f.ZSet(keys[4]), aid)
	delete(f.ZSets[keys[5]], aid)
	delete(f.ZSets[keys[6]], aid)
}

func mirrorAckLifecycleAction(f *Server, keys, args []string) (any, *ReplyError) {
	if len(keys) != 2 || len(args) != 2 {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	base, ok := poolShapeBase(keys[0], ":budget_actions")
	observed := args[1]
	if !ok || !validID(args[0]) || keys[1] != base+":att:"+args[0] ||
		(observed != "offered" && observed != "claimed" && observed != "running" && observed != "reconciling") {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	if _, ok := f.ZSet(keys[0])[args[0]]; !ok {
		return int64(0), nil
	}
	if f.Hash(keys[1])["state"] != observed {
		return int64(0), nil
	}
	delete(f.ZSet(keys[0]), args[0])
	return int64(1), nil
}

func mirrorAckBudgetAction(f *Server, keys, args []string) (any, *ReplyError) {
	if _, ok := f.ZSets[keys[0]][args[0]]; !ok {
		return int64(0), nil
	}
	delete(f.ZSets[keys[0]], args[0])
	return int64(1), nil
}

func mirrorDeferBudgetAction(f *Server, keys, args []string) (any, *ReplyError) {
	if _, ok := f.ZSets[keys[0]][args[0]]; !ok {
		return int64(0), nil
	}
	f.ZSets[keys[0]][args[0]] = atoi(args[1])
	return int64(1), nil
}

func mirrorDeferCancellationAction(f *Server, keys, args []string) (any, *ReplyError) {
	if len(keys) != 1 || len(args) != 2 || !strings.HasSuffix(keys[0], ":cancel_actions") {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	return mirrorDeferBudgetAction(f, keys, args)
}

func mirrorAckCancellationAction(f *Server, keys, args []string) (any, *ReplyError) {
	if len(keys) != 1 || len(args) != 1 || !strings.HasSuffix(keys[0], ":cancel_actions") {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	if _, ok := f.ZSets[keys[0]][args[0]]; !ok {
		return int64(0), nil
	}
	delete(f.ZSets[keys[0]], args[0])
	return int64(1), nil
}

func mirrorCleanupCancellationPlaceholder(f *Server, keys, args []string) (any, *ReplyError) {
	if len(keys) != 2 || len(args) != 1 {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	aid := args[0]
	base, ok := poolShapeBase(keys[0], ":cancel_actions")
	if !ok || aid == "" || keys[1] != base+":att:"+aid {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	if att, exists := f.DB[keys[1]]; exists {
		if _, hasState := att["state"]; hasState {
			return int64(0), nil
		}
		delete(f.DB, keys[1])
	}
	delete(f.ZSets[keys[0]], aid)
	return int64(1), nil
}

func writeCompletedAttempt(att map[string]string, in completeInput) {
	att["state"] = in.outcome
	att["completed_ms"] = strconv.FormatInt(in.now, 10)
	att["outcome_reason"] = in.reason
	att["outcome_class"] = in.outcomeClass
	att["measured_usage"] = strconv.FormatInt(in.measured, 10)
	if in.executorDigest != "" {
		att["executor_digest"] = in.executorDigest
	}
	if in.measuredDurationRaw != "" {
		att["measured_duration_ms"] = in.measuredDurationRaw
	}
	if in.logComplete != "" {
		att["log_complete"] = in.logComplete
	}
	if in.outputsJSON != "" {
		att["outputs_json"] = in.outputsJSON
	}
	att["revision"] = strconv.FormatInt(atoi(att["revision"])+1, 10)
	delete(att, "lease_exp")
}

func releaseCompleteCounters(f *Server, keys []string, att map[string]string, in completeInput) {
	ctr := f.Hash(keys[0])
	if att["capacity_reserved"] == "1" {
		reservedField := "reserved:" + in.sysID
		if atoi(ctr[reservedField]) > 0 {
			ctr[reservedField] = strconv.FormatInt(atoi(ctr[reservedField])-1, 10)
		}
		delete(att, "capacity_reserved")
	}
	if atoi(ctr["inflight"]) > 0 {
		ctr["inflight"] = strconv.FormatInt(atoi(ctr["inflight"])-1, 10)
	}
	sys := f.Hash(keys[3])
	switch in.outcome {
	case "succeeded":
		sys["err_streak"] = "0"
	case "failed":
		sys["err_streak"] = strconv.FormatInt(atoi(sys["err_streak"])+1, 10)
	}
}
