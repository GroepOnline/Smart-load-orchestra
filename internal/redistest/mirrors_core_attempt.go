package redistest

import (
	"regexp"
	"strconv"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redistest/cachemirror"
)

var poolBasePattern = regexp.MustCompile(`^\{[^{}]+\}$`)

func poolShapeBase(key, suffix string) (string, bool) {
	base, ok := strings.CutSuffix(key, suffix)
	if !ok || base == "" || !poolBasePattern.MatchString(base) {
		return "", false
	}
	return base, true
}

func validID(id string) bool {
	return id != "" && !strings.ContainsAny(id, "{}")
}

type offerInput struct {
	now, leaseExp, estimated, cpuNeed, memNeed, diskNeed int64
	sysID, aid, jobID, kind, isolation, budgetID         string
	caps                                                 []string
}

func parseOfferInput(keys, args []string) (offerInput, *ReplyError) {
	if len(keys) != 6 || len(args) < 13 {
		return offerInput{}, ErrReply("ERR_BAD_INPUT")
	}
	capCount := int(atoi(args[11]))
	in := offerInput{
		now: atoi(args[0]), leaseExp: atoi(args[1]),
		sysID: args[2], aid: args[3], jobID: args[4], kind: args[5], isolation: args[6],
		estimated: atoi(args[7]), cpuNeed: atoi(args[8]), memNeed: atoi(args[9]), diskNeed: atoi(args[10]),
	}
	if !validOfferShape(keys, args, in, capCount) {
		return offerInput{}, ErrReply("ERR_BAD_INPUT")
	}
	in.caps = args[12 : 12+capCount]
	in.budgetID = args[12+capCount]
	return in, nil
}

func validOfferFields(in offerInput) bool {
	return in.sysID != "" && in.aid != "" && in.jobID != "" && in.kind != "" && in.isolation != "" &&
		in.estimated >= 1 && in.cpuNeed >= 1 && in.memNeed >= 1 && in.diskNeed >= 0
}

func validOfferShape(keys, args []string, in offerInput, capCount int) bool {
	base, ok := poolShapeBase(keys[0], ":ctr")
	if !ok || capCount < 0 || len(args) != 13+capCount || !validOfferFields(in) {
		return false
	}
	return keys[1] == base+":sys:"+in.sysID && keys[2] == base+":att:"+in.aid &&
		keys[3] == base+":leases" && keys[4] == base+":sys:"+in.sysID+":offers" &&
		keys[5] == base+":sys:"+in.sysID+":leases"
}

func replayExistingOffer(f *Server, att map[string]string, keys []string, in offerInput) (any, *ReplyError) {
	if att["job"] != in.jobID {
		return nil, ErrReply("ERR_ATTEMPT_CONFLICT")
	}
	existingLeaseExp := atoi(att["lease_exp"])
	exp := existingLeaseExp
	if raw, ok := att["accept_lease_exp"]; ok {
		exp = atoi(raw)
	}
	if att["sys"] == "" || atoi(att["fence"]) < 1 || exp == 0 {
		return nil, ErrReply("ERR_ATTEMPT_CONFLICT")
	}
	if att["state"] == "offered" && att["sys"] == in.sysID {
		repairExp := existingLeaseExp
		if repairExp == 0 {
			repairExp = exp
		}
		f.ZSet(keys[4])[in.aid] = repairExp
		f.ZSet(keys[5])[in.aid] = repairExp
	}
	return []any{att["sys"], atoi(att["fence"]), exp}, nil
}

func checkOfferEligibility(sys, ctr map[string]string, in offerInput) *ReplyError {
	if sys["status"] != "online" {
		return ErrReply("ERR_SYSTEM_NOT_ONLINE")
	}
	if sys["hm:"+in.kind] != "1" || sys["iso:"+in.isolation] != "1" {
		return ErrReply("ERR_SYSTEM_NOT_ELIGIBLE")
	}
	for _, capability := range in.caps {
		if capability == "" || sys["cap:"+capability] != "1" {
			return ErrReply("ERR_SYSTEM_NOT_ELIGIBLE")
		}
	}
	return checkOfferCapacity(sys, ctr, in)
}

func checkOfferCapacity(sys, ctr map[string]string, in offerInput) *ReplyError {
	maxConcurrency := atoi(sys["max_concurrency"])
	reservedSlots := atoi(ctr["reserved:"+in.sysID])
	if maxConcurrency < 1 || reservedSlots < 0 || reservedSlots >= maxConcurrency {
		return ErrReply("ERR_SYSTEM_AT_CAPACITY")
	}
	if slots, ok := sys["available_slots"]; ok && atoi(slots) < 1 {
		return ErrReply("ERR_SYSTEM_AT_CAPACITY")
	}
	if atoi(sys["capacity_cpu_millis"]) < in.cpuNeed || atoi(sys["capacity_memory_bytes"]) < in.memNeed || atoi(sys["capacity_disk_bytes"]) < in.diskNeed {
		return ErrReply("ERR_SYSTEM_NOT_ELIGIBLE")
	}
	if (sys["cpu_millis"] != "" && atoi(sys["cpu_millis"]) < in.cpuNeed) ||
		(sys["memory_bytes"] != "" && atoi(sys["memory_bytes"]) < in.memNeed) ||
		(sys["disk_bytes"] != "" && atoi(sys["disk_bytes"]) < in.diskNeed) {
		return ErrReply("ERR_SYSTEM_AT_CAPACITY")
	}
	return nil
}

func mirrorOffer(f *Server, keys, args []string) (any, *ReplyError) {
	in, rerr := parseOfferInput(keys, args)
	if rerr != nil {
		return nil, rerr
	}
	att := f.Hash(keys[2])
	if _, exists := att["state"]; exists {
		return replayExistingOffer(f, att, keys, in)
	}
	if pendingJob, exists := att["job"]; exists && pendingJob != in.jobID {
		return nil, ErrReply("ERR_ATTEMPT_CONFLICT")
	}
	if in.leaseExp <= in.now {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	ctr := f.Hash(keys[0])
	if rerr := checkOfferEligibility(f.DB[keys[1]], ctr, in); rerr != nil {
		return nil, rerr
	}
	fence := atoi(ctr["seq"]) + 1
	ctr["seq"] = strconv.FormatInt(fence, 10)
	writeOfferedAttempt(att, in, fence)
	f.ZSet(keys[3])[in.aid] = in.leaseExp
	f.ZSet(keys[4])[in.aid] = in.leaseExp
	f.ZSet(keys[5])[in.aid] = in.leaseExp
	reservedField := "reserved:" + in.sysID
	ctr[reservedField] = strconv.FormatInt(atoi(ctr[reservedField])+1, 10)
	return []any{in.sysID, fence, in.leaseExp}, nil
}

func writeOfferedAttempt(att map[string]string, in offerInput, fence int64) {
	att["state"] = "offered"
	att["kind"] = in.kind
	att["sys"] = in.sysID
	att["job"] = in.jobID
	att["budget_id"] = in.budgetID
	att["isolation"] = in.isolation
	att["estimated_units"] = strconv.FormatInt(in.estimated, 10)
	att["revision"] = "0"
	att["created_ms"] = strconv.FormatInt(in.now, 10)
	att["updated_ms"] = strconv.FormatInt(in.now, 10)
	att["fence"] = strconv.FormatInt(fence, 10)
	att["lease_exp"] = strconv.FormatInt(in.leaseExp, 10)
	att["accept_lease_exp"] = strconv.FormatInt(in.leaseExp, 10)
	att["capacity_reserved"] = "1"
}

func validClaimKeys(keys []string, sysID, aid string) bool {
	base, ok := poolShapeBase(keys[0], ":ctr")
	return ok && sysID != "" && aid != "" &&
		keys[1] == base+":sys:"+sysID &&
		keys[2] == base+":att:"+aid &&
		keys[3] == base+":leases" &&
		keys[4] == base+":budget_actions" &&
		keys[5] == base+":sys:"+sysID+":offers" &&
		keys[6] == base+":sys:"+sysID+":leases"
}

func mirrorClaim(f *Server, keys, args []string) (any, *ReplyError) {
	if len(keys) != 7 || len(args) < 4 {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	now, exp := atoi(args[0]), atoi(args[1])
	sysID, aid := args[2], args[3]
	if exp <= now || !validClaimKeys(keys, sysID, aid) {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	if !fakeOnline(f, keys[1]) {
		return nil, ErrReply("ERR_SYSTEM_NOT_ONLINE")
	}
	att := f.DB[keys[2]]
	state, ok := att["state"]
	if !ok {
		return nil, ErrReply("ERR_NO_ATTEMPT")
	}
	claimRequest := ""
	if len(args) > 4 {
		claimRequest = args[4]
	}
	if state != "offered" {
		return replayOrRejectClaim(att, state, sysID, claimRequest, now)
	}
	return commitClaim(f, keys, att, now, exp, sysID, aid, claimRequest)
}

func replayOrRejectClaim(att map[string]string, state, sysID, claimRequest string, now int64) (any, *ReplyError) {
	fence, expires := atoi(att["fence"]), atoi(att["lease_exp"])
	if state == "claimed" && claimRequest != "" && att["sys"] == sysID && att["claim_request"] == claimRequest && fence >= 1 && expires > now {
		return []any{fence, expires}, nil
	}
	return nil, ErrReply("ERR_ATTEMPT_NOT_CLAIMABLE")
}

func commitClaim(f *Server, keys []string, att map[string]string, now, exp int64, sysID, aid, claimRequest string) (any, *ReplyError) {
	if assigned := att["sys"]; assigned != "" && assigned != sysID {
		return nil, ErrReply("ERR_NOT_HOLDER")
	}
	if now >= atoi(att["lease_exp"]) {
		return nil, ErrReply("ERR_NO_LEASE")
	}
	ctr := f.Hash(keys[0])
	fence := atoi(att["fence"])
	if fence < 1 {
		fence = atoi(ctr["seq"]) + 1
		ctr["seq"] = strconv.FormatInt(fence, 10)
	}
	att["state"] = "claimed"
	att["sys"] = sysID
	att["fence"] = strconv.FormatInt(fence, 10)
	att["lease_exp"] = strconv.FormatInt(exp, 10)
	att["claimed_ms"] = strconv.FormatInt(now, 10)
	att["claim_request"] = claimRequest
	att["revision"] = strconv.FormatInt(atoi(att["revision"])+1, 10)
	f.ZSet(keys[3])[aid] = exp
	f.ZSet(keys[6])[aid] = exp
	f.ZSet(keys[4])[aid] = now
	delete(f.ZSets[keys[5]], aid)
	ctr["inflight"] = strconv.FormatInt(atoi(ctr["inflight"])+1, 10)
	return []any{fence, exp}, nil
}

func validRenewKeys(keys []string, sysID, aid string) bool {
	base, ok := poolShapeBase(keys[2], ":leases")
	return ok && sysID != "" && aid != "" &&
		keys[0] == base+":sys:"+sysID &&
		keys[1] == base+":att:"+aid &&
		keys[3] == base+":budget_actions" &&
		keys[4] == base+":sys:"+sysID+":leases"
}

func mirrorRenew(f *Server, keys, args []string) (any, *ReplyError) {
	if len(keys) != 5 || len(args) < 5 {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	now, exp := atoi(args[0]), atoi(args[1])
	fence, sysID, aid := args[2], args[3], args[4]
	if exp < 1 || !validRenewKeys(keys, sysID, aid) {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	if !fakeOnline(f, keys[0]) {
		return nil, ErrReply("ERR_SYSTEM_NOT_ONLINE")
	}
	att, state, rerr := validateActiveHolder(f.DB[keys[1]], fence, sysID)
	if rerr != nil {
		return nil, rerr
	}
	if now >= atoi(att["lease_exp"]) || now >= exp {
		return nil, ErrReply("ERR_NO_LEASE")
	}
	att["state"] = "running"
	att["lease_exp"] = strconv.FormatInt(exp, 10)
	att["renewed_ms"] = strconv.FormatInt(now, 10)
	att["revision"] = strconv.FormatInt(atoi(att["revision"])+1, 10)
	f.ZSet(keys[2])[aid] = exp
	f.ZSet(keys[4])[aid] = exp
	if state == "claimed" {
		f.ZSet(keys[3])[aid] = now
	}
	return []any{exp}, nil
}

func validateActiveHolder(att map[string]string, fence, sysID string) (map[string]string, string, *ReplyError) {
	state, ok := att["state"]
	if !ok {
		return nil, "", ErrReply("ERR_NO_ATTEMPT")
	}
	if cur, ok := att["fence"]; !ok || fence != cur {
		return nil, "", ErrReply("ERR_FENCE_MISMATCH")
	}
	if att["sys"] != sysID {
		return nil, "", ErrReply("ERR_NOT_HOLDER")
	}
	if state != "claimed" && state != "running" {
		return nil, "", ErrReply("ERR_ATTEMPT_STATE")
	}
	return att, state, nil
}

func mirrorAppendAttemptLogs(f *Server, keys, args []string) (any, *ReplyError) {
	if len(keys) < 3 || len(args) < 8 {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	now, fence, sysID, aid := atoi(args[0]), args[1], args[2], args[3]
	offset, count64 := atoi(args[4]), atoi(args[5])
	maxTotal, ttl := atoi(args[6]), atoi(args[7])
	base, ok := poolShapeBase(keys[1], ":att:"+aid)
	if !ok || sysID == "" || aid == "" || offset < 0 || count64 < 1 || count64 > int64(len(args)-8) || maxTotal < 1 || ttl < 1 ||
		keys[0] != base+":sys:"+sysID || keys[2] != keys[1]+":logs" {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	count := int(count64)
	att, _, rerr := validateActiveHolder(f.DB[keys[1]], fence, sysID)
	if rerr != nil {
		return nil, rerr
	}
	if now >= atoi(att["lease_exp"]) {
		return nil, ErrReply("ERR_NO_LEASE")
	}
	return writeAttemptLogs(f.Hash(keys[2]), att, offset, count, maxTotal, args[8:])
}

func writeAttemptLogs(logs, att map[string]string, offset int64, count int, maxTotal int64, entries []string) (any, *ReplyError) {
	var newFields int64
	for i := range count {
		if _, exists := logs[strconv.FormatInt(offset+int64(i), 10)]; !exists {
			newFields++
		}
	}
	if int64(len(logs))+newFields > maxTotal {
		return nil, ErrReply("ERR_LOG_LIMIT")
	}
	for i := range count {
		logs[strconv.FormatInt(offset+int64(i), 10)] = entries[i]
	}
	maxOff := offset + int64(count) - 1
	prevMax, err := strconv.ParseInt(att["log_max_offset"], 10, 64)
	if err != nil || maxOff > prevMax {
		att["log_max_offset"] = strconv.FormatInt(maxOff, 10)
	}
	return int64(count), nil
}

type completeInput struct {
	now, measured                                     int64
	fence, sysID, aid, outcome, reason, outcomeClass  string
	legacyBudget, executorDigest, measuredDurationRaw string
	logComplete, outputsJSON, cacheTelemetry          string
}

func parseCompleteInput(keys, args []string) (completeInput, *ReplyError) {
	if len(keys) != 7 || (len(args) != 12 && len(args) != 13 && len(args) != 14) {
		return completeInput{}, ErrReply("ERR_BAD_INPUT")
	}
	outputsJSON, cacheTelemetry := "", ""
	if len(args) >= 13 {
		outputsJSON = args[12]
	}
	if len(args) >= 14 {
		cacheTelemetry = args[13]
	}
	in := completeInput{
		now: atoi(args[0]), fence: args[1], sysID: args[2], aid: args[3],
		outcome: args[4], reason: args[5], outcomeClass: args[7],
		legacyBudget: args[8], executorDigest: args[9], logComplete: args[11],
		outputsJSON: outputsJSON, cacheTelemetry: cacheTelemetry,
	}
	if rerr := parseCompleteMetrics(&in, args[6], args[10]); rerr != nil {
		return completeInput{}, rerr
	}
	if rerr := validateCompleteKeys(keys, in.sysID, in.aid); rerr != nil {
		return completeInput{}, rerr
	}
	return in, nil
}

func parseCompleteMetrics(in *completeInput, measuredRaw, durationRaw string) *ReplyError {
	if in.executorDigest != "" && !domain.ValidSHA256Digest(in.executorDigest) {
		return ErrReply("ERR_BAD_EXECUTOR_DIGEST")
	}
	measured, err := strconv.ParseInt(measuredRaw, 10, 64)
	if err != nil || measured < 0 || measured > 1<<53-1 {
		return ErrReply("ERR_BAD_MEASURED_USAGE")
	}
	in.measured = measured
	if durationRaw != "" {
		parsedDuration, durationErr := strconv.ParseInt(durationRaw, 10, 64)
		if durationErr != nil || parsedDuration < 0 || parsedDuration > 1<<53-1 {
			return ErrReply("ERR_BAD_MEASURED_DURATION")
		}
		in.measuredDurationRaw = strconv.FormatInt(parsedDuration, 10)
	}
	if in.logComplete != "" && in.logComplete != "true" && in.logComplete != "false" {
		return ErrReply("ERR_BAD_LOG_COMPLETE")
	}
	if !cachemirror.ValidateJSON(in.cacheTelemetry) {
		return ErrReply("ERR_BAD_CACHE_TELEMETRY")
	}
	return nil
}

func validateCompleteKeys(keys []string, sysID, aid string) *ReplyError {
	if base, ok := poolShapeBase(keys[0], ":ctr"); !ok || sysID == "" || aid == "" || keys[1] != base+":att:"+aid || keys[2] != base+":leases" || keys[3] != base+":sys:"+sysID || keys[4] != base+":budget_actions" || keys[5] != base+":cancel_actions" || keys[6] != base+":sys:"+sysID+":leases" {
		return ErrReply("ERR_BAD_INPUT")
	}
	return nil
}

var validOutcomeClasses = map[string]string{
	"passed": "succeeded", "failed": "failed", "timed_out": "failed", "infra_error": "failed",
	"missing_evidence": "failed", "skipped": "cancelled", "cancelled": "cancelled", "evicted": "cancelled", "superseded": "cancelled",
}

func validateCompleteOutcome(outcome, outcomeClass string) *ReplyError {
	if outcome != "succeeded" && outcome != "failed" && outcome != "cancelled" {
		return ErrReply("ERR_BAD_OUTCOME")
	}
	wantOutcome, ok := validOutcomeClasses[outcomeClass]
	if !ok {
		return ErrReply("ERR_BAD_OUTCOME_CLASS")
	}
	if wantOutcome != outcome {
		return ErrReply("ERR_OUTCOME_CLASS_MISMATCH")
	}
	return nil
}

func isIdempotentComplete(att map[string]string, state string, in completeInput) bool {
	if state != "succeeded" && state != "failed" && state != "cancelled" {
		return false
	}
	return state == in.outcome &&
		att["outcome_reason"] == in.reason &&
		att["measured_usage"] == strconv.FormatInt(in.measured, 10) &&
		att["outcome_class"] == in.outcomeClass &&
		att["measured_duration_ms"] == in.measuredDurationRaw &&
		(in.logComplete == "" || att["log_complete"] == in.logComplete) &&
		(in.executorDigest == "" || att["executor_digest"] == in.executorDigest) &&
		att["outputs_json"] == in.outputsJSON &&
		(in.cacheTelemetry == "" || att["cache_telemetry"] == in.cacheTelemetry)
}

func mirrorComplete(f *Server, keys, args []string) (any, *ReplyError) {
	in, rerr := parseCompleteInput(keys, args)
	if rerr != nil {
		return nil, rerr
	}
	att := f.DB[keys[1]]
	state, ok := att["state"]
	if !ok {
		return nil, ErrReply("ERR_NO_ATTEMPT")
	}
	if cur, ok := att["fence"]; !ok || in.fence != cur {
		return nil, ErrReply("ERR_FENCE_MISMATCH")
	}
	if att["sys"] != in.sysID {
		return nil, ErrReply("ERR_NOT_HOLDER")
	}
	if rerr := validateCompleteOutcome(in.outcome, in.outcomeClass); rerr != nil {
		return nil, rerr
	}
	if isIdempotentComplete(att, state, in) {
		finalizeCompleteActions(f, keys, att, in)
		return in.outcome, nil
	}
	return applyCompleteTransition(f, keys, att, state, in)
}

func finalizeCompleteActions(f *Server, keys []string, att map[string]string, in completeInput) {
	if _, exists := att["budget_id"]; !exists {
		att["budget_id"] = in.legacyBudget
	}
	att["budget_action"] = "settle"
	f.ZSet(keys[4])[in.aid] = in.now
	if in.outcomeClass == "cancelled" {
		delete(f.ZSet(keys[5]), in.aid)
	}
}

func applyCompleteTransition(f *Server, keys []string, att map[string]string, state string, in completeInput) (any, *ReplyError) {
	if state != "claimed" && state != "running" {
		return nil, ErrReply("ERR_ATTEMPT_STATE")
	}
	if att["cancel_requested"] == "1" && in.outcomeClass != "cancelled" {
		return nil, ErrReply("ERR_CANCELLATION_REQUIRED")
	}
	if _, ok := att["lease_exp"]; !ok {
		return nil, ErrReply("ERR_NO_LEASE")
	}
	writeCompletedAttempt(att, in)
	delete(f.ZSet(keys[2]), in.aid)
	delete(f.ZSet(keys[6]), in.aid)
	finalizeCompleteActions(f, keys, att, in)
	releaseCompleteCounters(f, keys, att, in)
	return in.outcome, nil
}
