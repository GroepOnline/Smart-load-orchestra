package redisfake

import (
	"regexp"
	"sort"
	"strconv"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

// ---- Go mirrors of the embedded Lua, one per script, branch-for-branch ----

var shaToName = map[string]string{}

func init() {
	for _, s := range redisstore.Scripts {
		shaToName[s.SHA] = s.Name
	}
	for _, s := range redisstore.Scripts {
		if scriptImpls[s.Name] == nil {
			panic("redisfake: no fake mirror for " + s.Name)
		}
	}
}

func fakeGet(f *Server, key, field string) (string, bool) {
	v, ok := f.db[key][field]
	return v, ok
}

func fakeOnline(f *Server, sysKey string) bool {
	v, _ := fakeGet(f, sysKey, "status")
	return v == "online"
}

var poolBasePattern = regexp.MustCompile(`^\{[^{}]+\}$`)

// poolShapeBase mirrors the scripts' strip_suffix + base pattern check.
func poolShapeBase(key, suffix string) (string, bool) {
	base, ok := strings.CutSuffix(key, suffix)
	if !ok || base == "" || !poolBasePattern.MatchString(base) {
		return "", false
	}
	return base, true
}

func mirrorOffer(f *Server, keys, args []string) (any, *replyError) {
	if len(keys) != 4 || len(args) < 13 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	now, leaseExp := atoi(args[0]), atoi(args[1])
	sysID, aid, jobID, kind, isolation := args[2], args[3], args[4], args[5], args[6]
	estimated, cpuNeed, memNeed, diskNeed := atoi(args[7]), atoi(args[8]), atoi(args[9]), atoi(args[10])
	capCount := int(atoi(args[11]))
	base, ok := poolShapeBase(keys[0], ":ctr")
	if !ok || sysID == "" || aid == "" || jobID == "" || kind == "" || isolation == "" || estimated < 1 || cpuNeed < 1 || memNeed < 1 || diskNeed < 0 || capCount < 0 || len(args) != 13+capCount || keys[1] != base+":sys:"+sysID || keys[2] != base+":att:"+aid || keys[3] != base+":leases" {
		return nil, errReply("ERR_BAD_INPUT")
	}
	att := f.hash(keys[2])
	if _, exists := att["state"]; exists {
		if att["job"] != jobID {
			return nil, errReply("ERR_ATTEMPT_CONFLICT")
		}
		exp := atoi(att["lease_exp"])
		if raw, ok := att["accept_lease_exp"]; ok {
			exp = atoi(raw)
		}
		if att["sys"] == "" || atoi(att["fence"]) < 1 || exp == 0 {
			return nil, errReply("ERR_ATTEMPT_CONFLICT")
		}
		return []any{att["sys"], atoi(att["fence"]), exp}, nil
	}
	if pendingJob, exists := att["job"]; exists && pendingJob != jobID {
		return nil, errReply("ERR_ATTEMPT_CONFLICT")
	}
	if leaseExp <= now {
		return nil, errReply("ERR_BAD_INPUT")
	}
	sys := f.db[keys[1]]
	if sys["status"] != "online" {
		return nil, errReply("ERR_SYSTEM_NOT_ONLINE")
	}
	if sys["hm:"+kind] != "1" || sys["iso:"+isolation] != "1" {
		return nil, errReply("ERR_SYSTEM_NOT_ELIGIBLE")
	}
	for i := 0; i < capCount; i++ {
		capability := args[12+i]
		if capability == "" || sys["cap:"+capability] != "1" {
			return nil, errReply("ERR_SYSTEM_NOT_ELIGIBLE")
		}
	}
	maxConcurrency := atoi(sys["max_concurrency"])
	ctr := f.hash(keys[0])
	reservedField := "reserved:" + sysID
	reservedSlots := atoi(ctr[reservedField])
	if maxConcurrency < 1 || reservedSlots < 0 || reservedSlots >= maxConcurrency {
		return nil, errReply("ERR_SYSTEM_AT_CAPACITY")
	}
	if slots, ok := sys["available_slots"]; ok && atoi(slots) < 1 {
		return nil, errReply("ERR_SYSTEM_AT_CAPACITY")
	}
	if atoi(sys["capacity_cpu_millis"]) < cpuNeed || atoi(sys["capacity_memory_bytes"]) < memNeed || atoi(sys["capacity_disk_bytes"]) < diskNeed {
		return nil, errReply("ERR_SYSTEM_NOT_ELIGIBLE")
	}
	if (sys["cpu_millis"] != "" && atoi(sys["cpu_millis"]) < cpuNeed) || (sys["memory_bytes"] != "" && atoi(sys["memory_bytes"]) < memNeed) || (sys["disk_bytes"] != "" && atoi(sys["disk_bytes"]) < diskNeed) {
		return nil, errReply("ERR_SYSTEM_AT_CAPACITY")
	}
	fence := atoi(ctr["seq"]) + 1
	ctr["seq"] = strconv.FormatInt(fence, 10)
	att["state"] = "offered"
	att["kind"] = kind
	att["sys"] = sysID
	att["job"] = jobID
	att["budget_id"] = args[12+capCount]
	att["isolation"] = isolation
	att["estimated_units"] = strconv.FormatInt(estimated, 10)
	att["revision"] = "0"
	att["created_ms"] = strconv.FormatInt(now, 10)
	att["updated_ms"] = strconv.FormatInt(now, 10)
	att["fence"] = strconv.FormatInt(fence, 10)
	att["lease_exp"] = strconv.FormatInt(leaseExp, 10)
	att["accept_lease_exp"] = strconv.FormatInt(leaseExp, 10)
	att["capacity_reserved"] = "1"
	f.zset(keys[3])[aid] = leaseExp
	ctr[reservedField] = strconv.FormatInt(reservedSlots+1, 10)
	return []any{sysID, fence, leaseExp}, nil
}

func mirrorClaim(f *Server, keys, args []string) (any, *replyError) {
	now, exp := atoi(args[0]), atoi(args[1])
	sysID, aid := args[2], args[3]
	base, ok := poolShapeBase(keys[0], ":ctr")
	if !ok || exp <= now || sysID == "" || aid == "" || keys[1] != base+":sys:"+sysID ||
		keys[2] != base+":att:"+aid || keys[3] != base+":leases" || keys[4] != base+":budget_actions" {
		return nil, errReply("ERR_BAD_INPUT")
	}
	if !fakeOnline(f, keys[1]) {
		return nil, errReply("ERR_SYSTEM_NOT_ONLINE")
	}
	att := f.db[keys[2]]
	state, ok := att["state"]
	if !ok {
		return nil, errReply("ERR_NO_ATTEMPT")
	}
	claimRequest := ""
	if len(args) > 4 {
		claimRequest = args[4]
	}
	if state != "offered" {
		fence, expires := atoi(att["fence"]), atoi(att["lease_exp"])
		if state == "claimed" && claimRequest != "" && att["sys"] == sysID && att["claim_request"] == claimRequest && fence >= 1 && expires > now {
			return []any{fence, expires}, nil
		}
		return nil, errReply("ERR_ATTEMPT_NOT_CLAIMABLE")
	}
	if assigned := att["sys"]; assigned != "" && assigned != sysID {
		return nil, errReply("ERR_NOT_HOLDER")
	}
	if now >= atoi(att["lease_exp"]) {
		return nil, errReply("ERR_NO_LEASE")
	}
	ctr := f.hash(keys[0])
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
	f.zset(keys[3])[aid] = exp
	f.zset(keys[4])[aid] = now
	ctr["inflight"] = strconv.FormatInt(atoi(ctr["inflight"])+1, 10)
	return []any{fence, exp}, nil
}

func mirrorRenew(f *Server, keys, args []string) (any, *replyError) {
	now, exp := atoi(args[0]), atoi(args[1])
	fence, sysID, aid := args[2], args[3], args[4]
	base, ok := poolShapeBase(keys[2], ":leases")
	if !ok || exp < 1 || sysID == "" || aid == "" || keys[0] != base+":sys:"+sysID || keys[1] != base+":att:"+aid || keys[3] != base+":budget_actions" {
		return nil, errReply("ERR_BAD_INPUT")
	}
	if !fakeOnline(f, keys[0]) {
		return nil, errReply("ERR_SYSTEM_NOT_ONLINE")
	}
	att := f.db[keys[1]]
	state, ok := att["state"]
	if !ok {
		return nil, errReply("ERR_NO_ATTEMPT")
	}
	cur, ok := att["fence"]
	if !ok || fence != cur {
		return nil, errReply("ERR_FENCE_MISMATCH")
	}
	if att["sys"] != sysID {
		return nil, errReply("ERR_NOT_HOLDER")
	}
	if state != "claimed" && state != "running" {
		return nil, errReply("ERR_ATTEMPT_STATE")
	}
	if now >= atoi(att["lease_exp"]) || now >= exp {
		return nil, errReply("ERR_NO_LEASE")
	}
	att["state"] = "running"
	att["lease_exp"] = strconv.FormatInt(exp, 10)
	att["renewed_ms"] = strconv.FormatInt(now, 10)
	att["revision"] = strconv.FormatInt(atoi(att["revision"])+1, 10)
	f.zset(keys[2])[aid] = exp
	if state == "claimed" {
		f.zset(keys[3])[aid] = now
	}
	return []any{exp}, nil
}

func mirrorAppendAttemptLogs(f *Server, keys, args []string) (any, *replyError) {
	now, fence, sysID, aid := atoi(args[0]), args[1], args[2], args[3]
	offset, count := atoi(args[4]), int(atoi(args[5]))
	maxTotal, ttl := atoi(args[6]), atoi(args[7])
	base, ok := poolShapeBase(keys[1], ":att:"+aid)
	if !ok || sysID == "" || aid == "" || offset < 0 || count < 1 || maxTotal < 1 || ttl < 1 || len(args) < 8+count ||
		keys[0] != base+":sys:"+sysID || keys[2] != keys[1]+":logs" {
		return nil, errReply("ERR_BAD_INPUT")
	}
	att := f.db[keys[1]]
	state, exists := att["state"]
	if !exists {
		return nil, errReply("ERR_NO_ATTEMPT")
	}
	if cur, ok := att["fence"]; !ok || fence != cur {
		return nil, errReply("ERR_FENCE_MISMATCH")
	}
	if att["sys"] != sysID {
		return nil, errReply("ERR_NOT_HOLDER")
	}
	if state != "claimed" && state != "running" {
		return nil, errReply("ERR_ATTEMPT_STATE")
	}
	if now >= atoi(att["lease_exp"]) {
		return nil, errReply("ERR_NO_LEASE")
	}
	logs := f.hash(keys[2])
	newFields := int64(0)
	for i := 0; i < count; i++ {
		if _, exists := logs[strconv.FormatInt(offset+int64(i), 10)]; !exists {
			newFields++
		}
	}
	if int64(len(logs))+newFields > maxTotal {
		return nil, errReply("ERR_LOG_LIMIT")
	}
	for i := 0; i < count; i++ {
		logs[strconv.FormatInt(offset+int64(i), 10)] = args[8+i]
	}
	return int64(count), nil
}

func mirrorHeartbeatSystem(f *Server, keys, args []string) (any, *replyError) {
	if len(keys) != 1 || len(args) < 6 || args[0] == "" || atoi(args[1]) < 0 || atoi(args[2]) < 1 || atoi(args[3]) < 1 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	h := f.hash(keys[0])
	h["status"] = args[0]
	h["available_slots"] = args[1]
	h["cpu_millis"] = args[2]
	h["memory_bytes"] = args[3]
	h["heartbeat_ms"] = args[4]
	if args[5] != "" {
		if atoi(args[5]) < 1 {
			return nil, errReply("ERR_BAD_INPUT")
		}
		h["disk_bytes"] = args[5]
	}
	return int64(1), nil
}

func mirrorComplete(f *Server, keys, args []string) (any, *replyError) {
	if len(keys) != 6 || len(args) != 12 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	now, fence, sysID, aid, outcome, reason := atoi(args[0]), args[1], args[2], args[3], args[4], args[5]
	outcomeClass := args[7]
	legacyBudget := args[8]
	executorDigest := args[9]
	measuredDuration := args[10]
	logComplete := args[11]
	if executorDigest != "" && !domain.ValidSHA256Digest(executorDigest) {
		return nil, errReply("ERR_BAD_EXECUTOR_DIGEST")
	}
	measured, err := strconv.ParseInt(args[6], 10, 64)
	if err != nil || measured < 0 || measured > 1<<53-1 {
		return nil, errReply("ERR_BAD_MEASURED_USAGE")
	}
	measuredDurationRaw := ""
	if measuredDuration != "" {
		parsedDuration, durationErr := strconv.ParseInt(measuredDuration, 10, 64)
		if durationErr != nil || parsedDuration < 0 || parsedDuration > 1<<53-1 {
			return nil, errReply("ERR_BAD_MEASURED_DURATION")
		}
		measuredDurationRaw = strconv.FormatInt(parsedDuration, 10)
	}
	if logComplete != "" && logComplete != "true" && logComplete != "false" {
		return nil, errReply("ERR_BAD_LOG_COMPLETE")
	}
	base, ok := poolShapeBase(keys[0], ":ctr")
	if len(keys) != 6 || len(args) != 12 || !ok || sysID == "" || aid == "" || keys[1] != base+":att:"+aid ||
		keys[2] != base+":leases" || keys[3] != base+":sys:"+sysID || keys[4] != base+":budget_actions" || keys[5] != base+":cancel_actions" {
		return nil, errReply("ERR_BAD_INPUT")
	}
	att := f.db[keys[1]]
	state, ok := att["state"]
	if !ok {
		return nil, errReply("ERR_NO_ATTEMPT")
	}
	cur, ok := att["fence"]
	if !ok || fence != cur {
		return nil, errReply("ERR_FENCE_MISMATCH")
	}
	if att["sys"] != sysID {
		return nil, errReply("ERR_NOT_HOLDER")
	}
	snapshotLegacyBudget := func() {
		if _, exists := att["budget_id"]; !exists {
			att["budget_id"] = legacyBudget
		}
	}
	if outcome != "succeeded" && outcome != "failed" && outcome != "cancelled" {
		return nil, errReply("ERR_BAD_OUTCOME")
	}
	validClass := map[string]bool{
		"passed": true, "failed": true, "skipped": true, "cancelled": true,
		"superseded": true, "timed_out": true, "infra_error": true, "missing_evidence": true,
	}
	if !validClass[outcomeClass] {
		return nil, errReply("ERR_BAD_OUTCOME_CLASS")
	}
	failedClass := outcomeClass == "failed" || outcomeClass == "timed_out" || outcomeClass == "infra_error" || outcomeClass == "missing_evidence"
	cancelledClass := outcomeClass == "skipped" || outcomeClass == "cancelled" || outcomeClass == "superseded"
	if (outcomeClass == "passed" && outcome != "succeeded") || (failedClass && outcome != "failed") || (cancelledClass && outcome != "cancelled") {
		return nil, errReply("ERR_OUTCOME_CLASS_MISMATCH")
	}
	if (state == "succeeded" || state == "failed" || state == "cancelled") && state == outcome && att["outcome_reason"] == reason && att["measured_usage"] == strconv.FormatInt(measured, 10) && att["outcome_class"] == outcomeClass && att["measured_duration_ms"] == measuredDurationRaw && (logComplete == "" || att["log_complete"] == logComplete) && (executorDigest == "" || att["executor_digest"] == executorDigest) {
		snapshotLegacyBudget()
		att["budget_action"] = "settle"
		f.zset(keys[4])[aid] = now
		if outcomeClass == "cancelled" {
			delete(f.zset(keys[5]), aid)
		}
		return outcome, nil
	}
	if state != "claimed" && state != "running" {
		return nil, errReply("ERR_ATTEMPT_STATE")
	}
	if att["cancel_requested"] == "1" && outcomeClass != "cancelled" {
		return nil, errReply("ERR_CANCELLATION_REQUIRED")
	}
	if _, ok := att["lease_exp"]; !ok {
		return nil, errReply("ERR_NO_LEASE")
	}
	att["state"] = outcome
	att["completed_ms"] = strconv.FormatInt(now, 10)
	att["outcome_reason"] = reason
	att["outcome_class"] = outcomeClass
	att["measured_usage"] = strconv.FormatInt(measured, 10)
	if executorDigest != "" {
		att["executor_digest"] = executorDigest
	}
	if measuredDurationRaw != "" {
		att["measured_duration_ms"] = measuredDurationRaw
	}
	if logComplete != "" {
		att["log_complete"] = logComplete
	}
	att["revision"] = strconv.FormatInt(atoi(att["revision"])+1, 10)
	delete(att, "lease_exp")
	delete(f.zset(keys[2]), aid)
	snapshotLegacyBudget()
	att["budget_action"] = "settle"
	f.zset(keys[4])[aid] = now
	if outcomeClass == "cancelled" {
		delete(f.zset(keys[5]), aid)
	}
	ctr := f.hash(keys[0])
	if att["capacity_reserved"] == "1" {
		reservedField := "reserved:" + sysID
		if atoi(ctr[reservedField]) > 0 {
			ctr[reservedField] = strconv.FormatInt(atoi(ctr[reservedField])-1, 10)
		}
		delete(att, "capacity_reserved")
	}
	if atoi(ctr["inflight"]) > 0 {
		ctr["inflight"] = strconv.FormatInt(atoi(ctr["inflight"])-1, 10)
	}
	sys := f.hash(keys[3])
	switch outcome {
	case "succeeded":
		sys["err_streak"] = "0"
	case "failed":
		sys["err_streak"] = strconv.FormatInt(atoi(sys["err_streak"])+1, 10)
	}
	return outcome, nil
}

func mirrorReapLeases(f *Server, keys, args []string) (any, *replyError) {
	n := len(keys) - 3
	if n < 0 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	base, ok := poolShapeBase(keys[1], ":leases")
	if !ok || n < 0 || len(args) < n+1 || keys[0] != base+":ctr" || keys[2] != base+":budget_actions" {
		return nil, errReply("ERR_BAD_INPUT")
	}
	now, aids, unaddressable := atoi(args[0]), args[1:n+1], args[n+1:]
	for i, aid := range aids {
		if checkID("attempt", aid) != nil || keys[i+3] != base+":att:"+aid {
			return nil, errReply("ERR_BAD_INPUT")
		}
	}
	for _, member := range unaddressable {
		if checkID("attempt", member) == nil {
			return nil, errReply("ERR_BAD_INPUT")
		}
	}
	reaped := []any{}
	for i, aid := range aids {
		exp, ok := f.zsets[keys[1]][aid]
		if !ok || exp > now {
			continue
		}
		att := f.hash(keys[i+3])
		oldState := att["state"]
		if att["state"] == "offered" {
			att["state"] = "cancelled"
			att["completed_ms"] = strconv.FormatInt(now, 10)
			att["outcome_reason"] = "accept_lease_expired"
			att["outcome_class"] = "cancelled"
			att["measured_usage"] = "0"
			att["revision"] = strconv.FormatInt(atoi(att["revision"])+1, 10)
			delete(att, "lease_exp")
			if att["capacity_reserved"] == "1" {
				ctr := f.hash(keys[0])
				reservedField := "reserved:" + att["sys"]
				if atoi(ctr[reservedField]) > 0 {
					ctr[reservedField] = strconv.FormatInt(atoi(ctr[reservedField])-1, 10)
				}
				delete(att, "capacity_reserved")
			}
			reaped = append(reaped, aid)
		} else if state := att["state"]; state == "claimed" || state == "running" {
			ctr := f.hash(keys[0])
			fence := atoi(ctr["seq"]) + 1
			ctr["seq"] = strconv.FormatInt(fence, 10)
			att["state"] = "reconciling"
			att["fence"] = strconv.FormatInt(fence, 10)
			att["reconciled_ms"] = strconv.FormatInt(now, 10)
			delete(att, "lease_exp")
			if atoi(ctr["inflight"]) > 0 {
				ctr["inflight"] = strconv.FormatInt(atoi(ctr["inflight"])-1, 10)
			}
			reaped = append(reaped, aid)
		}
		if oldState == "offered" || ((oldState == "claimed" || oldState == "running") && att["budget_id"] != "") {
			att["budget_action"] = "release"
		}
		if oldState == "offered" || oldState == "claimed" || oldState == "running" {
			f.zset(keys[2])[aid] = now
		}
		delete(f.zset(keys[1]), aid)
	}
	for _, member := range unaddressable {
		if exp, ok := f.zsets[keys[1]][member]; ok && exp <= now {
			delete(f.zset(keys[1]), member)
		}
	}
	return reaped, nil
}

func mirrorReserve(f *Server, keys, args []string) (any, *replyError) {
	now, ttl := atoi(args[0]), atoi(args[1])
	rid := args[2]
	est := atof(args[3])
	if est <= 0 || est != float64(int64(est)) {
		return nil, errReply("ERR_BAD_EST")
	}
	if _, ok := fakeGet(f, keys[1], rid); ok {
		return nil, errReply("ERR_DUP_RESERVATION")
	}
	if _, ok := fakeGet(f, keys[3], rid); ok {
		return nil, errReply("ERR_DUP_RESERVATION")
	}
	bud := f.hash(keys[0])
	limit := atoi(bud["limit"])
	spent := atoi(bud["spent"])
	reserved := atoi(bud["reserved"])
	if spent+reserved+int64(est) > limit {
		return nil, errReply("ERR_BUDGET_EXCEEDED")
	}
	reserved += int64(est)
	bud["reserved"] = strconv.FormatInt(reserved, 10)
	f.hash(keys[1])[rid] = strconv.FormatInt(int64(est), 10)
	f.zset(keys[2])[rid] = now + ttl
	return []any{reserved, limit - spent - reserved}, nil
}

func mirrorExtendReservation(f *Server, keys, args []string) (any, *replyError) {
	rid := args[0]
	expiry, now := atoi(args[1]), atoi(args[2])
	if rid == "" || expiry <= now {
		return nil, errReply("ERR_BAD_INPUT")
	}
	if _, ok := fakeGet(f, keys[3], rid); ok {
		return nil, errReply("ERR_NO_RESERVATION")
	}
	if _, ok := fakeGet(f, keys[1], rid); !ok {
		return nil, errReply("ERR_NO_RESERVATION")
	}
	current, active := f.zsets[keys[4]][rid]
	var ok bool
	if active {
		ok = true
	} else {
		current, ok = f.zsets[keys[2]][rid]
	}
	if !ok {
		return nil, errReply("ERR_NO_RESERVATION")
	}
	effective := max(current, expiry)
	f.zset(keys[4])[rid] = effective
	delete(f.zsets[keys[2]], rid)
	return effective, nil
}

func mirrorProtectReservation(f *Server, keys, args []string) (any, *replyError) {
	rid := args[0]
	expiry, now := atoi(args[1]), atoi(args[2])
	if rid == "" || expiry <= now {
		return nil, errReply("ERR_BAD_INPUT")
	}
	if _, ok := fakeGet(f, keys[3], rid); ok {
		return nil, errReply("ERR_NO_RESERVATION")
	}
	if _, ok := fakeGet(f, keys[1], rid); !ok {
		return nil, errReply("ERR_NO_RESERVATION")
	}
	current, active := f.zsets[keys[4]][rid]
	var ok bool
	if active {
		ok = true
	} else {
		current, ok = f.zsets[keys[2]][rid]
	}
	if !ok {
		return nil, errReply("ERR_NO_RESERVATION")
	}
	if !active && current <= now {
		return nil, errReply("ERR_NO_RESERVATION")
	}
	effective := max(current, expiry)
	if active {
		f.zset(keys[4])[rid] = effective
	} else {
		f.zset(keys[2])[rid] = effective
	}
	return effective, nil
}

func mirrorRelease(f *Server, keys, args []string) (any, *replyError) {
	rid := args[0]
	raw, ok := fakeGet(f, keys[1], rid)
	if !ok {
		return int64(0), nil
	}
	bud := f.hash(keys[0])
	reserved := atoi(bud["reserved"]) - atoi(raw)
	if reserved < 0 {
		reserved = 0
	}
	bud["reserved"] = strconv.FormatInt(reserved, 10)
	delete(f.db[keys[1]], rid)
	delete(f.zset(keys[2]), rid)
	delete(f.zsets[keys[4]], rid)
	return int64(1), nil
}

func mirrorSettle(f *Server, keys, args []string) (any, *replyError) {
	rid := args[0]
	actual := atof(args[1])
	bud := f.hash(keys[0])
	if prior, ok := fakeGet(f, keys[3], rid); ok {
		return []any{int64(0), atoi(prior), atoi(bud["spent"]), atoi(bud["reserved"])}, nil
	}
	if actual < 0 || actual != float64(int64(actual)) {
		return nil, errReply("ERR_BAD_ACTUAL")
	}
	raw, ok := fakeGet(f, keys[1], rid)
	if !ok {
		return nil, errReply("ERR_NO_RESERVATION")
	}
	nextReserved := atoi(bud["reserved"]) - atoi(raw)
	if nextReserved < 0 {
		nextReserved = 0
	}
	if int64(actual) > atoi(bud["limit"])-atoi(bud["spent"])-nextReserved {
		return nil, errReply("ERR_BUDGET_EXCEEDED")
	}
	spent := atoi(bud["spent"]) + int64(actual)
	reserved := nextReserved
	bud["spent"] = strconv.FormatInt(spent, 10)
	bud["reserved"] = strconv.FormatInt(reserved, 10)
	delete(f.db[keys[1]], rid)
	delete(f.zset(keys[2]), rid)
	delete(f.zsets[keys[4]], rid)
	f.hash(keys[3])[rid] = strconv.FormatInt(int64(actual), 10)
	return []any{int64(1), int64(actual), spent, reserved}, nil
}

func mirrorEnqueueBudgetAction(f *Server, keys, args []string) (any, *replyError) {
	if len(keys) != 1 || len(args) != 2 || !strings.HasSuffix(keys[0], ":budget_actions") || !poolBasePattern.MatchString(strings.TrimSuffix(keys[0], ":budget_actions")) || checkID("attempt", args[0]) != nil {
		return nil, errReply("ERR_BAD_INPUT")
	}
	due := atoi(args[1])
	if due < 0 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	if current, ok := f.zset(keys[0])[args[0]]; !ok || due < current {
		f.zset(keys[0])[args[0]] = due
	}
	return int64(1), nil
}

func mirrorRequestAttemptCancellation(f *Server, keys, args []string) (any, *replyError) {
	if len(keys) != 3 || len(args) != 4 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	now, aid, jobID, mode := atoi(args[0]), args[1], args[2], args[3]
	if mode != "pending" && mode != "active" {
		return nil, errReply("ERR_BAD_INPUT")
	}
	base, ok := poolShapeBase(keys[0], ":ctr")
	if !ok || aid == "" || jobID == "" || keys[1] != base+":att:"+aid || keys[2] != base+":cancel_actions" {
		return nil, errReply("ERR_BAD_INPUT")
	}
	att := f.hash(keys[1])
	state, exists := att["state"]
	if !exists {
		if existingJob, hasJob := att["job"]; hasJob && existingJob != jobID {
			return nil, errReply("ERR_ATTEMPT_CONFLICT")
		}
		dirty := false
		if mode == "active" {
			if att["cancel_requested"] != "1" {
				att["job"] = jobID
				att["cancel_requested"] = "1"
				delete(att, "cancel_pending")
				dirty = true
			}
		} else if att["cancel_requested"] != "1" && att["cancel_pending"] != "1" {
			att["job"] = jobID
			att["cancel_pending"] = "1"
			dirty = true
		}
		if dirty {
			f.zset(keys[2])[aid] = now
		}
		return "missing", nil
	}
	if att["job"] != jobID {
		return nil, errReply("ERR_ATTEMPT_CONFLICT")
	}
	if state == "succeeded" || state == "failed" || state == "cancelled" {
		return state, nil
	}
	if state != "offered" && state != "claimed" && state != "running" && state != "reconciling" {
		return nil, errReply("ERR_ATTEMPT_STATE")
	}
	dirty := false
	if mode == "active" {
		if att["cancel_requested"] != "1" {
			att["cancel_requested"] = "1"
			delete(att, "cancel_pending")
			att["revision"] = strconv.FormatInt(atoi(att["revision"])+1, 10)
			dirty = true
		}
	} else if att["cancel_requested"] != "1" && att["cancel_pending"] != "1" {
		att["cancel_pending"] = "1"
		dirty = true
	}
	if dirty {
		f.zset(keys[2])[aid] = now
	}
	return state, nil
}

func mirrorCancelOfferedAttempt(f *Server, keys, args []string) (any, *replyError) {
	if len(keys) != 5 || len(args) != 3 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	now, aid, jobID := atoi(args[0]), args[1], args[2]
	base, ok := poolShapeBase(keys[0], ":ctr")
	if !ok || aid == "" || jobID == "" || keys[1] != base+":att:"+aid || keys[2] != base+":leases" || keys[3] != base+":budget_actions" || keys[4] != base+":cancel_actions" {
		return nil, errReply("ERR_BAD_INPUT")
	}
	att := f.hash(keys[1])
	state, exists := att["state"]
	if !exists {
		return nil, errReply("ERR_NO_ATTEMPT")
	}
	if att["job"] != jobID {
		return nil, errReply("ERR_ATTEMPT_CONFLICT")
	}
	if state == "succeeded" || state == "failed" || state == "cancelled" {
		return state, nil
	}
	if state != "offered" {
		return state, nil
	}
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
			ctr := f.hash(keys[0])
			key := "reserved:" + holder
			if reserved := atoi(ctr[key]); reserved > 0 {
				ctr[key] = strconv.FormatInt(reserved-1, 10)
			}
		}
		delete(att, "capacity_reserved")
	}
	delete(f.zset(keys[2]), aid)
	f.zset(keys[3])[aid] = now
	delete(f.zset(keys[4]), aid)
	return "cancelled", nil
}

func mirrorAckLifecycleAction(f *Server, keys, args []string) (any, *replyError) {
	if len(keys) != 2 || len(args) != 2 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	base, ok := poolShapeBase(keys[0], ":budget_actions")
	observed := args[1]
	if !ok || checkID("attempt", args[0]) != nil || keys[1] != base+":att:"+args[0] ||
		(observed != "offered" && observed != "claimed" && observed != "running" && observed != "reconciling") {
		return nil, errReply("ERR_BAD_INPUT")
	}
	if _, ok := f.zset(keys[0])[args[0]]; !ok {
		return int64(0), nil
	}
	if f.hash(keys[1])["state"] != observed {
		return int64(0), nil
	}
	delete(f.zset(keys[0]), args[0])
	return int64(1), nil
}

func mirrorAckBudgetAction(f *Server, keys, args []string) (any, *replyError) {
	if _, ok := f.zsets[keys[0]][args[0]]; !ok {
		return int64(0), nil
	}
	delete(f.zsets[keys[0]], args[0])
	return int64(1), nil
}

func mirrorDeferBudgetAction(f *Server, keys, args []string) (any, *replyError) {
	if _, ok := f.zsets[keys[0]][args[0]]; !ok {
		return int64(0), nil
	}
	f.zsets[keys[0]][args[0]] = atoi(args[1])
	return int64(1), nil
}

func mirrorDeferCancellationAction(f *Server, keys, args []string) (any, *replyError) {
	if len(keys) != 1 || len(args) != 2 || !strings.HasSuffix(keys[0], ":cancel_actions") {
		return nil, errReply("ERR_BAD_INPUT")
	}
	return mirrorDeferBudgetAction(f, keys, args)
}

func mirrorAckCancellationAction(f *Server, keys, args []string) (any, *replyError) {
	if len(keys) != 1 || len(args) != 1 || !strings.HasSuffix(keys[0], ":cancel_actions") {
		return nil, errReply("ERR_BAD_INPUT")
	}
	if _, ok := f.zsets[keys[0]][args[0]]; !ok {
		return int64(0), nil
	}
	delete(f.zsets[keys[0]], args[0])
	return int64(1), nil
}

func mirrorReapResv(f *Server, keys, args []string) (any, *replyError) {
	now := atoi(args[0])
	expired := []string{}
	for m, s := range f.zsets[keys[2]] {
		if s <= now {
			expired = append(expired, m)
		}
	}
	sort.Slice(expired, func(i, j int) bool {
		a, b := expired[i], expired[j]
		if f.zsets[keys[2]][a] == f.zsets[keys[2]][b] {
			return a < b
		}
		return f.zsets[keys[2]][a] < f.zsets[keys[2]][b]
	})
	expired = expired[:min(len(expired), int(atoi(args[1])))]
	reaped := int64(0)
	for _, rid := range expired {
		if raw, ok := fakeGet(f, keys[1], rid); ok {
			bud := f.hash(keys[0])
			reserved := atoi(bud["reserved"]) - atoi(raw)
			if reserved < 0 {
				reserved = 0
			}
			bud["reserved"] = strconv.FormatInt(reserved, 10)
			delete(f.db[keys[1]], rid)
			reaped++
		}
		delete(f.zset(keys[2]), rid)
	}
	return reaped, nil
}

var scriptImpls = map[string]scriptImpl{
	"offer_attempt":                mirrorOffer,
	"claim_attempt":                mirrorClaim,
	"renew_lease":                  mirrorRenew,
	"complete_attempt":             mirrorComplete,
	"cancel_offered_attempt":       mirrorCancelOfferedAttempt,
	"request_attempt_cancellation": mirrorRequestAttemptCancellation,
	"heartbeat_system":             mirrorHeartbeatSystem,
	"append_attempt_logs":          mirrorAppendAttemptLogs,
	"reap_expired_leases":          mirrorReapLeases,
	"budget_reserve":               mirrorReserve,
	"budget_extend_reservation":    mirrorExtendReservation,
	"budget_protect_reservation":   mirrorProtectReservation,
	"budget_release":               mirrorRelease,
	"budget_settle":                mirrorSettle,
	"enqueue_budget_action":        mirrorEnqueueBudgetAction,
	"ack_budget_action":            mirrorAckBudgetAction,
	"ack_lifecycle_action":         mirrorAckLifecycleAction,
	"retry_budget_action":          mirrorDeferBudgetAction,
	"retry_cancellation_action":    mirrorDeferCancellationAction,
	"ack_cancellation_action":      mirrorAckCancellationAction,
	"reap_expired_reservations":    mirrorReapResv,
}
