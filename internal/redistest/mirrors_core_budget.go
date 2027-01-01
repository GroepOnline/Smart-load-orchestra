package redistest

import (
	"cmp"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/redistest/cachemirror"
)

var coreScriptImpls = map[string]scriptImpl{
	"offer_attempt":                     mirrorOffer,
	"claim_attempt":                     mirrorClaim,
	"renew_lease":                       mirrorRenew,
	"complete_attempt":                  mirrorComplete,
	"cancel_offered_attempt":            mirrorCancelOfferedAttempt,
	"request_attempt_cancellation":      mirrorRequestAttemptCancellation,
	"heartbeat_system":                  mirrorHeartbeatSystem,
	"pool_system_assign_cas":            mirrorPoolSystemAssignCAS,
	"pool_system_outcome_cas":           mirrorPoolSystemOutcomeCAS,
	"append_attempt_logs":               mirrorAppendAttemptLogs,
	"reap_expired_leases":               mirrorReapLeases,
	"reap_draining_system_leases":       mirrorReapDrainingSystemLeases,
	"pool_system_leases_backfill_entry": mirrorPoolSystemLeasesBackfillEntry,
	"budget_reserve":                    mirrorReserve,
	"budget_extend_reservation":         mirrorExtendReservation,
	"budget_protect_reservation":        mirrorProtectReservation,
	"budget_release":                    mirrorRelease,
	"budget_settle":                     mirrorSettle,
	"enqueue_budget_action":             mirrorEnqueueBudgetAction,
	"ack_budget_action":                 mirrorAckBudgetAction,
	"ack_lifecycle_action":              mirrorAckLifecycleAction,
	"retry_budget_action":               mirrorDeferBudgetAction,
	"retry_cancellation_action":         mirrorDeferCancellationAction,
	"ack_cancellation_action":           mirrorAckCancellationAction,
	"cleanup_cancellation_placeholder":  mirrorCleanupCancellationPlaceholder,
	"reap_expired_reservations":         mirrorReapResv,
}

type psiFields struct {
	cpu, mem, io, asOf string
	present            bool
}

func parsePSIFields(args []string) (psiFields, *ReplyError) {
	var p psiFields
	if len(args) > 6 {
		p.cpu = args[6]
	}
	if len(args) > 7 {
		p.mem = args[7]
	}
	if len(args) > 8 {
		p.io = args[8]
	}
	if len(args) > 9 {
		p.asOf = args[9]
	}
	p.present = p.cpu != "" || p.mem != "" || p.io != "" || p.asOf != ""
	if !p.present {
		return p, nil
	}
	if p.cpu == "" || p.mem == "" || p.io == "" || p.asOf == "" || !validPSIValues(p) {
		return psiFields{}, ErrReply("ERR_BAD_INPUT")
	}
	return p, nil
}

func validPSIValues(p psiFields) bool {
	c, cErr := strconv.ParseInt(p.cpu, 10, 64)
	m, mErr := strconv.ParseInt(p.mem, 10, 64)
	ioVal, ioErr := strconv.ParseInt(p.io, 10, 64)
	asOf, asOfErr := strconv.ParseInt(p.asOf, 10, 64)
	if cErr != nil || mErr != nil || ioErr != nil || asOfErr != nil {
		return false
	}
	return c >= 0 && c <= 100000000 && m >= 0 && m <= 100000000 &&
		ioVal >= 0 && ioVal <= 100000000 && asOf >= 1 && asOf <= 9007199254740991
}

func mirrorHeartbeatSystem(f *Server, keys, args []string) (any, *ReplyError) {
	if len(keys) != 1 || len(args) < 6 || args[0] == "" || atoi(args[1]) < 0 || atoi(args[2]) < 1 || atoi(args[3]) < 1 {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	if args[5] != "" && atoi(args[5]) < 1 {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	psi, rerr := parsePSIFields(args)
	if rerr != nil {
		return nil, rerr
	}
	h := f.Hash(keys[0])
	h["status"] = args[0]
	h["available_slots"] = args[1]
	h["cpu_millis"] = args[2]
	h["memory_bytes"] = args[3]
	h["heartbeat_ms"] = args[4]
	if args[5] != "" {
		h["disk_bytes"] = args[5]
	}
	applyPSIFields(h, psi)
	if len(args) > 10 && args[10] != "" {
		h["cached_image_digests"] = args[10]
	} else {
		delete(h, "cached_image_digests")
	}
	return int64(1), nil
}

func applyPSIFields(h map[string]string, psi psiFields) {
	if psi.present {
		h["psi_cpu_avg10_micro"] = psi.cpu
		h["psi_memory_avg10_micro"] = psi.mem
		h["psi_io_avg10_micro"] = psi.io
		h["psi_as_of_ms"] = psi.asOf
		return
	}
	delete(h, "psi_cpu_avg10_micro")
	delete(h, "psi_memory_avg10_micro")
	delete(h, "psi_io_avg10_micro")
	delete(h, "psi_as_of_ms")
}

func checkLearnCASVersion(h map[string]string, expectedRaw string) (int64, bool, *ReplyError) {
	expectedVer, err := strconv.ParseInt(expectedRaw, 10, 64)
	if err != nil || expectedVer < 0 {
		return 0, false, ErrReply("ERR_BAD_INPUT")
	}
	var curVer int64
	if raw := h["learn_ver"]; raw != "" {
		parsed, parseErr := strconv.ParseInt(raw, 10, 64)
		if parseErr != nil {
			return 0, false, nil //nolint:nilerr // Lua mirror treats malformed learn_ver as CAS mismatch
		}
		curVer = parsed
	}
	if curVer != expectedVer {
		return 0, false, nil
	}
	return curVer, true, nil
}

func mirrorPoolSystemAssignCAS(f *Server, keys, args []string) (any, *ReplyError) {
	if len(keys) < 1 || len(args) < 5 || args[2] == "" {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	h := f.Hash(keys[0])
	curVer, matched, rerr := checkLearnCASVersion(h, args[0])
	if rerr != nil {
		return nil, rerr
	}
	if !matched {
		return int64(0), nil
	}
	h["learn_ver"] = strconv.FormatInt(curVer+1, 10)
	h["learn_assignments_micro"] = args[1]
	h["learn_last_assign_attempt"] = args[2]
	if args[3] != "" {
		h["learn_gamma_micro"] = args[3]
	}
	if args[4] != "" {
		h["learn_peak_gamma_micro"] = args[4]
	}
	if len(keys) >= 2 && keys[1] != "" {
		if rerr := recordAssignWindow(f, keys[1], args); rerr != nil {
			return nil, rerr
		}
	}
	return int64(1), nil
}

func recordAssignWindow(f *Server, zKey string, args []string) *ReplyError {
	if len(args) < 8 {
		return ErrReply("ERR_BAD_INPUT")
	}
	nowMs, nErr := strconv.ParseInt(args[5], 10, 64)
	cutoff, cErr := strconv.ParseInt(args[6], 10, 64)
	ttlMs, tErr := strconv.ParseInt(args[7], 10, 64)
	if nErr != nil || cErr != nil || tErr != nil || ttlMs < 1 {
		return ErrReply("ERR_BAD_INPUT")
	}
	z := f.ZSet(zKey)
	z[args[2]] = nowMs
	for member, score := range z {
		if member != args[2] && score <= cutoff {
			delete(z, member)
		}
	}
	return nil
}

func mirrorPoolSystemOutcomeCAS(f *Server, keys, args []string) (any, *ReplyError) {
	if len(keys) != 1 || len(args) < 8 || args[7] == "" {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	h := f.Hash(keys[0])
	curVer, matched, rerr := checkLearnCASVersion(h, args[0])
	if rerr != nil {
		return nil, rerr
	}
	if !matched {
		return int64(0), nil
	}
	h["learn_ver"] = strconv.FormatInt(curVer+1, 10)
	h["learn_err_streak"] = args[1]
	h["err_streak"] = args[1]
	h["learn_latency_micro"] = args[2]
	h["learn_latency_peak_micro"] = args[3]
	h["learn_cost_micro"] = args[4]
	h["learn_has_outcome"] = args[5]
	h["learn_last_outcome_ms"] = args[6]
	h["learn_last_outcome_attempt"] = args[7]
	cachemirror.ApplyOutcomeCAS(h, args)
	return int64(1), nil
}

func mirrorReserve(f *Server, keys, args []string) (any, *ReplyError) {
	now, ttl := atoi(args[0]), atoi(args[1])
	rid := args[2]
	est := atof(args[3])
	if est <= 0 || est != float64(int64(est)) {
		return nil, ErrReply("ERR_BAD_EST")
	}
	if _, ok := fakeGet(f, keys[1], rid); ok {
		return nil, ErrReply("ERR_DUP_RESERVATION")
	}
	if _, ok := fakeGet(f, keys[3], rid); ok {
		return nil, ErrReply("ERR_DUP_RESERVATION")
	}
	bud := f.Hash(keys[0])
	limit, spent, reserved := atoi(bud["limit"]), atoi(bud["spent"]), atoi(bud["reserved"])
	if spent+reserved+int64(est) > limit {
		return nil, ErrReply("ERR_BUDGET_EXCEEDED")
	}
	reserved += int64(est)
	bud["reserved"] = strconv.FormatInt(reserved, 10)
	f.Hash(keys[1])[rid] = strconv.FormatInt(int64(est), 10)
	f.ZSet(keys[2])[rid] = now + ttl
	return []any{reserved, limit - spent - reserved}, nil
}

func lookupActiveReservation(f *Server, keys []string, rid string) (current int64, active bool, ok bool) {
	if _, settled := fakeGet(f, keys[3], rid); settled {
		return 0, false, false
	}
	if _, exists := fakeGet(f, keys[1], rid); !exists {
		return 0, false, false
	}
	if cur, isActive := f.ZSets[keys[4]][rid]; isActive {
		return cur, true, true
	}
	cur, exists := f.ZSets[keys[2]][rid]
	return cur, false, exists
}

func mirrorExtendReservation(f *Server, keys, args []string) (any, *ReplyError) {
	rid := args[0]
	expiry, now := atoi(args[1]), atoi(args[2])
	if rid == "" || expiry <= now {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	current, _, ok := lookupActiveReservation(f, keys, rid)
	if !ok {
		return nil, ErrReply("ERR_NO_RESERVATION")
	}
	effective := max(current, expiry)
	f.ZSet(keys[4])[rid] = effective
	delete(f.ZSets[keys[2]], rid)
	return effective, nil
}

func mirrorProtectReservation(f *Server, keys, args []string) (any, *ReplyError) {
	rid := args[0]
	expiry, now := atoi(args[1]), atoi(args[2])
	if rid == "" || expiry <= now {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	current, active, ok := lookupActiveReservation(f, keys, rid)
	if !ok || (!active && current <= now) {
		return nil, ErrReply("ERR_NO_RESERVATION")
	}
	effective := max(current, expiry)
	if active {
		f.ZSet(keys[4])[rid] = effective
	} else {
		f.ZSet(keys[2])[rid] = effective
	}
	return effective, nil
}

func mirrorRelease(f *Server, keys, args []string) (any, *ReplyError) {
	rid := args[0]
	raw, ok := fakeGet(f, keys[1], rid)
	if !ok {
		return int64(0), nil
	}
	bud := f.Hash(keys[0])
	reserved := max(atoi(bud["reserved"])-atoi(raw), 0)
	bud["reserved"] = strconv.FormatInt(reserved, 10)
	delete(f.DB[keys[1]], rid)
	delete(f.ZSet(keys[2]), rid)
	delete(f.ZSets[keys[4]], rid)
	return int64(1), nil
}

func parseSettleOptionalArgs(args []string) (nowMs, maxEntries, minRetentionMs int64, rerr *ReplyError) {
	var err error
	nowMs, err = strconv.ParseInt(args[2], 10, 64)
	if err != nil || nowMs < 0 {
		return 0, 0, 0, ErrReply("ERR_BAD_INPUT")
	}
	if len(args) >= 4 && args[3] != "" {
		maxEntries, err = strconv.ParseInt(args[3], 10, 64)
		if err != nil || maxEntries < 0 {
			return 0, 0, 0, ErrReply("ERR_BAD_INPUT")
		}
	}
	if len(args) >= 5 && args[4] != "" {
		minRetentionMs, err = strconv.ParseInt(args[4], 10, 64)
		if err != nil || minRetentionMs < 0 {
			return 0, 0, 0, ErrReply("ERR_BAD_INPUT")
		}
	}
	return nowMs, maxEntries, minRetentionMs, nil
}

func mirrorSettle(f *Server, keys, args []string) (any, *ReplyError) {
	if len(keys) < 6 || keys[5] == "" || len(args) < 3 || args[0] == "" {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	rid, actual := args[0], atof(args[1])
	nowMs, maxEntries, minRetentionMs, rerr := parseSettleOptionalArgs(args)
	if rerr != nil {
		return nil, rerr
	}
	bud := f.Hash(keys[0])
	if prior, ok := fakeGet(f, keys[3], rid); ok {
		return []any{int64(0), atoi(prior), atoi(bud["spent"]), atoi(bud["reserved"])}, nil
	}
	if actual < 0 || actual != float64(int64(actual)) {
		return nil, ErrReply("ERR_BAD_ACTUAL")
	}
	raw, ok := fakeGet(f, keys[1], rid)
	if !ok {
		return nil, ErrReply("ERR_NO_RESERVATION")
	}
	nextReserved := max(atoi(bud["reserved"])-atoi(raw), 0)
	if int64(actual) > atoi(bud["limit"])-atoi(bud["spent"])-nextReserved {
		return nil, ErrReply("ERR_BUDGET_EXCEEDED")
	}
	spent := atoi(bud["spent"]) + int64(actual)
	bud["spent"] = strconv.FormatInt(spent, 10)
	bud["reserved"] = strconv.FormatInt(nextReserved, 10)
	delete(f.DB[keys[1]], rid)
	delete(f.ZSet(keys[2]), rid)
	delete(f.ZSets[keys[4]], rid)
	f.Hash(keys[3])[rid] = strconv.FormatInt(int64(actual), 10)
	pruneSettledIndex(f, keys[3], keys[5], rid, nowMs, maxEntries, minRetentionMs)
	return []any{int64(1), int64(actual), spent, nextReserved}, nil
}

func pruneSettledIndex(f *Server, settledHashKey, idxKey, rid string, nowMs, maxEntries, minRetentionMs int64) {
	idx := f.ZSet(idxKey)
	idx[fmt.Sprintf("%016d:%s", nowMs, rid)] = 0
	if maxEntries <= 0 {
		return
	}
	excess := int64(len(idx)) - maxEntries
	if excess <= 0 {
		return
	}
	batch := min(int(excess), 64)
	members := make([]string, 0, len(idx))
	for m := range idx {
		members = append(members, m)
	}
	slices.Sort(members)
	cutoff := nowMs - minRetentionMs
	for _, m := range members[:batch] {
		tsRaw, oldRID, ok := strings.Cut(m, ":")
		if !ok {
			continue
		}
		ts, parseErr := strconv.ParseInt(tsRaw, 10, 64)
		if parseErr != nil || ts >= cutoff {
			break
		}
		delete(idx, m)
		if oldRID != "" {
			delete(f.Hash(settledHashKey), oldRID)
		}
	}
}

func mirrorReapResv(f *Server, keys, args []string) (any, *ReplyError) {
	now := atoi(args[0])
	expired := []string{}
	for m, s := range f.ZSets[keys[2]] {
		if s <= now {
			expired = append(expired, m)
		}
	}
	slices.SortFunc(expired, func(a, b string) int {
		return cmp.Or(cmp.Compare(f.ZSets[keys[2]][a], f.ZSets[keys[2]][b]), cmp.Compare(a, b))
	})
	expired = expired[:min(len(expired), int(atoi(args[1])))]
	var reaped int64
	for _, rid := range expired {
		if raw, ok := fakeGet(f, keys[1], rid); ok {
			bud := f.Hash(keys[0])
			reserved := max(atoi(bud["reserved"])-atoi(raw), 0)
			bud["reserved"] = strconv.FormatInt(reserved, 10)
			delete(f.DB[keys[1]], rid)
			reaped++
		}
		delete(f.ZSet(keys[2]), rid)
	}
	return reaped, nil
}
