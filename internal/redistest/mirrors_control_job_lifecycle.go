package redistest

import (
	"strconv"
	"strings"
)

func mirrorControlPRAdmissionBarrierAcquire(f *Server, keys, args []string) (any, *ReplyError) {
	if len(keys) != 2 || len(args) != 5 {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	nowMs, repositoryID, pullNumber, holderID, ttlMS := atoi(args[0]), atoi(args[1]), atoi(args[2]), args[3], atoi(args[4])
	base, shapeOK := poolShapeBase(keys[1], ":adm")
	expiresAt, expOK := safeAddExpiry(nowMs, ttlMS)
	if holderID == "" || repositoryID < 1 || pullNumber < 1 || !expOK || !shapeOK ||
		!validPullRequestAdmissionBarrierKey(base, keys[0]) || keys[0] == base+":pr-cancel:none" {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	h := f.Hash(keys[0])
	if atoi(h["expires_at_ms"]) > nowMs && h["holder_id"] != "" && h["holder_id"] != holderID {
		return nil, ErrReply("ERR_ADMISSION_BARRIER_HELD")
	}
	h["holder_id"] = holderID
	h["repository_id"] = strconv.FormatInt(repositoryID, 10)
	h["pull_number"] = strconv.FormatInt(pullNumber, 10)
	h["expires_at_ms"] = strconv.FormatInt(expiresAt, 10)
	h["updated_ms"] = strconv.FormatInt(nowMs, 10)
	return expiresAt, nil
}

func validPRBarrierReleaseInput(keys []string, repositoryID, pullNumber int64, holderID, reportPayload string, reportTTL int64) bool {
	base, shapeOK := poolShapeBase(keys[1], ":adm")
	if !shapeOK || holderID == "" || repositoryID < 1 || pullNumber < 1 || (reportPayload != "" && reportTTL < 1) {
		return false
	}
	return validPullRequestAdmissionBarrierKey(base, keys[0]) && keys[0] != base+":pr-cancel:none" &&
		validPullRequestCancellationReportKeyShape(base, keys[2])
}

func mirrorControlPRAdmissionBarrierRelease(f *Server, keys, args []string) (any, *ReplyError) {
	if len(keys) != 3 || len(args) != 6 {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	nowMs, repositoryID, pullNumber, holderID, reportPayload, reportTTL := atoi(args[0]), atoi(args[1]), atoi(args[2]), args[3], args[4], atoi(args[5])
	if !validPRBarrierReleaseInput(keys, repositoryID, pullNumber, holderID, reportPayload, reportTTL) {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	h, exists := f.DB[keys[0]]
	if !exists || atoi(h["expires_at_ms"]) <= nowMs {
		if exists {
			delete(f.DB, keys[0])
		}
		return int64(0), nil
	}
	if h["holder_id"] != holderID {
		return nil, ErrReply("ERR_ADMISSION_BARRIER_HELD")
	}
	if reportPayload != "" {
		f.Hash(keys[2])["__str__"] = reportPayload
	}
	delete(f.DB, keys[0])
	return int64(1), nil
}

func validJobClass(v string) bool {
	return v == "queued" || v == "active" || v == "none"
}

func validJobIndexKeyPairs(base string, keys []string) bool {
	return validSHA256OrNoneKey(base+":idx:pr:", keys[6]) && validSHA256OrNoneKey(base+":idx:pr:", keys[7]) &&
		validSHA256OrNoneKey(base+":idx:dedupe:", keys[8]) && validSHA256OrNoneKey(base+":idx:dedupe:", keys[9]) &&
		validJobStateOrNoneKey(base+":idx:state:", keys[10]) && validJobStateOrNoneKey(base+":idx:state:", keys[11]) &&
		validSHA256OrNoneKey(base+":idx:tenant:", keys[12]) && validSHA256OrNoneKey(base+":idx:tenant:", keys[13]) &&
		validJobRepoOrNoneKey(base+":idx:repo:", keys[14]) && validJobRepoOrNoneKey(base+":idx:repo:", keys[15]) &&
		validSHA256OrNoneKey(base+":idx:pool:", keys[16]) && validSHA256OrNoneKey(base+":idx:pool:", keys[17])
}

func validJobSaveKeys(base, id string, concEnabled bool, keys []string) bool {
	if keys[0] != base+":ent:"+id || !validControlJobConcurrencyKey(base, keys[4], concEnabled) ||
		keys[5] != base+":idx:conc_queued" || keys[18] != base+":dep:down:"+id || keys[19] != base+":idx:deps_dirty" {
		return false
	}
	return validJobIndexKeyPairs(base, keys)
}

func validJobSaveArgs(base, id, payload string, ifMatch int64, oldClass, newClass, concFlag, concGroupMember string, keys []string) bool {
	concEnabled := concFlag == "1"
	if id == "" || payload == "" || ifMatch < 1 || !validJobClass(oldClass) || !validJobClass(newClass) {
		return false
	}
	if (concFlag != "" && concFlag != "1") || (!concEnabled && concGroupMember != "") {
		return false
	}
	return validJobSaveKeys(base, id, concEnabled, keys)
}

func mirrorControlJobSave(f *Server, keys, args []string) (any, *ReplyError) {
	if len(keys) != 20 || len(args) < 9 {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	nowMs, id, ifMatch, payload := atoi(args[0]), args[1], atoi(args[2]), args[3]
	tenant, oldClass, newClass := args[4], args[5], args[6]
	concEnabled, concGroupMember := args[7] == "1", args[8]
	base, ok := controlJobBase(keys)
	if !ok || !validJobSaveArgs(base, id, payload, ifMatch, oldClass, newClass, args[7], concGroupMember, keys) {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	tenantKey, ok := controlTenantField(tenant)
	if !ok {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	if rerr := checkEntityRevision(f, keys[0], ifMatch); rerr != nil {
		return nil, rerr
	}
	holder, holderExists, pending, rerr := loadInitialConcurrency(f, keys[4], concEnabled)
	if rerr != nil {
		return nil, rerr
	}
	nextRev := commitJobSaveEntity(f, keys, id, payload, nowMs, ifMatch, tenantKey, oldClass, newClass)
	if rerr := syncJobSaveConcurrency(f, keys, id, tenantKey, newClass, concEnabled, concGroupMember, holder, holderExists, pending); rerr != nil {
		return nil, rerr
	}
	syncJobSaveIndexes(f, base, keys, id, newClass)
	return nextRev, nil
}

func checkEntityRevision(f *Server, key string, ifMatch int64) *ReplyError {
	cur, ok := fakeGet(f, key, "rev")
	if !ok {
		return ErrReply("ERR_NOT_FOUND")
	}
	if atoi(cur) != ifMatch {
		return ErrReply("ERR_REVISION_MISMATCH")
	}
	return nil
}

func commitJobSaveEntity(f *Server, keys []string, id, payload string, nowMs, ifMatch int64, tenantKey, oldClass, newClass string) int64 {
	nextRev := ifMatch + 1
	h := f.Hash(keys[0])
	h["rev"] = strconv.FormatInt(nextRev, 10)
	h["payload"] = payload
	h["updated_ms"] = strconv.FormatInt(nowMs, 10)
	f.ZSet(keys[1])[id] = 0
	if oldClass != "none" && oldClass != newClass {
		field := tenantKey + ":" + oldClass
		if n := atoi(f.Hash(keys[2])[field]); n > 0 {
			f.Hash(keys[2])[field] = strconv.FormatInt(n-1, 10)
		}
	}
	if newClass != "none" && oldClass != newClass {
		field := tenantKey + ":" + newClass
		f.Hash(keys[2])[field] = strconv.FormatInt(atoi(f.Hash(keys[2])[field])+1, 10)
	}
	return nextRev
}

func syncJobSaveConcurrency(
	f *Server, keys []string, id, tenantKey, newClass string,
	concEnabled bool, concGroupMember, holder string, holderExists bool, pending []jobConcurrencyPendingEntry,
) *ReplyError {
	memberKey := tenantKey + ":" + id
	if newClass == "none" {
		delete(f.Hash(keys[3]), memberKey)
		if !concEnabled {
			return nil
		}
		if !releaseConcurrencyJob(f, keys[4], id) {
			return ErrReply("ERR_CONCURRENCY_CONFLICT")
		}
		updateConcQueuedIndexAfterRelease(f, keys, tenantKey, id, concGroupMember, holder, holderExists)
		return nil
	}
	f.Hash(keys[3])[memberKey] = newClass
	if concEnabled && concGroupMember != "" {
		if newClass == "queued" || len(pending) > 0 || (holderExists && f.Hash(keys[3])[tenantKey+":"+holder] == "queued") {
			f.ZSet(keys[5])[concGroupMember] = 0
		} else {
			delete(f.ZSets[keys[5]], concGroupMember)
		}
	}
	return nil
}

func updateConcQueuedIndexAfterRelease(f *Server, keys []string, tenantKey, id, concGroupMember, prevHolder string, prevExists bool) {
	if concGroupMember == "" {
		return
	}
	remHolder, hExists, remPending, _ := concurrencyState(f, keys[4])
	promoted := prevExists && prevHolder == id && hExists
	if len(remPending) > 0 || promoted || (hExists && f.Hash(keys[3])[tenantKey+":"+remHolder] == "queued") {
		f.ZSet(keys[5])[concGroupMember] = 0
	} else {
		delete(f.ZSets[keys[5]], concGroupMember)
	}
}

func syncJobSaveIndexes(f *Server, base string, keys []string, id, newClass string) {
	syncConditionalIndex(f, keys[6], keys[7], base+":idx:pr:none", id, newClass != "none")
	syncConditionalIndex(f, keys[8], keys[9], base+":idx:dedupe:none", id, newClass == "queued")
	swapZSetIndex(f, keys[10], keys[11], base+":idx:state:none", id)
	swapZSetIndex(f, keys[12], keys[13], base+":idx:tenant:none", id)
	swapZSetIndex(f, keys[14], keys[15], base+":idx:repo:none", id)
	swapZSetIndex(f, keys[16], keys[17], base+":idx:pool:none", id)
	if keys[10] != keys[11] && isTerminalJobStateKey(base, keys[11]) && len(f.ZSets[keys[18]]) > 0 {
		f.ZSet(keys[19])[id] = 0
	}
}

func syncConditionalIndex(f *Server, oldKey, newKey, noneKey, id string, keep bool) {
	if oldKey != noneKey && (!keep || oldKey != newKey) {
		delete(f.ZSets[oldKey], id)
	}
	if newKey != noneKey {
		if keep {
			f.ZSet(newKey)[id] = 0
		} else {
			delete(f.ZSets[newKey], id)
		}
	}
}

func isTerminalJobStateKey(base, key string) bool {
	return key == base+":idx:state:succeeded" ||
		key == base+":idx:state:failed" ||
		key == base+":idx:state:cancelled"
}

func validJobRemoveKeys(base, id string, concEnabled bool, keys []string) bool {
	return keys[0] == base+":ent:"+id &&
		validControlJobConcurrencyKey(base, keys[4], concEnabled) &&
		keys[5] == base+":idx:conc_queued" &&
		validSHA256OrNoneKey(base+":idx:pr:", keys[6]) &&
		validSHA256OrNoneKey(base+":idx:dedupe:", keys[7]) &&
		validJobStateOrNoneKey(base+":idx:state:", keys[8]) &&
		validSHA256OrNoneKey(base+":idx:tenant:", keys[9]) &&
		validJobRepoOrNoneKey(base+":idx:repo:", keys[10]) &&
		validSHA256OrNoneKey(base+":idx:pool:", keys[11]) &&
		keys[12] == base+":dep:down:"+id &&
		keys[13] == base+":idx:deps_dirty"
}

func validJobRemoveArgs(base, id string, ifMatch int64, oldClass, concFlag, concGroupMember string, keys []string) bool {
	concEnabled := concFlag == "1"
	if id == "" || ifMatch < 1 || !validJobClass(oldClass) || (concFlag != "" && concFlag != "1") || (!concEnabled && concGroupMember != "") {
		return false
	}
	return validJobRemoveKeys(base, id, concEnabled, keys)
}

func mirrorControlJobRemove(f *Server, keys, args []string) (any, *ReplyError) {
	if len(keys) != 14 || len(args) < 6 {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	id, ifMatch, tenant, oldClass := args[0], atoi(args[1]), args[2], args[3]
	concEnabled, concGroupMember := args[4] == "1", args[5]
	base, ok := controlJobBase(keys)
	if !ok || !validJobRemoveArgs(base, id, ifMatch, oldClass, args[4], concGroupMember, keys) {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	if rerr := checkEntityRevision(f, keys[0], ifMatch); rerr != nil {
		return nil, rerr
	}
	delete(f.DB, keys[0])
	delete(f.ZSets[keys[1]], id)
	if concEnabled {
		if rerr := releaseRemovedJobConcurrency(f, keys, tenant, id, concGroupMember); rerr != nil {
			return nil, rerr
		}
	}
	for _, key := range keys[6:12] {
		if !strings.HasSuffix(key, ":none") {
			delete(f.ZSets[key], id)
		}
	}
	if len(f.ZSets[keys[12]]) > 0 {
		f.ZSet(keys[13])[id] = 0
	}
	if rerr := decrementRemovedJobQuota(f, keys, tenant, id, oldClass); rerr != nil {
		return nil, rerr
	}
	return int64(1), nil
}

func releaseRemovedJobConcurrency(f *Server, keys []string, tenant, id, concGroupMember string) *ReplyError {
	prevHolder, prevExists, _, _ := concurrencyState(f, keys[4])
	if !releaseConcurrencyJob(f, keys[4], id) {
		return ErrReply("ERR_CONCURRENCY_CONFLICT")
	}
	if concGroupMember != "" {
		tenantKey, ok := controlTenantField(tenant)
		if !ok {
			return ErrReply("ERR_BAD_INPUT")
		}
		updateConcQueuedIndexAfterRelease(f, keys, tenantKey, id, concGroupMember, prevHolder, prevExists)
	}
	return nil
}

func decrementRemovedJobQuota(f *Server, keys []string, tenant, id, oldClass string) *ReplyError {
	if oldClass == "none" {
		return nil
	}
	tenantKey, ok := controlTenantField(tenant)
	if !ok {
		return ErrReply("ERR_BAD_INPUT")
	}
	field := tenantKey + ":" + oldClass
	if n := atoi(f.Hash(keys[2])[field]); n > 0 {
		f.Hash(keys[2])[field] = strconv.FormatInt(n-1, 10)
	}
	delete(f.Hash(keys[3]), tenantKey+":"+id)
	return nil
}

func mirrorControlJobJournalMutation(f *Server, keys, args []string, mutationArg, journalArg, ttlArg, lifecycleArg, nowArg int, inner func() (any, *ReplyError)) (any, *ReplyError) {
	if len(keys) < 9 {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	base, ok := controlJobBase(keys)
	if !ok || !validEntityJournalAt(base, args[mutationArg], args[journalArg], atoi(args[nowArg]), atoi(args[ttlArg]), keys, 4) {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	if !lifecycleMatches(f, keys[0], args[lifecycleArg]) {
		return nil, ErrReply("ERR_REVISION_MISMATCH")
	}
	res, rerr := inner()
	if rerr != nil {
		return nil, rerr
	}
	if !writeEntityJournalAt(f, base, args[mutationArg], args[journalArg], atoi(args[nowArg]), atoi(args[ttlArg]), keys, 4) {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	return res, nil
}

func mirrorControlJobSaveJournal(f *Server, keys, args []string) (any, *ReplyError) {
	if len(keys) != 24 || len(args) < 13 {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	return mirrorControlJobJournalMutation(f, keys, args, 7, 8, 9, 10, 0, func() (any, *ReplyError) {
		innerKeys := append(append([]string{}, keys[:4]...), keys[8:24]...)
		innerArgs := append(append([]string{}, args[:7]...), args[11], args[12])
		return mirrorControlJobSave(f, innerKeys, innerArgs)
	})
}

func mirrorControlJobRemoveJournal(f *Server, keys, args []string) (any, *ReplyError) {
	if len(keys) != 18 || len(args) < 11 {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	return mirrorControlJobJournalMutation(f, keys, args, 5, 6, 7, 8, 4, func() (any, *ReplyError) {
		innerKeys := append(append([]string{}, keys[:4]...), keys[8:18]...)
		innerArgs := append(append([]string{}, args[:4]...), args[9], args[10])
		return mirrorControlJobRemove(f, innerKeys, innerArgs)
	})
}

func parseConcPromoteInput(keys, args []string) (string, bool, bool) {
	var concGroupMember string
	var hasConcIdx bool
	switch {
	case len(keys) == 3 && len(args) == 1 && args[0] != "":
		hasConcIdx = true
		concGroupMember = args[0]
	case len(keys) == 2 && len(args) == 0:
	default:
		return "", false, false
	}
	base, ok := poolShapeBase(keys[0], ":idx")
	if !ok || keys[1] == base+":conc:none" || !strings.HasPrefix(keys[1], base+":conc:") || (hasConcIdx && keys[2] != base+":idx:conc_queued") {
		return "", false, false
	}
	return concGroupMember, hasConcIdx, true
}

func mirrorControlJobConcurrencyPromote(f *Server, keys, args []string) (any, *ReplyError) {
	concGroupMember, hasConcIdx, ok := parseConcPromoteInput(keys, args)
	if !ok {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	_, holderExists, pending, valid := concurrencyState(f, keys[1])
	if !valid {
		return nil, ErrReply("ERR_CONCURRENCY_CONFLICT")
	}
	if holderExists {
		return "", nil
	}
	if len(pending) == 0 {
		if hasConcIdx {
			delete(f.ZSets[keys[2]], concGroupMember)
		}
		return "", nil
	}
	promoted := pending[0].ID
	writeConcurrencyState(f, keys[1], promoted, true, pending[1:])
	if hasConcIdx {
		f.ZSet(keys[2])[concGroupMember] = 0
	}
	return promoted, nil
}

func mirrorControlJobConcurrencyPrune(f *Server, keys, args []string) (any, *ReplyError) {
	if len(keys) != 3 || len(args) != 2 || args[0] == "" {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	concGroupMember, expectedActiveHolder := args[0], args[1]
	base, ok := poolShapeBase(keys[0], ":idx")
	if !ok || keys[1] == base+":conc:none" || !strings.HasPrefix(keys[1], base+":conc:") || keys[2] != base+":idx:conc_queued" {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	holder, holderExists, pending, valid := concurrencyState(f, keys[1])
	if !valid {
		return nil, ErrReply("ERR_CONCURRENCY_CONFLICT")
	}
	if len(pending) > 0 {
		return int64(0), nil
	}
	if !holderExists || (expectedActiveHolder != "" && holder == expectedActiveHolder) {
		delete(f.ZSets[keys[2]], concGroupMember)
		return int64(1), nil
	}
	return int64(0), nil
}

func mirrorControlJobConcurrencyReleaseHolder(f *Server, keys, args []string) (any, *ReplyError) {
	if len(keys) != 3 || len(args) != 2 || args[0] == "" || args[1] == "" {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	concGroupMember, expectedHolder := args[0], args[1]
	base, ok := poolShapeBase(keys[0], ":idx")
	if !ok || keys[1] == base+":conc:none" || !strings.HasPrefix(keys[1], base+":conc:") || keys[2] != base+":idx:conc_queued" {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	holder, holderExists, pending, valid := concurrencyState(f, keys[1])
	if !valid {
		return nil, ErrReply("ERR_CONCURRENCY_CONFLICT")
	}
	if holderExists && holder != expectedHolder {
		return "", nil
	}
	if len(pending) == 0 {
		writeConcurrencyState(f, keys[1], "", false, nil)
		delete(f.ZSets[keys[2]], concGroupMember)
		return "", nil
	}
	promoted := pending[0].ID
	writeConcurrencyState(f, keys[1], promoted, true, pending[1:])
	f.ZSet(keys[2])[concGroupMember] = 0
	return promoted, nil
}
