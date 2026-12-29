package redisstore

import (
	"cmp"
	"encoding/json"
	"slices"
	"strconv"
	"strings"
	"testing"
)

func init() {
	for _, s := range ControlScripts {
		impl := controlScriptImpls[s.Name]
		if impl == nil {
			panic("redisstore: no fake mirror for control script " + s.Name)
		}
		shaToName[s.SHA] = s.Name
		scriptImpls[s.Name] = impl
	}
}

var controlScriptImpls = map[string]scriptImpl{
	"control_entity_create":                        mirrorControlEntityCreate,
	"control_entity_create_lifecycle":              mirrorControlEntityCreateLifecycle,
	"control_entity_save":                          mirrorControlEntitySave,
	"control_entity_remove":                        mirrorControlEntityRemove,
	"control_entity_save_journal":                  mirrorControlEntitySaveJournal,
	"control_entity_remove_journal":                mirrorControlEntityRemoveJournal,
	"entity_journal_complete":                      mirrorEntityJournalComplete,
	"entity_journal_reap":                          mirrorEntityJournalReap,
	"entity_journal_quarantine":                    mirrorEntityJournalQuarantine,
	"control_job_admission_create":                 mirrorControlJobAdmissionCreate,
	"control_job_save":                             mirrorControlJobSave,
	"control_job_remove":                           mirrorControlJobRemove,
	"control_job_save_journal":                     mirrorControlJobSaveJournal,
	"control_job_remove_journal":                   mirrorControlJobRemoveJournal,
	"control_job_concurrency_promote":              mirrorControlJobConcurrencyPromote,
	"control_job_concurrency_prune":                mirrorControlJobConcurrencyPrune,
	"control_job_concurrency_release_holder":       mirrorControlJobConcurrencyReleaseHolder,
	"control_job_concurrency_migrate_legacy":       mirrorControlJobConcurrencyMigrateLegacy,
	"control_job_concurrency_activate_migration":   mirrorControlJobConcurrencyActivateMigration,
	"control_job_index_backfill_entry":             mirrorControlJobIndexBackfillEntry,
	"control_job_index_backfill_complete":          mirrorControlJobIndexBackfillComplete,
	"control_approval_create_lifecycle":            mirrorControlApprovalCreateLifecycle,
	"control_approval_save":                        mirrorControlApprovalSave,
	"control_approval_save_journal":                mirrorControlApprovalSaveJournal,
	"control_approval_remove":                      mirrorControlApprovalRemove,
	"control_approval_remove_journal":              mirrorControlApprovalRemoveJournal,
	"control_approval_index_backfill_entry":        mirrorControlApprovalIndexBackfillEntry,
	"control_approval_index_backfill_complete":     mirrorControlApprovalIndexBackfillComplete,
	"control_approval_active_index_prune":          mirrorControlApprovalActiveIndexPrune,
	"control_pool_index_backfill_entry":            mirrorControlPoolIndexBackfillEntry,
	"control_pool_index_prune":                     mirrorControlPoolIndexPrune,
	"control_tenant_quota_create":                  mirrorControlTenantQuotaCreate,
	"control_tenant_quota_save_journal":            mirrorControlTenantQuotaSaveJournal,
	"control_tenant_quota_remove_journal":          mirrorControlTenantQuotaRemoveJournal,
	"control_tenant_quota_index_backfill_entry":    mirrorControlTenantQuotaIndexBackfillEntry,
	"control_tenant_quota_index_prune":             mirrorControlTenantQuotaIndexPrune,
	"control_tenant_quota_index_sync":              mirrorControlTenantQuotaIndexSync,
	"control_tenant_quota_index_backfill_complete": mirrorControlTenantQuotaIndexBackfillComplete,
	"control_rule_version_put":                     mirrorControlRuleVersionPut,
	"control_exl_acquire":                          mirrorControlExlAcquire,
	"control_exl_acquire_next":                     mirrorControlExlAcquireNext,
	"control_exl_renew":                            mirrorControlExlRenew,
	"control_exl_release":                          mirrorControlExlRelease,
	"control_exl_reap":                             mirrorControlExlReap,
	"control_idem_begin":                           mirrorControlIdemBegin,
	"control_idem_commit":                          mirrorControlIdemCommit,
	"control_idem_abort":                           mirrorControlIdemAbort,
	"control_cred_handle_put":                      mirrorControlCredHandlePut,
	"control_cred_handle_del":                      mirrorControlCredHandleDel,
	"control_outbox_append":                        mirrorControlOutboxAppend,
	"control_outbox_ack":                           mirrorControlOutboxAck,
	"control_outbox_bridge":                        mirrorControlOutboxBridge,
	"control_pool_sync_sys":                        mirrorControlPoolSyncSys,
	"control_pool_job_meta":                        mirrorControlPoolJobMeta,
	"control_budget_sync":                          mirrorControlBudgetSync,
	"control_webhook_dlq_put":                      mirrorControlWebhookDLQPut,
	"control_webhook_dlq_update":                   mirrorControlWebhookDLQUpdate,
	"control_webhook_dlq_delete":                   mirrorControlWebhookDLQDelete,
	"control_webhook_dlq_backfill":                 mirrorControlWebhookDLQBackfill,
	"control_pr_admission_barrier_acquire":         mirrorControlPRAdmissionBarrierAcquire,
	"control_pr_admission_barrier_release":         mirrorControlPRAdmissionBarrierRelease,
	"control_event_create_lifecycle":               mirrorControlEventCreateLifecycle,
	"control_event_save":                           mirrorControlEventSave,
	"control_event_save_journal":                   mirrorControlEventSaveJournal,
	"control_event_remove":                         mirrorControlEventRemove,
	"control_event_remove_journal":                 mirrorControlEventRemoveJournal,
	"control_event_index_backfill_entry":           mirrorControlEventIndexBackfillEntry,
	"control_event_index_backfill_complete":        mirrorControlEventIndexBackfillComplete,
	"control_event_filter_index_prune":             mirrorControlEventFilterIndexPrune,
	"control_event_arrival_backfill_entry":         mirrorControlEventArrivalBackfillEntry,
	"control_event_arrival_backfill_complete":      mirrorControlEventArrivalBackfillComplete,
	"control_attempt_create_lifecycle":             mirrorControlAttemptCreateLifecycle,
	"control_attempt_save":                         mirrorControlAttemptSave,
	"control_attempt_save_journal":                 mirrorControlAttemptSaveJournal,
	"control_attempt_remove":                       mirrorControlAttemptRemove,
	"control_attempt_remove_journal":               mirrorControlAttemptRemoveJournal,
	"control_attempt_active_index_prune":           mirrorControlAttemptActiveIndexPrune,
	"control_job_deps_register":                    mirrorControlJobDepsRegister,
	"control_job_deps_prune":                       mirrorControlJobDepsPrune,
	"control_event_reap":                           mirrorControlEventReap,
	"control_decision_trace_reap":                  mirrorControlDecisionTraceReap,
	"control_webhook_dlq_reap":                     mirrorControlWebhookDLQReap,
}

func mirrorControlEntityCreate(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(keys) < 2 || len(args) < 3 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	nowMs := atoi(args[0])
	id, payload := args[1], args[2]
	base, ok := poolShapeBase(keys[1], ":idx")
	if !ok || id == "" || payload == "" || keys[0] != base+":ent:"+id {
		return nil, errReply("ERR_BAD_INPUT")
	}
	if _, exists := f.db[keys[0]]; exists {
		return nil, errReply("ERR_ALREADY_EXISTS")
	}
	h := f.hash(keys[0])
	h["id"] = id
	h["rev"] = "1"
	h["payload"] = payload
	h["created_ms"] = strconv.FormatInt(nowMs, 10)
	h["updated_ms"] = strconv.FormatInt(nowMs, 10)
	f.zset(keys[1])[id] = 0
	return int64(1), nil
}

func mirrorControlEntityCreateLifecycle(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(keys) < 3 || len(args) < 3 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	id := args[1]
	base, ok := poolShapeBase(keys[1], ":idx")
	if !ok || keys[2] != base+":life:"+id {
		return nil, errReply("ERR_BAD_INPUT")
	}
	if len(keys) >= 4 {
		prefix := base + ":idx:job:"
		if len(keys[3]) <= len(prefix) || keys[3][:len(prefix)] != prefix {
			return nil, errReply("ERR_BAD_INPUT")
		}
	}
	res, rerr := mirrorControlEntityCreate(f, keys[:2], args)
	if rerr != nil {
		return nil, rerr
	}
	generation := atoi(f.hash(keys[2])["value"]) + 1
	f.hash(keys[2])["value"] = strconv.FormatInt(generation, 10)
	f.hash(keys[0])["generation"] = strconv.FormatInt(generation, 10)
	if len(keys) >= 4 {
		f.zset(keys[3])[id] = 0
	}
	return res, nil
}

func mirrorControlEventCreateLifecycle(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(keys) != 7 || len(args) != 3 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	id := args[1]
	base, ok := poolShapeBase(keys[1], ":idx")
	if !ok || keys[2] != base+":life:"+id {
		return nil, errReply("ERR_BAD_INPUT")
	}
	typePrefix := base + ":idx:type:"
	jobPrefix := base + ":idx:job:"
	if !strings.HasPrefix(keys[3], typePrefix) || len(keys[3]) <= len(typePrefix) ||
		!strings.HasPrefix(keys[4], jobPrefix) || len(keys[4]) <= len(jobPrefix) ||
		keys[5] != base+":idx:arrival" || keys[6] != base+":arrival:meta" {
		return nil, errReply("ERR_BAD_INPUT")
	}
	res, rerr := mirrorControlEntityCreateLifecycle(f, keys[:3], args)
	if rerr != nil {
		return nil, rerr
	}
	if keys[3] != base+":idx:type:none" {
		f.zset(keys[3])[id] = 0
	}
	if keys[4] != base+":idx:job:none" {
		f.zset(keys[4])[id] = 0
	}
	seq := atoi(f.hash(keys[6])["seq"]) + 1
	f.hash(keys[6])["seq"] = strconv.FormatInt(seq, 10)
	f.zset(keys[5])[id] = seq
	return res, nil
}

func mirrorControlEventSaveWith(
	f *fakeServer,
	keys, args []string,
	idxOffset, wantArgs int,
	saveEntity func(*fakeServer, []string, []string) (any, *replyError),
) (any, *replyError) {
	if len(keys) != idxOffset+4 || len(args) != wantArgs {
		return nil, errReply("ERR_BAD_INPUT")
	}
	id := args[1]
	base, ok := poolShapeBase(keys[1], ":idx")
	if !ok || id == "" {
		return nil, errReply("ERR_BAD_INPUT")
	}
	typePrefix := base + ":idx:type:"
	jobPrefix := base + ":idx:job:"
	oldType, oldJob := keys[idxOffset], keys[idxOffset+1]
	newType, newJob := keys[idxOffset+2], keys[idxOffset+3]
	if !strings.HasPrefix(oldType, typePrefix) || len(oldType) <= len(typePrefix) ||
		!strings.HasPrefix(oldJob, jobPrefix) || len(oldJob) <= len(jobPrefix) ||
		!strings.HasPrefix(newType, typePrefix) || len(newType) <= len(typePrefix) ||
		!strings.HasPrefix(newJob, jobPrefix) || len(newJob) <= len(jobPrefix) {
		return nil, errReply("ERR_BAD_INPUT")
	}
	res, rerr := saveEntity(f, keys[:idxOffset], args)
	if rerr != nil {
		return nil, rerr
	}
	typeNoop := base + ":idx:type:none"
	jobNoop := base + ":idx:job:none"
	if oldType != typeNoop && oldType != newType {
		delete(f.zset(oldType), id)
	}
	if oldJob != jobNoop && oldJob != newJob {
		delete(f.zset(oldJob), id)
	}
	if newType != typeNoop {
		f.zset(newType)[id] = 0
	}
	if newJob != jobNoop {
		f.zset(newJob)[id] = 0
	}
	return res, nil
}

func mirrorControlEventRemoveWith(
	f *fakeServer,
	keys, args []string,
	idxOffset, wantArgs int,
	removeEntity func(*fakeServer, []string, []string) (any, *replyError),
) (any, *replyError) {
	if len(keys) != idxOffset+3 || len(args) != wantArgs {
		return nil, errReply("ERR_BAD_INPUT")
	}
	id := args[0]
	base, ok := poolShapeBase(keys[1], ":idx")
	if !ok || id == "" {
		return nil, errReply("ERR_BAD_INPUT")
	}
	typePrefix := base + ":idx:type:"
	jobPrefix := base + ":idx:job:"
	typeKey, jobKey, arrivalKey := keys[idxOffset], keys[idxOffset+1], keys[idxOffset+2]
	if !strings.HasPrefix(typeKey, typePrefix) || len(typeKey) <= len(typePrefix) ||
		!strings.HasPrefix(jobKey, jobPrefix) || len(jobKey) <= len(jobPrefix) ||
		arrivalKey != base+":idx:arrival" {
		return nil, errReply("ERR_BAD_INPUT")
	}
	res, rerr := removeEntity(f, keys[:idxOffset], args)
	if rerr != nil {
		return nil, rerr
	}
	if typeKey != base+":idx:type:none" {
		delete(f.zset(typeKey), id)
	}
	if jobKey != base+":idx:job:none" {
		delete(f.zset(jobKey), id)
	}
	delete(f.zset(arrivalKey), id)
	return res, nil
}

func mirrorControlEventSave(f *fakeServer, keys, args []string) (any, *replyError) {
	return mirrorControlEventSaveWith(f, keys, args, 2, 4, mirrorControlEntitySave)
}

func mirrorControlEventRemove(f *fakeServer, keys, args []string) (any, *replyError) {
	return mirrorControlEventRemoveWith(f, keys, args, 2, 2, mirrorControlEntityRemove)
}

func mirrorControlEventSaveJournal(f *fakeServer, keys, args []string) (any, *replyError) {
	return mirrorControlEventSaveWith(f, keys, args, 6, 8, mirrorControlEntitySaveJournal)
}

func mirrorControlEventRemoveJournal(f *fakeServer, keys, args []string) (any, *replyError) {
	return mirrorControlEventRemoveWith(f, keys, args, 6, 7, mirrorControlEntityRemoveJournal)
}

func mirrorControlEventIndexBackfillEntry(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(keys) != 3 || len(args) != 1 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	id := args[0]
	if id == "" {
		return nil, errReply("ERR_BAD_INPUT")
	}
	base, ok := poolShapeBase(keys[0], ":ent:"+id)
	if !ok {
		return nil, errReply("ERR_BAD_INPUT")
	}
	typePrefix := base + ":idx:type:"
	jobPrefix := base + ":idx:job:"
	if !strings.HasPrefix(keys[1], typePrefix) || len(keys[1]) <= len(typePrefix) ||
		!strings.HasPrefix(keys[2], jobPrefix) || len(keys[2]) <= len(jobPrefix) {
		return nil, errReply("ERR_BAD_INPUT")
	}
	if _, exists := f.db[keys[0]]; !exists {
		return []any{int64(0), int64(0)}, nil
	}
	var typeIndexed, jobIndexed int64
	if keys[1] != base+":idx:type:none" {
		f.zset(keys[1])[id] = 0
		typeIndexed = 1
	}
	if keys[2] != base+":idx:job:none" {
		f.zset(keys[2])[id] = 0
		jobIndexed = 1
	}
	return []any{typeIndexed, jobIndexed}, nil
}

func mirrorControlEventIndexBackfillComplete(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(keys) != 1 || len(args) != 0 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	const suffix = ":idx-backfill-complete"
	if !strings.HasSuffix(keys[0], suffix) {
		return nil, errReply("ERR_BAD_INPUT")
	}
	base := strings.TrimSuffix(keys[0], suffix)
	if !strings.HasPrefix(base, "{") || !strings.HasSuffix(base, "}") || len(base) < 3 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	f.hash(keys[0])["__str__"] = "1"
	return int64(1), nil
}

func mirrorControlEventArrivalBackfillEntry(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(keys) != 3 || len(args) != 1 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	id := args[0]
	if id == "" {
		return nil, errReply("ERR_BAD_INPUT")
	}
	base, ok := poolShapeBase(keys[0], ":ent:"+id)
	if !ok || keys[1] != base+":idx:arrival" || keys[2] != base+":arrival:meta" {
		return nil, errReply("ERR_BAD_INPUT")
	}
	if _, exists := f.db[keys[0]]; !exists {
		return int64(0), nil
	}
	if _, exists := f.zset(keys[1])[id]; exists {
		return int64(0), nil
	}
	seq := atoi(f.hash(keys[2])["seq"]) + 1
	f.hash(keys[2])["seq"] = strconv.FormatInt(seq, 10)
	f.zset(keys[1])[id] = seq
	return int64(1), nil
}

func mirrorControlEventArrivalBackfillComplete(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(keys) != 1 || len(args) != 0 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	const suffix = ":idx-arrival-backfill-complete"
	if !strings.HasSuffix(keys[0], suffix) {
		return nil, errReply("ERR_BAD_INPUT")
	}
	base := strings.TrimSuffix(keys[0], suffix)
	if !strings.HasPrefix(base, "{") || !strings.HasSuffix(base, "}") || len(base) < 3 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	f.hash(keys[0])["__str__"] = "1"
	return int64(1), nil
}

func mirrorControlTenantQuotaIndexBackfillComplete(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(keys) != 1 || len(args) != 0 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	const suffix = ":idx-tenant-backfill-complete"
	if !strings.HasSuffix(keys[0], suffix) {
		return nil, errReply("ERR_BAD_INPUT")
	}
	base := strings.TrimSuffix(keys[0], suffix)
	if !strings.HasPrefix(base, "{") || !strings.HasSuffix(base, "}") || len(base) < 3 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	f.hash(keys[0])["__str__"] = "1"
	return int64(1), nil
}

func mirrorControlEntitySave(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(keys) < 2 || len(args) < 4 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	nowMs := atoi(args[0])
	id, ifMatch, payload := args[1], atoi(args[2]), args[3]
	base, ok := poolShapeBase(keys[1], ":idx")
	if !ok || id == "" || ifMatch < 1 || payload == "" || keys[0] != base+":ent:"+id {
		return nil, errReply("ERR_BAD_INPUT")
	}
	cur, ok := fakeGet(f, keys[0], "rev")
	if !ok {
		return nil, errReply("ERR_NOT_FOUND")
	}
	if atoi(cur) != ifMatch {
		return nil, errReply("ERR_REVISION_MISMATCH")
	}
	nextRev := ifMatch + 1
	h := f.hash(keys[0])
	h["rev"] = strconv.FormatInt(nextRev, 10)
	h["payload"] = payload
	h["updated_ms"] = strconv.FormatInt(nowMs, 10)
	f.zset(keys[1])[id] = 0
	return nextRev, nil
}

func mirrorControlEntityRemove(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(keys) < 2 || len(args) < 2 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	id, ifMatch := args[0], atoi(args[1])
	base, ok := poolShapeBase(keys[1], ":idx")
	if !ok || id == "" || ifMatch < 1 || keys[0] != base+":ent:"+id {
		return nil, errReply("ERR_BAD_INPUT")
	}
	if len(keys) >= 3 {
		prefix := base + ":idx:job:"
		if len(keys[2]) <= len(prefix) || keys[2][:len(prefix)] != prefix {
			return nil, errReply("ERR_BAD_INPUT")
		}
	}
	cur, ok := fakeGet(f, keys[0], "rev")
	if !ok {
		return nil, errReply("ERR_NOT_FOUND")
	}
	if atoi(cur) != ifMatch {
		return nil, errReply("ERR_REVISION_MISMATCH")
	}
	delete(f.db, keys[0])
	delete(f.zsets[keys[1]], id)
	if len(keys) >= 3 {
		delete(f.zsets[keys[2]], id)
	}
	return int64(1), nil
}

func validEntityJournalAt(base, mutationID, journal string, ttlMs int64, keys []string, at int) bool {
	return len(keys) >= at+4 && mutationID != "" && journal != "" && ttlMs >= 1 &&
		keys[at] == base+":outbox:items" && keys[at+1] == base+":outbox:pending" &&
		keys[at+2] == base+":outbox:expires" && keys[at+3] == base+":outbox:meta"
}

func writeEntityJournalAt(f *fakeServer, base, mutationID, journal string, nowMs, ttlMs int64, keys []string, at int) bool {
	if !validEntityJournalAt(base, mutationID, journal, ttlMs, keys, at) {
		return false
	}
	seq := atoi(f.hash(keys[at+3])["seq"]) + 1
	f.hash(keys[at+3])["seq"] = strconv.FormatInt(seq, 10)
	f.hash(keys[at])[mutationID] = journal
	f.zset(keys[at+1])[mutationID] = int64(seq)
	f.zset(keys[at+2])[mutationID] = nowMs + ttlMs
	return true
}

func writeEntityJournal(f *fakeServer, base, mutationID, journal string, nowMs, ttlMs int64, keys []string) bool {
	return writeEntityJournalAt(f, base, mutationID, journal, nowMs, ttlMs, keys, 2)
}

func entityJournalBase(keys []string) (string, bool) {
	if len(keys) < 3 {
		return "", false
	}
	base, ok := poolShapeBase(keys[0], ":outbox:items")
	if !ok || keys[1] != base+":outbox:pending" || keys[2] != base+":outbox:expires" {
		return "", false
	}
	return base, true
}

func mirrorEntityJournalComplete(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(keys) < 3 || len(args) < 1 || args[0] == "" {
		return nil, errReply("ERR_BAD_INPUT")
	}
	if _, ok := entityJournalBase(keys); !ok {
		return nil, errReply("ERR_BAD_INPUT")
	}
	if _, ok := f.hash(keys[0])[args[0]]; !ok {
		return int64(0), nil
	}
	delete(f.zset(keys[1]), args[0])
	return int64(1), nil
}

func mirrorEntityJournalQuarantine(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(keys) < 4 || len(args) < 2 || args[0] == "" {
		return nil, errReply("ERR_BAD_INPUT")
	}
	base, ok := entityJournalBase(keys)
	if !ok || keys[3] != base+":outbox:quarantine" {
		return nil, errReply("ERR_BAD_INPUT")
	}
	if _, ok := f.hash(keys[0])[args[0]]; !ok {
		return int64(0), nil
	}
	delete(f.zset(keys[1]), args[0])
	f.zset(keys[3])[args[0]] = atoi(args[1])
	return int64(1), nil
}

func mirrorEntityJournalReap(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(keys) < 3 || len(args) < 2 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	if _, ok := entityJournalBase(keys); !ok {
		return nil, errReply("ERR_BAD_INPUT")
	}
	now := atoi(args[0])
	limit := atoi(args[1])
	if limit < 1 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	ids := make([]string, 0, limit)
	for id, exp := range f.zset(keys[2]) {
		if exp <= now && int64(len(ids)) < limit {
			ids = append(ids, id)
		}
	}
	var reaped int64
	for _, id := range ids {
		// A pending journal is an unacknowledged post-commit event and must
		// survive reap even when its expiry is in the past.
		if _, pending := f.zset(keys[1])[id]; pending {
			continue
		}
		delete(f.hash(keys[0]), id)
		delete(f.zset(keys[1]), id)
		delete(f.zset(keys[2]), id)
		reaped++
	}
	return reaped, nil
}

func fakeLifecycleMatches(f *fakeServer, entityKey, expected string) bool {
	if expected == "" {
		return true
	}
	generation, ok := fakeGet(f, entityKey, "generation")
	return ok && generation == expected
}

func mirrorControlEntitySaveJournal(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(keys) < 6 || len(args) < 8 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	base, ok := poolShapeBase(keys[1], ":idx")
	if !ok || !validEntityJournalAt(base, args[4], args[5], atoi(args[6]), keys, 2) {
		return nil, errReply("ERR_BAD_INPUT")
	}
	if !fakeLifecycleMatches(f, keys[0], args[7]) {
		return nil, errReply("ERR_REVISION_MISMATCH")
	}
	res, rerr := mirrorControlEntitySave(f, keys[:2], args[:4])
	if rerr != nil {
		return nil, rerr
	}
	if !writeEntityJournal(f, base, args[4], args[5], atoi(args[0]), atoi(args[6]), keys) {
		return nil, errReply("ERR_BAD_INPUT")
	}
	return res, nil
}

func mirrorControlEntityRemoveJournal(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(keys) < 6 || len(args) < 7 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	base, ok := poolShapeBase(keys[1], ":idx")
	if !ok || !validEntityJournalAt(base, args[3], args[4], atoi(args[5]), keys, 2) {
		return nil, errReply("ERR_BAD_INPUT")
	}
	if !fakeLifecycleMatches(f, keys[0], args[6]) {
		return nil, errReply("ERR_REVISION_MISMATCH")
	}
	res, rerr := mirrorControlEntityRemove(f, keys[:2], args[:2])
	if rerr != nil {
		return nil, rerr
	}
	if !writeEntityJournal(f, base, args[3], args[4], atoi(args[2]), atoi(args[5]), keys) {
		return nil, errReply("ERR_BAD_INPUT")
	}
	return res, nil
}

func controlJobBase(keys []string) (string, bool) {
	if len(keys) < 4 {
		return "", false
	}
	base, ok := poolShapeBase(keys[1], ":idx")
	if !ok || keys[2] != base+":adm" || keys[3] != base+":adm_members" {
		return "", false
	}
	return base, true
}

func controlTenantField(tenant string) (string, bool) {
	if tenant == "" {
		return "", false
	}
	return encodeLuaCJSONString(tenant), true
}

func validControlJobConcurrencyKey(base, key string, enabled bool) bool {
	if !enabled {
		return key == base+":conc:none"
	}
	return key != base+":conc:none" && strings.HasPrefix(key, base+":conc:")
}

func fakeDecodeJobConcurrencyPending(raw string) ([]JobConcurrencyPendingEntry, bool) {
	if raw == "" {
		return []JobConcurrencyPendingEntry{}, true
	}
	var pending []JobConcurrencyPendingEntry
	if err := json.Unmarshal([]byte(raw), &pending); err != nil {
		return nil, false
	}
	seen := make(map[string]struct{}, len(pending))
	for _, entry := range pending {
		if entry.ID == "" || entry.SinceMS < 0 || entry.SinceMS > 9007199254740991 {
			return nil, false
		}
		if _, duplicate := seen[entry.ID]; duplicate {
			return nil, false
		}
		seen[entry.ID] = struct{}{}
	}
	return pending, true
}

func fakeConcurrencyState(f *fakeServer, key string) (string, bool, []JobConcurrencyPendingEntry, bool) {
	fields, exists := f.db[key]
	if !exists {
		return "", false, []JobConcurrencyPendingEntry{}, true
	}
	pending, ok := fakeDecodeJobConcurrencyPending(fields["pending"])
	if !ok {
		return "", false, nil, false
	}
	holder, holderExists := fields["holder"]
	if holderExists && holder == "" {
		return "", false, nil, false
	}
	if holderExists {
		for _, entry := range pending {
			if entry.ID == holder {
				return "", false, nil, false
			}
		}
	}
	return holder, holderExists, pending, true
}

func fakeWriteConcurrencyState(f *fakeServer, key string, holder string, holderExists bool, pending []JobConcurrencyPendingEntry) {
	fields := f.hash(key)
	if holderExists {
		fields["holder"] = holder
	} else {
		delete(fields, "holder")
	}
	if len(pending) == 0 {
		delete(fields, "pending")
		return
	}
	raw, err := json.Marshal(pending)
	if err != nil {
		panic(err)
	}
	fields["pending"] = string(raw)
}

func fakeRemovePendingJob(pending []JobConcurrencyPendingEntry, id string) []JobConcurrencyPendingEntry {
	for i, entry := range pending {
		if entry.ID == id {
			return append(pending[:i], pending[i+1:]...)
		}
	}
	return pending
}

func fakeReleaseConcurrencyJob(f *fakeServer, key, id string) bool {
	holder, holderExists, pending, ok := fakeConcurrencyState(f, key)
	if !ok {
		return false
	}
	pending = fakeRemovePendingJob(pending, id)
	if holderExists && holder == id {
		if len(pending) > 0 {
			holder = pending[0].ID
			pending = pending[1:]
		} else {
			holderExists = false
			holder = ""
		}
	}
	fakeWriteConcurrencyState(f, key, holder, holderExists, pending)
	return true
}

func fakeInsertPendingJob(pending []JobConcurrencyPendingEntry, entry JobConcurrencyPendingEntry) []JobConcurrencyPendingEntry {
	return append(pending, entry)
}

func fakeJobAdmissionClass(state string) string {
	if state == "queued" {
		return "queued"
	}
	if state == "dispatching" || state == "running" || state == "reconciling" {
		return "active"
	}
	return "none"
}

func fakePendingHas(pending []JobConcurrencyPendingEntry, id string) bool {
	for _, entry := range pending {
		if entry.ID == id {
			return true
		}
	}
	return false
}

func validPullRequestAdmissionBarrierKey(base, key string) bool {
	if key == base+":pr-cancel:none" {
		return true
	}
	prefix := base + ":pr-cancel:"
	if !strings.HasPrefix(key, prefix) || len(key) != len(prefix)+64 {
		return false
	}
	for _, r := range key[len(prefix):] {
		if (r < '0' || r > '9') && (r < 'a' || r > 'f') {
			return false
		}
	}
	return true
}

func validPullRequestCancellationReportKeyShape(base, key string) bool {
	prefix := base + ":pr-cancel-report:"
	if !strings.HasPrefix(key, prefix) || len(key) != len(prefix)+64 {
		return false
	}
	for _, r := range key[len(prefix):] {
		if (r < '0' || r > '9') && (r < 'a' || r > 'f') {
			return false
		}
	}
	return true
}

func mirrorControlPRAdmissionBarrierAcquire(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(keys) != 2 || len(args) != 5 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	nowMs, repositoryID, pullNumber, holderID, ttlMS := atoi(args[0]), atoi(args[1]), atoi(args[2]), args[3], atoi(args[4])
	base, shapeOK := poolShapeBase(keys[1], ":adm")
	if len(holderID) == 0 || repositoryID < 1 || pullNumber < 1 || ttlMS < 1 || !shapeOK || !validPullRequestAdmissionBarrierKey(base, keys[0]) || keys[0] == base+":pr-cancel:none" {
		return nil, errReply("ERR_BAD_INPUT")
	}
	expiresAt := nowMs + ttlMS
	h := f.hash(keys[0])
	curExpires := atoi(h["expires_at_ms"])
	if curExpires > nowMs && h["holder_id"] != "" && h["holder_id"] != holderID {
		return nil, errReply("ERR_ADMISSION_BARRIER_HELD")
	}
	h["holder_id"] = holderID
	h["repository_id"] = strconv.FormatInt(repositoryID, 10)
	h["pull_number"] = strconv.FormatInt(pullNumber, 10)
	h["expires_at_ms"] = strconv.FormatInt(expiresAt, 10)
	h["updated_ms"] = strconv.FormatInt(nowMs, 10)
	return int64(expiresAt), nil
}

func mirrorControlPRAdmissionBarrierRelease(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(keys) != 3 || len(args) != 6 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	nowMs, repositoryID, pullNumber, holderID, reportPayload, reportTTL := atoi(args[0]), atoi(args[1]), atoi(args[2]), args[3], args[4], atoi(args[5])
	base, shapeOK := poolShapeBase(keys[1], ":adm")
	if len(holderID) == 0 || repositoryID < 1 || pullNumber < 1 || (reportPayload != "" && reportTTL < 1) || !shapeOK || !validPullRequestAdmissionBarrierKey(base, keys[0]) || keys[0] == base+":pr-cancel:none" || !validPullRequestCancellationReportKeyShape(base, keys[2]) {
		return nil, errReply("ERR_BAD_INPUT")
	}
	h, exists := f.db[keys[0]]
	if !exists || atoi(h["expires_at_ms"]) <= nowMs {
		if exists {
			delete(f.db, keys[0])
		}
		return int64(0), nil
	}
	if h["holder_id"] != holderID {
		return nil, errReply("ERR_ADMISSION_BARRIER_HELD")
	}
	if reportPayload != "" {
		f.hash(keys[2])["__str__"] = reportPayload
	}
	delete(f.db, keys[0])
	return int64(1), nil
}

func validSHA256OrNoneKey(prefix, key string) bool {
	if key == prefix+"none" {
		return true
	}
	if !strings.HasPrefix(key, prefix) || len(key) != len(prefix)+64 {
		return false
	}
	for _, r := range key[len(prefix):] {
		if (r < '0' || r > '9') && (r < 'a' || r > 'f') {
			return false
		}
	}
	return true
}

func validJobStateOrNoneKey(prefix, key string) bool {
	if !strings.HasPrefix(key, prefix) {
		return false
	}
	v := strings.TrimPrefix(key, prefix)
	switch v {
	case "none", "queued", "dispatching", "running", "reconciling", "succeeded", "failed", "cancelled":
		return true
	default:
		return false
	}
}

func validJobRepoOrNoneKey(prefix, key string) bool {
	if key == prefix+"none" {
		return true
	}
	if !strings.HasPrefix(key, prefix) {
		return false
	}
	raw := strings.TrimPrefix(key, prefix)
	if raw == "" || raw[0] == '0' {
		return false
	}
	n, err := strconv.ParseInt(raw, 10, 64)
	return err == nil && n >= 1 && n <= 9007199254740991
}

func mirrorControlJobAdmissionCreate(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(args) < 10 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	nowMs, id, payload, tenant, class := atoi(args[0]), args[1], args[2], args[3], args[4]
	maxQueued, maxActive := atoi(args[5]), atoi(args[6])
	concurrencyEnabled := args[8] == "1"
	concGroupMember := args[9]
	type supersedeMutation struct {
		ID              string `json:"id"`
		IfMatch         int64  `json:"if_match"`
		TenantID        string `json:"tenant_id"`
		Payload         string `json:"payload"`
		ConcGroupMember string `json:"conc_group_member"`
	}
	var superseded []supersedeMutation
	if err := json.Unmarshal([]byte(args[7]), &superseded); err != nil {
		return nil, errReply("ERR_BAD_INPUT")
	}
	base, ok := controlJobBase(keys)
	if len(keys) != 15+len(superseded)*5 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	barrierKey := keys[len(keys)-1]
	prIdxPrefix := base + ":idx:pr:"
	dedupeIdxPrefix := base + ":idx:dedupe:"
	stateIdxPrefix := base + ":idx:state:"
	tenantIdxPrefix := base + ":idx:tenant:"
	repoIdxPrefix := base + ":idx:repo:"
	poolIdxPrefix := base + ":idx:pool:"
	if !ok || id == "" || payload == "" || keys[0] != base+":ent:"+id || keys[4] != base+":life:"+id ||
		(class != "queued" && class != "active") || maxQueued < 0 || maxActive < 0 ||
		(args[8] != "" && args[8] != "1") || !validControlJobConcurrencyKey(base, keys[5], concurrencyEnabled) ||
		(!concurrencyEnabled && concGroupMember != "") || (concurrencyEnabled && concGroupMember == "") ||
		keys[6] != base+":idx:conc_queued" ||
		!validSHA256OrNoneKey(prIdxPrefix, keys[7]) ||
		!validSHA256OrNoneKey(dedupeIdxPrefix, keys[8]) ||
		!validJobStateOrNoneKey(stateIdxPrefix, keys[9]) ||
		!validSHA256OrNoneKey(tenantIdxPrefix, keys[10]) ||
		!validJobRepoOrNoneKey(repoIdxPrefix, keys[11]) ||
		!validSHA256OrNoneKey(poolIdxPrefix, keys[12]) ||
		keys[13] != base+":idx:state:cancelled" ||
		!validPullRequestAdmissionBarrierKey(base, barrierKey) {
		return nil, errReply("ERR_BAD_INPUT")
	}
	if barrierKey != base+":pr-cancel:none" {
		if barrier, exists := f.db[barrierKey]; exists && atoi(barrier["expires_at_ms"]) > nowMs {
			return nil, errReply("ERR_PR_ADMISSION_BARRIER")
		}
	}
	tenantKey, ok := controlTenantField(tenant)
	if !ok {
		return nil, errReply("ERR_BAD_INPUT")
	}
	if _, exists := f.db[keys[0]]; exists {
		return nil, errReply("ERR_ALREADY_EXISTS")
	}
	type concurrencyEvidence struct {
		Group            string `json:"group"`
		CancelInProgress bool   `json:"cancel_in_progress"`
	}
	type sourceEvent struct {
		Concurrency *concurrencyEvidence `json:"concurrency"`
	}
	type impactEvidence struct {
		Repo         string       `json:"repo"`
		RepositoryID int64        `json:"repository_id"`
		SourceEvent  *sourceEvent `json:"source_event"`
	}
	type jobPayload struct {
		ID       string          `json:"id"`
		TenantID string          `json:"tenant_id"`
		State    string          `json:"state"`
		Revision int64           `json:"revision"`
		Impact   *impactEvidence `json:"impact"`
	}
	repositoryKey := func(impact *impactEvidence) (string, bool) {
		if impact == nil {
			return "", true
		}
		if impact.RepositoryID < 0 || impact.RepositoryID > 9007199254740991 {
			return "", false
		}
		if impact.RepositoryID > 0 {
			return "repository-id:" + strconv.FormatInt(impact.RepositoryID, 10), true
		}
		if impact.Repo == "" {
			return "", false
		}
		return "repository-name:" + impact.Repo, true
	}
	identity := func(job jobPayload) (int64, string, bool, bool) {
		if job.Impact == nil || job.Impact.SourceEvent == nil || job.Impact.SourceEvent.Concurrency == nil {
			return 0, "", false, false
		}
		concurrency := job.Impact.SourceEvent.Concurrency
		return job.Impact.RepositoryID, concurrency.Group, concurrency.CancelInProgress, true
	}
	var admitted jobPayload
	if err := json.Unmarshal([]byte(payload), &admitted); err != nil {
		return nil, errReply("ERR_BAD_INPUT")
	}
	newRepositoryID, newGroup, newCancel, newHasConcurrency := identity(admitted)
	if newHasConcurrency && (newRepositoryID <= 0 || newRepositoryID > 9007199254740991 || newGroup == "") {
		return nil, errReply("ERR_BAD_INPUT")
	}
	initialHolder := ""
	initialHolderExists := false
	initialPending := []JobConcurrencyPendingEntry{}
	if concurrencyEnabled {
		var valid bool
		initialHolder, initialHolderExists, initialPending, valid = fakeConcurrencyState(f, keys[5])
		if !valid {
			return nil, errReply("ERR_CONCURRENCY_CONFLICT")
		}
	}
	type validatedMutation struct {
		mutation  supersedeMutation
		entKey    string
		concKey   string
		prKey     string
		dedupeKey string
		stateKey  string
		oldClass  string
	}
	mutations := make([]validatedMutation, 0, len(superseded))
	mutationByID := map[string]validatedMutation{}
	supersededQueued := int64(0)
	supersededActive := int64(0)
	seen := map[string]struct{}{}
	for i, mutation := range superseded {
		if mutation.ID == "" || mutation.ID == id || mutation.TenantID != tenant || mutation.IfMatch < 1 || mutation.Payload == "" {
			return nil, errReply("ERR_BAD_INPUT")
		}
		if _, duplicate := seen[mutation.ID]; duplicate {
			return nil, errReply("ERR_BAD_INPUT")
		}
		seen[mutation.ID] = struct{}{}
		entKey, concKey, supPRKey, supDedupeKey, supStateKey := keys[14+i*5], keys[15+i*5], keys[16+i*5], keys[17+i*5], keys[18+i*5]
		if entKey != base+":ent:"+mutation.ID ||
			(concKey != base+":conc:none" && !strings.HasPrefix(concKey, base+":conc:")) ||
			!validSHA256OrNoneKey(prIdxPrefix, supPRKey) ||
			!validSHA256OrNoneKey(dedupeIdxPrefix, supDedupeKey) ||
			!validJobStateOrNoneKey(stateIdxPrefix, supStateKey) {
			return nil, errReply("ERR_BAD_INPUT")
		}
		currentRev, exists := fakeGet(f, entKey, "rev")
		if !exists {
			return nil, errReply("ERR_NOT_FOUND")
		}
		if int64(atoi(currentRev)) != mutation.IfMatch {
			return nil, errReply("ERR_REVISION_MISMATCH")
		}
		oldRaw, _ := fakeGet(f, entKey, "payload")
		var oldJob, newJob jobPayload
		if err := json.Unmarshal([]byte(oldRaw), &oldJob); err != nil {
			return nil, errReply("ERR_REVISION_MISMATCH")
		}
		if err := json.Unmarshal([]byte(mutation.Payload), &newJob); err != nil {
			return nil, errReply("ERR_REVISION_MISMATCH")
		}
		if oldJob.ID != mutation.ID || oldJob.TenantID != tenant ||
			(oldJob.State != "queued" && oldJob.State != "dispatching" && oldJob.State != "running" && oldJob.State != "reconciling") ||
			newJob.ID != mutation.ID || newJob.TenantID != tenant || newJob.State != "cancelled" || newJob.Revision != mutation.IfMatch+1 {
			return nil, errReply("ERR_REVISION_MISMATCH")
		}
		oldRepositoryID, oldGroup, oldCancel, oldHasConcurrency := identity(oldJob)
		mutationRepositoryID, mutationGroup, mutationCancel, mutationHasConcurrency := identity(newJob)
		oldRepositoryKey, oldRepositoryValid := repositoryKey(oldJob.Impact)
		mutationRepositoryKey, mutationRepositoryValid := repositoryKey(newJob.Impact)
		if !oldRepositoryValid || !mutationRepositoryValid ||
			(oldHasConcurrency && (oldRepositoryID < 0 || oldRepositoryID > 9007199254740991 || oldGroup == "")) ||
			(mutationHasConcurrency && (mutationRepositoryID < 0 || mutationRepositoryID > 9007199254740991 || mutationGroup == "")) {
			return nil, errReply("ERR_BAD_INPUT")
		}
		if oldHasConcurrency != mutationHasConcurrency || oldRepositoryKey != mutationRepositoryKey ||
			oldRepositoryID != mutationRepositoryID || oldGroup != mutationGroup || oldCancel != mutationCancel {
			return nil, errReply("ERR_REVISION_MISMATCH")
		}
		oldClass := fakeJobAdmissionClass(oldJob.State)
		switch oldClass {
		case "queued":
			supersededQueued++
		case "active":
			supersededActive++
		}
		item := validatedMutation{mutation: mutation, entKey: entKey, concKey: concKey, prKey: supPRKey, dedupeKey: supDedupeKey, stateKey: supStateKey, oldClass: oldClass}
		if concKey != base+":conc:none" {
			mutationHolder, mutationHolderExists, mutationPending, valid := fakeConcurrencyState(f, concKey)
			if !valid {
				return nil, errReply("ERR_CONCURRENCY_CONFLICT")
			}
			isHolder := mutationHolderExists && mutationHolder == mutation.ID
			isPending := fakePendingHas(mutationPending, mutation.ID)
			if !isHolder && !isPending {
				return nil, errReply("ERR_CONCURRENCY_CONFLICT")
			}
			if concKey == keys[5] && isHolder && !newCancel {
				return nil, errReply("ERR_CONCURRENCY_CONFLICT")
			}
		}
		mutations = append(mutations, item)
		mutationByID[mutation.ID] = item
	}
	if concurrencyEnabled {
		for _, entry := range initialPending {
			if _, ok := mutationByID[entry.ID]; !ok {
				return nil, errReply("ERR_CONCURRENCY_CONFLICT")
			}
		}
		if initialHolderExists && newCancel {
			if _, ok := mutationByID[initialHolder]; !ok {
				return nil, errReply("ERR_CONCURRENCY_CONFLICT")
			}
		}
	}
	queued, _ := fakeGet(f, keys[2], tenantKey+":queued")
	active, _ := fakeGet(f, keys[2], tenantKey+":active")
	effectiveQueued := atoi(queued) - supersededQueued
	if effectiveQueued < 0 {
		effectiveQueued = 0
	}
	effectiveActive := atoi(active) - supersededActive
	if effectiveActive < 0 {
		effectiveActive = 0
	}
	if maxActive > 0 && effectiveActive >= maxActive {
		return nil, errReply("ERR_QUOTA_EXCEEDED")
	}
	if class == "queued" && maxQueued > 0 && effectiveQueued+1 > maxQueued {
		return nil, errReply("ERR_QUOTA_EXCEEDED")
	}
	for _, item := range mutations {
		h := f.hash(item.entKey)
		h["rev"] = strconv.FormatInt(item.mutation.IfMatch+1, 10)
		h["payload"] = item.mutation.Payload
		h["updated_ms"] = strconv.FormatInt(nowMs, 10)
		if item.oldClass != "none" {
			field := tenantKey + ":" + item.oldClass
			if n := atoi(f.hash(keys[2])[field]); n > 0 {
				f.hash(keys[2])[field] = strconv.FormatInt(n-1, 10)
			}
		}
		delete(f.hash(keys[3]), tenantKey+":"+item.mutation.ID)
		if item.prKey != base+":idx:pr:none" {
			delete(f.zsets[item.prKey], item.mutation.ID)
		}
		if item.dedupeKey != base+":idx:dedupe:none" {
			delete(f.zsets[item.dedupeKey], item.mutation.ID)
		}
		if item.stateKey != base+":idx:state:none" && item.stateKey != keys[13] {
			delete(f.zsets[item.stateKey], item.mutation.ID)
		}
		f.zset(keys[13])[item.mutation.ID] = 0
		if item.concKey != base+":conc:none" {
			if !fakeReleaseConcurrencyJob(f, item.concKey, item.mutation.ID) {
				return nil, errReply("ERR_CONCURRENCY_CONFLICT")
			}
			if item.concKey != keys[5] && item.mutation.ConcGroupMember != "" {
				_, holderExists, pending, _ := fakeConcurrencyState(f, item.concKey)
				if !holderExists && len(pending) == 0 {
					delete(f.zsets[keys[6]], item.mutation.ConcGroupMember)
				} else {
					f.zset(keys[6])[item.mutation.ConcGroupMember] = 0
				}
			}
		}
	}
	generation := atoi(f.hash(keys[4])["value"]) + 1
	f.hash(keys[4])["value"] = strconv.FormatInt(generation, 10)
	h := f.hash(keys[0])
	h["id"] = id
	h["rev"] = "1"
	h["generation"] = strconv.FormatInt(generation, 10)
	h["payload"] = payload
	h["created_ms"] = strconv.FormatInt(nowMs, 10)
	h["updated_ms"] = strconv.FormatInt(nowMs, 10)
	f.zset(keys[1])[id] = 0
	f.hash(keys[2])[tenantKey+":"+class] = strconv.FormatInt(atoi(f.hash(keys[2])[tenantKey+":"+class])+1, 10)
	f.hash(keys[3])[tenantKey+":"+id] = class
	if keys[7] != base+":idx:pr:none" {
		f.zset(keys[7])[id] = 0
	}
	if class == "queued" && keys[8] != base+":idx:dedupe:none" {
		f.zset(keys[8])[id] = 0
	}
	if keys[9] != base+":idx:state:none" {
		f.zset(keys[9])[id] = 0
	}
	if keys[10] != base+":idx:tenant:none" {
		f.zset(keys[10])[id] = 0
	}
	if keys[11] != base+":idx:repo:none" {
		f.zset(keys[11])[id] = 0
	}
	if keys[12] != base+":idx:pool:none" {
		f.zset(keys[12])[id] = 0
	}
	if concurrencyEnabled {
		initialWaiting := initialHolderExists || len(initialPending) > 0
		holder, holderExists, pending, valid := fakeConcurrencyState(f, keys[5])
		if !valid {
			return nil, errReply("ERR_CONCURRENCY_CONFLICT")
		}
		if initialWaiting {
			pending = fakeInsertPendingJob(pending, JobConcurrencyPendingEntry{ID: id, SinceMS: nowMs})
		} else {
			holder = id
			holderExists = true
		}
		fakeWriteConcurrencyState(f, keys[5], holder, holderExists, pending)
		if class == "queued" || len(pending) > 0 {
			f.zset(keys[6])[concGroupMember] = 0
		}
	}
	return int64(1), nil
}

func mirrorControlJobSave(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(keys) != 20 || len(args) < 9 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	nowMs, id, ifMatch, payload := atoi(args[0]), args[1], atoi(args[2]), args[3]
	tenant, oldClass, newClass := args[4], args[5], args[6]
	concurrencyEnabled := args[7] == "1"
	concGroupMember := args[8]
	base, ok := controlJobBase(keys)
	prIdxPrefix := base + ":idx:pr:"
	dedupeIdxPrefix := base + ":idx:dedupe:"
	stateIdxPrefix := base + ":idx:state:"
	tenantIdxPrefix := base + ":idx:tenant:"
	repoIdxPrefix := base + ":idx:repo:"
	poolIdxPrefix := base + ":idx:pool:"
	validClass := func(v string) bool { return v == "queued" || v == "active" || v == "none" }
	if !ok || id == "" || payload == "" || keys[0] != base+":ent:"+id || ifMatch < 1 || !validClass(oldClass) || !validClass(newClass) ||
		(args[7] != "" && args[7] != "1") || !validControlJobConcurrencyKey(base, keys[4], concurrencyEnabled) ||
		(!concurrencyEnabled && concGroupMember != "") ||
		keys[5] != base+":idx:conc_queued" ||
		!validSHA256OrNoneKey(prIdxPrefix, keys[6]) ||
		!validSHA256OrNoneKey(prIdxPrefix, keys[7]) ||
		!validSHA256OrNoneKey(dedupeIdxPrefix, keys[8]) ||
		!validSHA256OrNoneKey(dedupeIdxPrefix, keys[9]) ||
		!validJobStateOrNoneKey(stateIdxPrefix, keys[10]) ||
		!validJobStateOrNoneKey(stateIdxPrefix, keys[11]) ||
		!validSHA256OrNoneKey(tenantIdxPrefix, keys[12]) ||
		!validSHA256OrNoneKey(tenantIdxPrefix, keys[13]) ||
		!validJobRepoOrNoneKey(repoIdxPrefix, keys[14]) ||
		!validJobRepoOrNoneKey(repoIdxPrefix, keys[15]) ||
		!validSHA256OrNoneKey(poolIdxPrefix, keys[16]) ||
		!validSHA256OrNoneKey(poolIdxPrefix, keys[17]) ||
		keys[18] != base+":dep:down:"+id ||
		keys[19] != base+":idx:deps_dirty" {
		return nil, errReply("ERR_BAD_INPUT")
	}
	tenantKey, ok := controlTenantField(tenant)
	if !ok {
		return nil, errReply("ERR_BAD_INPUT")
	}
	cur, ok := fakeGet(f, keys[0], "rev")
	if !ok {
		return nil, errReply("ERR_NOT_FOUND")
	}
	if atoi(cur) != ifMatch {
		return nil, errReply("ERR_REVISION_MISMATCH")
	}
	var holder string
	var holderExists bool
	var pending []JobConcurrencyPendingEntry
	if concurrencyEnabled {
		var valid bool
		holder, holderExists, pending, valid = fakeConcurrencyState(f, keys[4])
		if !valid {
			return nil, errReply("ERR_CONCURRENCY_CONFLICT")
		}
	}
	nextRev := ifMatch + 1
	h := f.hash(keys[0])
	h["rev"] = strconv.FormatInt(nextRev, 10)
	h["payload"] = payload
	h["updated_ms"] = strconv.FormatInt(nowMs, 10)
	f.zset(keys[1])[id] = 0
	memberKey := tenantKey + ":" + id
	if oldClass != "none" && oldClass != newClass {
		field := tenantKey + ":" + oldClass
		if n := atoi(f.hash(keys[2])[field]); n > 0 {
			f.hash(keys[2])[field] = strconv.FormatInt(n-1, 10)
		}
	}
	if newClass != "none" && oldClass != newClass {
		field := tenantKey + ":" + newClass
		f.hash(keys[2])[field] = strconv.FormatInt(atoi(f.hash(keys[2])[field])+1, 10)
	}
	if newClass == "none" {
		delete(f.hash(keys[3]), memberKey)
		if concurrencyEnabled {
			if !fakeReleaseConcurrencyJob(f, keys[4], id) {
				return nil, errReply("ERR_CONCURRENCY_CONFLICT")
			}
			if concGroupMember != "" {
				remHolder, hExists, remPending, _ := fakeConcurrencyState(f, keys[4])
				promoted := holderExists && holder == id && hExists
				if len(remPending) > 0 || promoted || (hExists && f.hash(keys[3])[tenantKey+":"+remHolder] == "queued") {
					f.zset(keys[5])[concGroupMember] = 0
				} else {
					delete(f.zsets[keys[5]], concGroupMember)
				}
			}
		}
	} else {
		f.hash(keys[3])[memberKey] = newClass
		if concurrencyEnabled && concGroupMember != "" {
			if newClass == "queued" || len(pending) > 0 {
				f.zset(keys[5])[concGroupMember] = 0
			} else if holderExists && f.hash(keys[3])[tenantKey+":"+holder] == "queued" {
				f.zset(keys[5])[concGroupMember] = 0
			} else {
				delete(f.zsets[keys[5]], concGroupMember)
			}
		}
	}
	if keys[6] != base+":idx:pr:none" && (newClass == "none" || keys[6] != keys[7]) {
		delete(f.zsets[keys[6]], id)
	}
	if keys[7] != base+":idx:pr:none" {
		if newClass == "none" {
			delete(f.zsets[keys[7]], id)
		} else {
			f.zset(keys[7])[id] = 0
		}
	}
	if keys[8] != base+":idx:dedupe:none" && (newClass != "queued" || keys[8] != keys[9]) {
		delete(f.zsets[keys[8]], id)
	}
	if keys[9] != base+":idx:dedupe:none" {
		if newClass == "queued" {
			f.zset(keys[9])[id] = 0
		} else {
			delete(f.zsets[keys[9]], id)
		}
	}
	if keys[10] != base+":idx:state:none" && keys[10] != keys[11] {
		delete(f.zsets[keys[10]], id)
	}
	if keys[11] != base+":idx:state:none" {
		f.zset(keys[11])[id] = 0
	}
	if keys[12] != base+":idx:tenant:none" && keys[12] != keys[13] {
		delete(f.zsets[keys[12]], id)
	}
	if keys[13] != base+":idx:tenant:none" {
		f.zset(keys[13])[id] = 0
	}
	if keys[14] != base+":idx:repo:none" && keys[14] != keys[15] {
		delete(f.zsets[keys[14]], id)
	}
	if keys[15] != base+":idx:repo:none" {
		f.zset(keys[15])[id] = 0
	}
	if keys[16] != base+":idx:pool:none" && keys[16] != keys[17] {
		delete(f.zsets[keys[16]], id)
	}
	if keys[17] != base+":idx:pool:none" {
		f.zset(keys[17])[id] = 0
	}
	if keys[10] != keys[11] &&
		(keys[11] == base+":idx:state:succeeded" ||
			keys[11] == base+":idx:state:failed" ||
			keys[11] == base+":idx:state:cancelled") &&
		len(f.zsets[keys[18]]) > 0 {
		f.zset(keys[19])[id] = 0
	}
	return nextRev, nil
}

func mirrorControlJobRemove(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(keys) != 14 || len(args) < 6 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	id, ifMatch, tenant, oldClass := args[0], atoi(args[1]), args[2], args[3]
	concurrencyEnabled := args[4] == "1"
	concGroupMember := args[5]
	base, ok := controlJobBase(keys)
	prIdxPrefix := base + ":idx:pr:"
	dedupeIdxPrefix := base + ":idx:dedupe:"
	stateIdxPrefix := base + ":idx:state:"
	tenantIdxPrefix := base + ":idx:tenant:"
	repoIdxPrefix := base + ":idx:repo:"
	poolIdxPrefix := base + ":idx:pool:"
	if !ok || id == "" || keys[0] != base+":ent:"+id || ifMatch < 1 ||
		(oldClass != "queued" && oldClass != "active" && oldClass != "none") ||
		(args[4] != "" && args[4] != "1") || !validControlJobConcurrencyKey(base, keys[4], concurrencyEnabled) ||
		(!concurrencyEnabled && concGroupMember != "") ||
		keys[5] != base+":idx:conc_queued" ||
		!validSHA256OrNoneKey(prIdxPrefix, keys[6]) ||
		!validSHA256OrNoneKey(dedupeIdxPrefix, keys[7]) ||
		!validJobStateOrNoneKey(stateIdxPrefix, keys[8]) ||
		!validSHA256OrNoneKey(tenantIdxPrefix, keys[9]) ||
		!validJobRepoOrNoneKey(repoIdxPrefix, keys[10]) ||
		!validSHA256OrNoneKey(poolIdxPrefix, keys[11]) ||
		keys[12] != base+":dep:down:"+id ||
		keys[13] != base+":idx:deps_dirty" {
		return nil, errReply("ERR_BAD_INPUT")
	}
	cur, ok := fakeGet(f, keys[0], "rev")
	if !ok {
		return nil, errReply("ERR_NOT_FOUND")
	}
	if atoi(cur) != ifMatch {
		return nil, errReply("ERR_REVISION_MISMATCH")
	}
	delete(f.db, keys[0])
	delete(f.zsets[keys[1]], id)
	if concurrencyEnabled {
		prevHolder, prevExists, _, _ := fakeConcurrencyState(f, keys[4])
		if !fakeReleaseConcurrencyJob(f, keys[4], id) {
			return nil, errReply("ERR_CONCURRENCY_CONFLICT")
		}
		if concGroupMember != "" {
			tenantKey, ok := controlTenantField(tenant)
			if !ok {
				return nil, errReply("ERR_BAD_INPUT")
			}
			remHolder, hExists, remPending, _ := fakeConcurrencyState(f, keys[4])
			promoted := prevExists && prevHolder == id && hExists
			if len(remPending) > 0 || promoted || (hExists && f.hash(keys[3])[tenantKey+":"+remHolder] == "queued") {
				f.zset(keys[5])[concGroupMember] = 0
			} else {
				delete(f.zsets[keys[5]], concGroupMember)
			}
		}
	}
	if keys[6] != base+":idx:pr:none" {
		delete(f.zsets[keys[6]], id)
	}
	if keys[7] != base+":idx:dedupe:none" {
		delete(f.zsets[keys[7]], id)
	}
	if keys[8] != base+":idx:state:none" {
		delete(f.zsets[keys[8]], id)
	}
	if keys[9] != base+":idx:tenant:none" {
		delete(f.zsets[keys[9]], id)
	}
	if keys[10] != base+":idx:repo:none" {
		delete(f.zsets[keys[10]], id)
	}
	if keys[11] != base+":idx:pool:none" {
		delete(f.zsets[keys[11]], id)
	}
	if len(f.zsets[keys[12]]) > 0 {
		f.zset(keys[13])[id] = 0
	}
	if oldClass != "none" {
		tenantKey, ok := controlTenantField(tenant)
		if !ok {
			return nil, errReply("ERR_BAD_INPUT")
		}
		field := tenantKey + ":" + oldClass
		if n := atoi(f.hash(keys[2])[field]); n > 0 {
			f.hash(keys[2])[field] = strconv.FormatInt(n-1, 10)
		}
		delete(f.hash(keys[3]), tenantKey+":"+id)
	}
	return int64(1), nil
}

func mirrorControlJobJournalMutation(f *fakeServer, keys, args []string, mutationArg, journalArg, ttlArg, lifecycleArg, nowArg int, inner func() (any, *replyError)) (any, *replyError) {
	if len(keys) < 9 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	base, ok := controlJobBase(keys)
	if !ok || !validEntityJournalAt(base, args[mutationArg], args[journalArg], atoi(args[ttlArg]), keys, 4) {
		return nil, errReply("ERR_BAD_INPUT")
	}
	if !fakeLifecycleMatches(f, keys[0], args[lifecycleArg]) {
		return nil, errReply("ERR_REVISION_MISMATCH")
	}
	res, rerr := inner()
	if rerr != nil {
		return nil, rerr
	}
	if !writeEntityJournalAt(f, base, args[mutationArg], args[journalArg], atoi(args[nowArg]), atoi(args[ttlArg]), keys, 4) {
		return nil, errReply("ERR_BAD_INPUT")
	}
	return res, nil
}

func mirrorControlJobSaveJournal(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(keys) != 24 || len(args) < 13 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	return mirrorControlJobJournalMutation(f, keys, args, 7, 8, 9, 10, 0, func() (any, *replyError) {
		innerKeys := append(append([]string{}, keys[:4]...), keys[8:24]...)
		innerArgs := append(append([]string{}, args[:7]...), args[11], args[12])
		return mirrorControlJobSave(f, innerKeys, innerArgs)
	})
}

func mirrorControlJobRemoveJournal(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(keys) != 18 || len(args) < 11 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	return mirrorControlJobJournalMutation(f, keys, args, 5, 6, 7, 8, 4, func() (any, *replyError) {
		innerKeys := append(append([]string{}, keys[:4]...), keys[8:18]...)
		innerArgs := append(append([]string{}, args[:4]...), args[9], args[10])
		return mirrorControlJobRemove(f, innerKeys, innerArgs)
	})
}

func mirrorControlJobConcurrencyPromote(f *fakeServer, keys, args []string) (any, *replyError) {
	hasConcIdx := false
	concGroupMember := ""
	switch {
	case len(keys) == 3 && len(args) == 1:
		hasConcIdx = true
		concGroupMember = args[0]
		if concGroupMember == "" {
			return nil, errReply("ERR_BAD_INPUT")
		}
	case len(keys) == 2 && len(args) == 0:
	default:
		return nil, errReply("ERR_BAD_INPUT")
	}
	base, ok := poolShapeBase(keys[0], ":idx")
	if !ok || keys[1] == base+":conc:none" || !strings.HasPrefix(keys[1], base+":conc:") {
		return nil, errReply("ERR_BAD_INPUT")
	}
	if hasConcIdx && keys[2] != base+":idx:conc_queued" {
		return nil, errReply("ERR_BAD_INPUT")
	}
	_, holderExists, pending, valid := fakeConcurrencyState(f, keys[1])
	if !valid {
		return nil, errReply("ERR_CONCURRENCY_CONFLICT")
	}
	if holderExists {
		return "", nil
	}
	if len(pending) == 0 {
		if hasConcIdx {
			delete(f.zsets[keys[2]], concGroupMember)
		}
		return "", nil
	}
	promoted := pending[0].ID
	pending = pending[1:]
	fakeWriteConcurrencyState(f, keys[1], promoted, true, pending)
	if hasConcIdx {
		f.zset(keys[2])[concGroupMember] = 0
	}
	return promoted, nil
}

func mirrorControlJobConcurrencyPrune(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(keys) != 3 || len(args) != 2 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	concGroupMember, expectedActiveHolder := args[0], args[1]
	if concGroupMember == "" {
		return nil, errReply("ERR_BAD_INPUT")
	}
	base, ok := poolShapeBase(keys[0], ":idx")
	if !ok || keys[1] == base+":conc:none" || !strings.HasPrefix(keys[1], base+":conc:") || keys[2] != base+":idx:conc_queued" {
		return nil, errReply("ERR_BAD_INPUT")
	}
	holder, holderExists, pending, valid := fakeConcurrencyState(f, keys[1])
	if !valid {
		return nil, errReply("ERR_CONCURRENCY_CONFLICT")
	}
	if len(pending) > 0 {
		return int64(0), nil
	}
	if !holderExists || (expectedActiveHolder != "" && holder == expectedActiveHolder) {
		delete(f.zsets[keys[2]], concGroupMember)
		return int64(1), nil
	}
	return int64(0), nil
}

func mirrorControlJobConcurrencyReleaseHolder(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(keys) != 3 || len(args) != 2 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	concGroupMember, expectedHolder := args[0], args[1]
	if concGroupMember == "" || expectedHolder == "" {
		return nil, errReply("ERR_BAD_INPUT")
	}
	base, ok := poolShapeBase(keys[0], ":idx")
	if !ok || keys[1] == base+":conc:none" || !strings.HasPrefix(keys[1], base+":conc:") || keys[2] != base+":idx:conc_queued" {
		return nil, errReply("ERR_BAD_INPUT")
	}
	holder, holderExists, pending, valid := fakeConcurrencyState(f, keys[1])
	if !valid {
		return nil, errReply("ERR_CONCURRENCY_CONFLICT")
	}
	if holderExists && holder != expectedHolder {
		return "", nil
	}
	if len(pending) == 0 {
		fakeWriteConcurrencyState(f, keys[1], "", false, nil)
		delete(f.zsets[keys[2]], concGroupMember)
		return "", nil
	}
	promoted := pending[0].ID
	pending = pending[1:]
	fakeWriteConcurrencyState(f, keys[1], promoted, true, pending)
	f.zset(keys[2])[concGroupMember] = 0
	return promoted, nil
}

func mirrorControlJobIndexBackfillEntry(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(keys) != 8 || len(args) != 6 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	jobID, concGroupMember := args[0], args[1]
	expectedState, expectedTenant, expectedRepoRaw, expectedPool := args[2], args[3], args[4], args[5]
	expectedRepoID, repoErr := strconv.ParseInt(expectedRepoRaw, 10, 64)
	if jobID == "" || repoErr != nil || expectedRepoID < 0 || expectedRepoID > 9007199254740991 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	base, ok := poolShapeBase(keys[3], ":idx:conc_queued")
	if !ok || keys[0] != base+":ent:"+jobID ||
		!validSHA256OrNoneKey(base+":idx:pr:", keys[1]) ||
		!validSHA256OrNoneKey(base+":idx:dedupe:", keys[2]) ||
		!validJobStateOrNoneKey(base+":idx:state:", keys[4]) ||
		!validSHA256OrNoneKey(base+":idx:tenant:", keys[5]) ||
		!validJobRepoOrNoneKey(base+":idx:repo:", keys[6]) ||
		!validSHA256OrNoneKey(base+":idx:pool:", keys[7]) {
		return nil, errReply("ERR_BAD_INPUT")
	}
	raw, exists := fakeGet(f, keys[0], "payload")
	if !exists || raw == "" {
		return []any{int64(0), int64(0), int64(0), int64(0), int64(0)}, nil
	}
	var decoded struct {
		ID       string `json:"id"`
		State    string `json:"state"`
		TenantID string `json:"tenant_id"`
		PoolID   string `json:"pool_id"`
		Impact   *struct {
			RepositoryID int64 `json:"repository_id"`
		} `json:"impact"`
	}
	if err := json.Unmarshal([]byte(raw), &decoded); err != nil || decoded.ID != jobID {
		return nil, errReply("ERR_BAD_INPUT")
	}
	liveRepoID := int64(0)
	if decoded.Impact != nil && decoded.Impact.RepositoryID >= 1 {
		liveRepoID = decoded.Impact.RepositoryID
	}
	if decoded.State != expectedState || decoded.TenantID != expectedTenant || decoded.PoolID != expectedPool || liveRepoID != expectedRepoID {
		return []any{int64(0), int64(0), int64(0), int64(0), int64(1)}, nil
	}
	var prIndexed, dedupeIndexed, concIndexed, filterIndexed int64
	if keys[4] != base+":idx:state:none" {
		f.zset(keys[4])[jobID] = 0
		filterIndexed = 1
	}
	if keys[5] != base+":idx:tenant:none" {
		f.zset(keys[5])[jobID] = 0
		filterIndexed = 1
	}
	if keys[6] != base+":idx:repo:none" {
		f.zset(keys[6])[jobID] = 0
		filterIndexed = 1
	}
	if keys[7] != base+":idx:pool:none" {
		f.zset(keys[7])[jobID] = 0
		filterIndexed = 1
	}
	nonterminal := decoded.State == "queued" || decoded.State == "dispatching" ||
		decoded.State == "running" || decoded.State == "reconciling"
	if nonterminal {
		if keys[1] != base+":idx:pr:none" {
			f.zset(keys[1])[jobID] = 0
			prIndexed = 1
		}
		if decoded.State == "queued" {
			if keys[2] != base+":idx:dedupe:none" {
				f.zset(keys[2])[jobID] = 0
				dedupeIndexed = 1
			}
			if concGroupMember != "" {
				f.zset(keys[3])[concGroupMember] = 0
				concIndexed = 1
			}
		}
	}
	return []any{prIndexed, dedupeIndexed, concIndexed, filterIndexed, int64(0)}, nil
}

func mirrorControlJobIndexBackfillComplete(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(keys) != 1 || len(args) != 0 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	const suffix = ":idx-backfill-complete"
	if !strings.HasSuffix(keys[0], suffix) {
		return nil, errReply("ERR_BAD_INPUT")
	}
	base := strings.TrimSuffix(keys[0], suffix)
	if !strings.HasPrefix(base, "{") || !strings.HasSuffix(base, "}") || len(base) < 3 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	f.hash(keys[0])["__str__"] = "2"
	return int64(1), nil
}

func mirrorControlPoolIndexBackfillEntry(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(keys) != 2 || len(args) != 2 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	id, expectedPool := args[0], args[1]
	if id == "" || expectedPool == "" {
		return nil, errReply("ERR_BAD_INPUT")
	}
	base, ok := poolShapeBase(keys[0], ":ent:"+id)
	if !ok || keys[1] != base+":idx:pool:"+expectedPool {
		return nil, errReply("ERR_BAD_INPUT")
	}
	raw, exists := fakeGet(f, keys[0], "payload")
	if !exists || raw == "" {
		return int64(0), nil
	}
	var decoded struct {
		ID     string `json:"id"`
		PoolID string `json:"pool_id"`
	}
	if err := json.Unmarshal([]byte(raw), &decoded); err != nil || decoded.ID != id || decoded.PoolID == "" {
		return int64(3), nil
	}
	if decoded.PoolID != expectedPool {
		return int64(2), nil
	}
	f.zset(keys[1])[id] = 0
	return int64(1), nil
}

func mirrorControlPoolIndexPrune(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(keys) < 2 || len(keys) != len(args) {
		return nil, errReply("ERR_BAD_INPUT")
	}
	poolID := args[0]
	if poolID == "" {
		return nil, errReply("ERR_BAD_INPUT")
	}
	base, ok := poolShapeBase(keys[0], ":idx:pool:"+poolID)
	if !ok {
		return nil, errReply("ERR_BAD_INPUT")
	}
	for i := 1; i < len(keys); i++ {
		id := args[i]
		if id == "" || keys[i] != base+":ent:"+id {
			return nil, errReply("ERR_BAD_INPUT")
		}
	}
	var pruned int64
	z := f.zset(keys[0])
	for i := 1; i < len(keys); i++ {
		id := args[i]
		raw, exists := fakeGet(f, keys[i], "payload")
		stillMember := false
		if exists && raw != "" {
			var decoded struct {
				ID     string `json:"id"`
				PoolID string `json:"pool_id"`
			}
			if err := json.Unmarshal([]byte(raw), &decoded); err == nil && decoded.ID == id && decoded.PoolID == poolID {
				stillMember = true
			}
		}
		if !stillMember {
			if _, present := z[id]; present {
				delete(z, id)
				pruned++
			}
		}
	}
	return pruned, nil
}

func mirrorControlTenantQuotaIndexSync(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(keys) != 2 || len(args) != 1 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	const marker = ":idx:tenant:"
	idx1 := strings.Index(keys[0], marker)
	idx2 := strings.Index(keys[1], marker)
	if idx1 <= 0 || idx2 <= 0 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	base1, base2 := keys[0][:idx1], keys[1][:idx2]
	if base1 != base2 || !strings.HasPrefix(base1, "{") || !strings.HasSuffix(base1, "}") {
		return nil, errReply("ERR_BAD_INPUT")
	}
	suffixOK := func(sfx string) bool {
		if sfx == "none" {
			return true
		}
		if len(sfx) != 64 {
			return false
		}
		for _, r := range sfx {
			if (r < '0' || r > '9') && (r < 'a' || r > 'f') {
				return false
			}
		}
		return true
	}
	if !suffixOK(keys[0][idx1+len(marker):]) || !suffixOK(keys[1][idx2+len(marker):]) {
		return nil, errReply("ERR_BAD_INPUT")
	}
	id := args[0]
	if id == "" || strings.Contains(id, marker) {
		return nil, errReply("ERR_BAD_INPUT")
	}
	noneKey := base1 + marker + "none"
	if keys[0] != noneKey && keys[0] != keys[1] {
		delete(f.zset(keys[0]), id)
	}
	if keys[1] != noneKey {
		f.zset(keys[1])[id] = 0
	}
	return int64(1), nil
}

func mirrorControlTenantQuotaIndexBackfillEntry(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(keys) != 2 || len(args) != 2 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	id, expectedTenant := args[0], args[1]
	if id == "" || expectedTenant == "" {
		return nil, errReply("ERR_BAD_INPUT")
	}
	base, ok := poolShapeBase(keys[0], ":ent:"+id)
	idxPrefix := base + ":idx:tenant:"
	if !ok || keys[1] == idxPrefix+"none" || !validSHA256OrNoneKey(idxPrefix, keys[1]) {
		return nil, errReply("ERR_BAD_INPUT")
	}
	raw, exists := fakeGet(f, keys[0], "payload")
	if !exists || raw == "" {
		return int64(0), nil
	}
	var decoded struct {
		ID       string `json:"id"`
		TenantID string `json:"tenant_id"`
	}
	if err := json.Unmarshal([]byte(raw), &decoded); err != nil || decoded.ID != id || decoded.TenantID == "" {
		return int64(3), nil
	}
	if decoded.TenantID != expectedTenant {
		return int64(2), nil
	}
	f.zset(keys[1])[id] = 0
	return int64(1), nil
}

func mirrorControlTenantQuotaCreate(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(keys) != 4 || len(args) < 3 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	base, ok := poolShapeBase(keys[1], ":idx")
	idxPrefix := base + ":idx:tenant:"
	if !ok || keys[3] == idxPrefix+"none" || !validSHA256OrNoneKey(idxPrefix, keys[3]) {
		return nil, errReply("ERR_BAD_INPUT")
	}
	res, rerr := mirrorControlEntityCreateLifecycle(f, keys[:3], args)
	if rerr != nil {
		return nil, rerr
	}
	f.zset(keys[3])[args[1]] = 0
	return res, nil
}

func mirrorControlTenantQuotaSaveJournal(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(keys) != 8 || len(args) < 8 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	base, ok := poolShapeBase(keys[1], ":idx")
	idxPrefix := base + ":idx:tenant:"
	if !ok || !validSHA256OrNoneKey(idxPrefix, keys[6]) || keys[7] == idxPrefix+"none" || !validSHA256OrNoneKey(idxPrefix, keys[7]) {
		return nil, errReply("ERR_BAD_INPUT")
	}
	res, rerr := mirrorControlEntitySaveJournal(f, keys[:6], args)
	if rerr != nil {
		return nil, rerr
	}
	id := args[1]
	if keys[6] != idxPrefix+"none" && keys[6] != keys[7] {
		delete(f.zset(keys[6]), id)
	}
	f.zset(keys[7])[id] = 0
	return res, nil
}

func mirrorControlTenantQuotaRemoveJournal(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(keys) != 7 || len(args) < 7 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	base, ok := poolShapeBase(keys[1], ":idx")
	idxPrefix := base + ":idx:tenant:"
	if !ok || !validSHA256OrNoneKey(idxPrefix, keys[6]) {
		return nil, errReply("ERR_BAD_INPUT")
	}
	res, rerr := mirrorControlEntityRemoveJournal(f, keys[:6], args)
	if rerr != nil {
		return nil, rerr
	}
	if keys[6] != idxPrefix+"none" {
		delete(f.zset(keys[6]), args[0])
	}
	return res, nil
}

func mirrorControlTenantQuotaIndexPrune(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(keys) < 1 || len(keys) != len(args) {
		return nil, errReply("ERR_BAD_INPUT")
	}
	tenantID := args[0]
	if tenantID == "" {
		return nil, errReply("ERR_BAD_INPUT")
	}
	const marker = ":idx:tenant:"
	idxPos := strings.Index(keys[0], marker)
	if idxPos < 0 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	base := keys[0][:idxPos]
	idxPrefix := base + marker
	if !strings.HasPrefix(base, "{") || !strings.HasSuffix(base, "}") || len(base) < 3 ||
		strings.ContainsAny(base[1:len(base)-1], "{}") ||
		keys[0] == idxPrefix+"none" || !validSHA256OrNoneKey(idxPrefix, keys[0]) {
		return nil, errReply("ERR_BAD_INPUT")
	}
	for i := 1; i < len(keys); i++ {
		id := args[i]
		if id == "" || keys[i] != base+":ent:"+id {
			return nil, errReply("ERR_BAD_INPUT")
		}
	}
	var pruned int64
	z := f.zset(keys[0])
	for i := 1; i < len(keys); i++ {
		id := args[i]
		raw, exists := fakeGet(f, keys[i], "payload")
		stillMember := false
		if exists && raw != "" {
			var decoded struct {
				ID       string `json:"id"`
				TenantID string `json:"tenant_id"`
			}
			if err := json.Unmarshal([]byte(raw), &decoded); err == nil && decoded.ID == id && decoded.TenantID == tenantID {
				stillMember = true
			}
		}
		if !stillMember {
			if _, present := z[id]; present {
				delete(z, id)
				pruned++
			}
		}
	}
	return pruned, nil
}

func fakeMigrationConcurrencyKeyParts(key string) (string, bool) {
	prefixEnd := strings.LastIndex(key, ":conc:")
	if prefixEnd < 0 {
		return "", false
	}
	base, digest := key[:prefixEnd], key[prefixEnd+len(":conc:"):]
	if len(digest) != 64 {
		return "", false
	}
	for _, r := range digest {
		if (r < '0' || r > '9') && (r < 'a' || r > 'f') {
			return "", false
		}
	}
	return base, true
}

func fakeMigrationConcurrencyState(f *fakeServer, key string) (string, bool, []JobConcurrencyPendingEntry, bool, bool) {
	fields, exists := f.db[key]
	if !exists {
		return "", false, []JobConcurrencyPendingEntry{}, false, true
	}
	for field := range fields {
		if field != "holder" && field != "pending" {
			return "", false, nil, false, false
		}
	}
	if raw := fields["pending"]; raw != "" {
		var entries []map[string]json.RawMessage
		if err := json.Unmarshal([]byte(raw), &entries); err != nil {
			return "", false, nil, false, false
		}
		for _, entry := range entries {
			if len(entry) != 2 {
				return "", false, nil, false, false
			}
			if _, ok := entry["id"]; !ok {
				return "", false, nil, false, false
			}
			if _, ok := entry["since_ms"]; !ok {
				return "", false, nil, false, false
			}
		}
	}
	holder, holderExists, pending, valid := fakeConcurrencyState(f, key)
	if !valid {
		return "", false, nil, false, false
	}
	empty := !holderExists && len(pending) == 0
	return holder, holderExists, pending, empty, true
}

func mirrorControlJobConcurrencyActivateMigration(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(keys) != 2 || len(args) != 0 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	const completeSuffix = ":conc-id-migration-complete"
	const activatedSuffix = ":conc-id-activated"
	if !strings.HasSuffix(keys[0], completeSuffix) || !strings.HasSuffix(keys[1], activatedSuffix) {
		return nil, errReply("ERR_BAD_INPUT")
	}
	completeBase := strings.TrimSuffix(keys[0], completeSuffix)
	activatedBase := strings.TrimSuffix(keys[1], activatedSuffix)
	if completeBase == "" || completeBase != activatedBase {
		return nil, errReply("ERR_BAD_INPUT")
	}
	f.hash(keys[0])["__str__"] = "1"
	f.hash(keys[1])["__str__"] = "1"
	return int64(1), nil
}

func mirrorControlJobConcurrencyMigrateLegacy(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(keys) < 2 || len(args) != 4 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	validPrintable := func(value string) bool {
		if value == "" || len(value) > 256 || value[0] == ' ' || value[len(value)-1] == ' ' {
			return false
		}
		for _, r := range value {
			if r < 32 || r > 126 {
				return false
			}
		}
		return true
	}
	repositoryID, err := strconv.ParseInt(args[0], 10, 64)
	if err != nil || repositoryID < 1 || repositoryID > 9007199254740991 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	group := args[1]
	if !validPrintable(group) || group != strings.ToLower(group) {
		return nil, errReply("ERR_BAD_INPUT")
	}
	var legacyRepos []string
	if err := json.Unmarshal([]byte(args[2]), &legacyRepos); err != nil {
		return nil, errReply("ERR_BAD_INPUT")
	}
	entityCount, err := strconv.Atoi(args[3])
	if err != nil || entityCount < 0 || len(keys) != 1+len(legacyRepos)+entityCount {
		return nil, errReply("ERR_BAD_INPUT")
	}
	for _, repo := range legacyRepos {
		if !validPrintable(repo) || repo != strings.ToLower(repo) {
			return nil, errReply("ERR_BAD_INPUT")
		}
	}

	base, ok := fakeMigrationConcurrencyKeyParts(keys[0])
	if !ok {
		return nil, errReply("ERR_BAD_INPUT")
	}
	seenKeys := map[string]struct{}{keys[0]: {}}
	for i := 1; i <= len(legacyRepos); i++ {
		legacyBase, valid := fakeMigrationConcurrencyKeyParts(keys[i])
		if !valid || legacyBase != base {
			return nil, errReply("ERR_BAD_INPUT")
		}
		if _, duplicate := seenKeys[keys[i]]; duplicate {
			return nil, errReply("ERR_BAD_INPUT")
		}
		seenKeys[keys[i]] = struct{}{}
	}

	type migrationEntity struct {
		ID     string `json:"id"`
		State  string `json:"state"`
		Impact struct {
			RepositoryID int64  `json:"repository_id"`
			Repo         string `json:"repo"`
			SourceEvent  *struct {
				Concurrency *struct {
					Group            string `json:"group"`
					CancelInProgress *bool  `json:"cancel_in_progress"`
				} `json:"concurrency"`
			} `json:"source_event"`
		} `json:"impact"`
	}
	entityPayloads := map[string]migrationEntity{}
	seenEntityKeys := map[string]struct{}{}
	for _, key := range keys[1+len(legacyRepos):] {
		if !strings.HasPrefix(key, base+":ent:") || len(key) == len(base+":ent:") {
			return nil, errReply("ERR_BAD_INPUT")
		}
		if _, duplicate := seenEntityKeys[key]; duplicate {
			return nil, errReply("ERR_BAD_INPUT")
		}
		seenEntityKeys[key] = struct{}{}
		entityID := strings.TrimPrefix(key, base+":ent:")
		raw, exists := fakeGet(f, key, "payload")
		if !exists {
			return nil, errReply("ERR_CONCURRENCY_CONFLICT")
		}
		var decoded migrationEntity
		if err := json.Unmarshal([]byte(raw), &decoded); err != nil || decoded.ID != entityID {
			return nil, errReply("ERR_CONCURRENCY_CONFLICT")
		}
		entityPayloads[entityID] = decoded
	}

	type migrationState struct {
		holder       string
		holderExists bool
		pending      []JobConcurrencyPendingEntry
		exists       bool
		empty        bool
	}
	readState := func(key string) (migrationState, bool) {
		holder, holderExists, pending, empty, valid := fakeMigrationConcurrencyState(f, key)
		_, exists := f.db[key]
		return migrationState{holder: holder, holderExists: holderExists, pending: pending, exists: exists, empty: empty}, valid
	}
	validOccupant := func(id, expectedRepo string, checkRepo bool) bool {
		if id == "" {
			return false
		}
		decoded, exists := entityPayloads[id]
		if !exists {
			return false
		}
		if decoded.State != "queued" && decoded.State != "dispatching" && decoded.State != "running" && decoded.State != "reconciling" {
			return false
		}
		if decoded.Impact.RepositoryID != repositoryID {
			return false
		}
		if checkRepo && strings.ToLower(decoded.Impact.Repo) != expectedRepo {
			return false
		}
		if decoded.Impact.SourceEvent == nil || decoded.Impact.SourceEvent.Concurrency == nil {
			return false
		}
		concurrency := decoded.Impact.SourceEvent.Concurrency
		return concurrency.Group != "" && strings.ToLower(concurrency.Group) == group && concurrency.CancelInProgress != nil
	}
	validStateOccupants := func(state migrationState, expectedRepo string, checkRepo bool) bool {
		if state.holderExists && !validOccupant(state.holder, expectedRepo, checkRepo) {
			return false
		}
		for _, entry := range state.pending {
			if !validOccupant(entry.ID, expectedRepo, checkRepo) {
				return false
			}
		}
		return true
	}

	exact, valid := readState(keys[0])
	if !valid || (exact.exists && exact.empty) || !validStateOccupants(exact, "", false) {
		return nil, errReply("ERR_CONCURRENCY_CONFLICT")
	}
	exactOccupied := exact.holderExists || len(exact.pending) > 0
	legacyStates := make([]migrationState, 0, len(legacyRepos))
	legacyOccupied := false
	for index := range legacyRepos {
		state, stateValid := readState(keys[1+index])
		if !stateValid || !validStateOccupants(state, legacyRepos[index], true) {
			return nil, errReply("ERR_CONCURRENCY_CONFLICT")
		}
		legacyStates = append(legacyStates, state)
		if state.exists && (state.holderExists || len(state.pending) > 0) {
			legacyOccupied = true
		}
	}
	if exactOccupied && legacyOccupied {
		return nil, errReply("ERR_CONCURRENCY_CONFLICT")
	}
	mergedHolder := ""
	mergedHolderExists := false
	mergedPending := []JobConcurrencyPendingEntry{}
	if exactOccupied {
		mergedHolder = exact.holder
		mergedHolderExists = exact.holderExists
		mergedPending = append(mergedPending, exact.pending...)
	}
	for _, state := range legacyStates {
		if state.exists && state.empty {
			return nil, errReply("ERR_CONCURRENCY_CONFLICT")
		}
		if state.holderExists {
			if mergedHolderExists {
				return nil, errReply("ERR_CONCURRENCY_CONFLICT")
			}
			mergedHolder = state.holder
			mergedHolderExists = true
		}
		mergedPending = append(mergedPending, state.pending...)
	}
	slices.SortStableFunc(mergedPending, func(a, b JobConcurrencyPendingEntry) int {
		return cmp.Compare(a.SinceMS, b.SinceMS)
	})
	seenPending := map[string]struct{}{}
	for _, entry := range mergedPending {
		if _, duplicate := seenPending[entry.ID]; duplicate || entry.ID == mergedHolder {
			return nil, errReply("ERR_CONCURRENCY_CONFLICT")
		}
		seenPending[entry.ID] = struct{}{}
	}
	deleted := 0
	for _, key := range keys[1 : 1+len(legacyRepos)] {
		if _, exists := f.db[key]; exists {
			delete(f.db, key)
			deleted++
		}
	}
	if mergedHolderExists || len(mergedPending) > 0 {
		fakeWriteConcurrencyState(f, keys[0], mergedHolder, mergedHolderExists, mergedPending)
	}
	migrated := 0
	if legacyOccupied {
		migrated = 1
	}
	reply, err := json.Marshal(map[string]any{
		"migrated":    migrated,
		"legacy_keys": deleted,
		"holder":      mergedHolder,
		"pending":     len(mergedPending),
	})
	if err != nil {
		panic(err)
	}
	return string(reply), nil
}

func mirrorControlRuleVersionPut(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(keys) < 2 || len(args) < 3 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	nowMs, rev, payload := atoi(args[0]), atoi(args[1]), args[2]
	base, ok := poolShapeBase(keys[1], ":idx")
	if !ok || rev < 1 || payload == "" || keys[0] != base+":v:"+strconv.FormatInt(rev, 10) {
		return nil, errReply("ERR_BAD_INPUT")
	}
	h := f.hash(keys[0])
	h["rev"] = strconv.FormatInt(rev, 10)
	h["payload"] = payload
	h["recorded_ms"] = strconv.FormatInt(nowMs, 10)
	f.zset(keys[1])[strconv.FormatInt(rev, 10)] = rev
	return int64(1), nil
}

func mirrorControlExlAcquire(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(keys) < 2 || len(args) < 5 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	nowMs, expMs := atoi(args[0]), atoi(args[1])
	key, holderID, fence := args[2], args[3], atoi(args[4])
	base, ok := poolShapeBase(keys[1], ":exp")
	if !ok || expMs <= nowMs || key == "" || holderID == "" || fence < 1 || keys[0] != base+":lease:"+key {
		return nil, errReply("ERR_BAD_INPUT")
	}
	h := f.db[keys[0]]
	state := h["state"]
	curHolder := h["holder"]
	curFence := atoi(h["fence"])
	lastFence := atoi(h["last_fence"])
	curExp := atoi(h["exp_ms"])
	if state == "held" && curExp > nowMs {
		if curHolder == holderID && curFence == fence {
			h["exp_ms"] = strconv.FormatInt(expMs, 10)
			h["updated_ms"] = strconv.FormatInt(nowMs, 10)
			f.zset(keys[1])[key] = expMs
			return int64(0), nil
		}
		if fence <= lastFence {
			return nil, errReply("ERR_FENCE_MISMATCH")
		}
		return nil, errReply("ERR_LEASE_HELD")
	}
	if fence <= lastFence {
		return nil, errReply("ERR_FENCE_MISMATCH")
	}
	h = f.hash(keys[0])
	h["key"] = key
	h["state"] = "held"
	h["holder"] = holderID
	h["fence"] = strconv.FormatInt(fence, 10)
	h["last_fence"] = strconv.FormatInt(fence, 10)
	h["exp_ms"] = strconv.FormatInt(expMs, 10)
	h["updated_ms"] = strconv.FormatInt(nowMs, 10)
	f.zset(keys[1])[key] = expMs
	return int64(1), nil
}

func mirrorControlExlAcquireNext(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(keys) < 2 || len(args) < 4 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	nowMs, expMs := atoi(args[0]), atoi(args[1])
	key, holderID := args[2], args[3]
	base, ok := poolShapeBase(keys[1], ":exp")
	if !ok || expMs <= nowMs || key == "" || holderID == "" || keys[0] != base+":lease:"+key {
		return nil, errReply("ERR_BAD_INPUT")
	}
	h := f.db[keys[0]]
	lastFence := atoi(h["last_fence"])
	curExp := atoi(h["exp_ms"])
	if h["state"] == "held" && curExp > nowMs {
		return nil, errReply("ERR_LEASE_HELD")
	}
	if lastFence >= 9007199254740991 {
		return nil, errReply("ERR_FENCE_MISMATCH")
	}
	fence := lastFence + 1
	h = f.hash(keys[0])
	h["key"] = key
	h["state"] = "held"
	h["holder"] = holderID
	h["fence"] = strconv.FormatInt(fence, 10)
	h["last_fence"] = strconv.FormatInt(fence, 10)
	h["exp_ms"] = strconv.FormatInt(expMs, 10)
	h["updated_ms"] = strconv.FormatInt(nowMs, 10)
	f.zset(keys[1])[key] = expMs
	return fence, nil
}

func mirrorControlExlRenew(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(keys) < 2 || len(args) < 5 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	nowMs, expMs := atoi(args[0]), atoi(args[1])
	key, holderID, fence := args[2], args[3], atoi(args[4])
	base, ok := poolShapeBase(keys[1], ":exp")
	if !ok || expMs <= nowMs || key == "" || holderID == "" || fence < 1 || keys[0] != base+":lease:"+key {
		return nil, errReply("ERR_BAD_INPUT")
	}
	h := f.db[keys[0]]
	if h["state"] != "held" {
		return nil, errReply("ERR_NO_LEASE")
	}
	if atoi(h["fence"]) != fence {
		return nil, errReply("ERR_FENCE_MISMATCH")
	}
	if h["holder"] != holderID {
		return nil, errReply("ERR_NOT_HOLDER")
	}
	curExp := atoi(h["exp_ms"])
	if nowMs >= curExp {
		return nil, errReply("ERR_LEASE_EXPIRED")
	}
	if expMs <= curExp {
		return nil, errReply("ERR_BAD_INPUT")
	}
	h["exp_ms"] = strconv.FormatInt(expMs, 10)
	h["updated_ms"] = strconv.FormatInt(nowMs, 10)
	f.zset(keys[1])[key] = expMs
	return int64(1), nil
}

func mirrorControlExlRelease(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(keys) < 2 || len(args) < 4 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	nowMs := atoi(args[0])
	key, holderID, fence := args[1], args[2], atoi(args[3])
	base, ok := poolShapeBase(keys[1], ":exp")
	if !ok || key == "" || holderID == "" || fence < 1 || keys[0] != base+":lease:"+key {
		return nil, errReply("ERR_BAD_INPUT")
	}
	h := f.db[keys[0]]
	if h["state"] != "held" {
		return nil, errReply("ERR_NO_LEASE")
	}
	if atoi(h["fence"]) != fence {
		return nil, errReply("ERR_FENCE_MISMATCH")
	}
	if h["holder"] != holderID {
		return nil, errReply("ERR_NOT_HOLDER")
	}
	if nowMs >= atoi(h["exp_ms"]) {
		return nil, errReply("ERR_LEASE_EXPIRED")
	}
	h["state"] = "released"
	h["updated_ms"] = strconv.FormatInt(nowMs, 10)
	delete(h, "holder")
	delete(h, "exp_ms")
	delete(f.zsets[keys[1]], key)
	return int64(1), nil
}

func mirrorControlExlReap(f *fakeServer, keys, args []string) (any, *replyError) {
	n := len(keys) - 1
	base, ok := poolShapeBase(keys[0], ":exp")
	if !ok || n < 0 || len(args) != n+1 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	nowMs := atoi(args[0])
	for i := 1; i <= n; i++ {
		k := args[i]
		if k == "" || strings.ContainsAny(k, "{}") || keys[i] != base+":lease:"+k {
			return nil, errReply("ERR_BAD_INPUT")
		}
	}
	reaped := int64(0)
	for i := 1; i <= n; i++ {
		k := args[i]
		exp, ok := f.zsets[keys[0]][k]
		if ok && exp <= nowMs {
			h := f.db[keys[i]]
			if h["state"] == "held" && atoi(h["exp_ms"]) <= nowMs {
				h["state"] = "expired"
				h["updated_ms"] = strconv.FormatInt(nowMs, 10)
				delete(h, "holder")
				delete(h, "exp_ms")
				reaped++
			}
			delete(f.zsets[keys[0]], k)
		}
	}
	return reaped, nil
}

func mirrorControlIdemBegin(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(keys) < 1 || len(args) < 5 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	nowMs, ttlMs := atoi(args[0]), atoi(args[1])
	reqHash, resourceID, poolID := args[2], args[3], args[4]
	if ttlMs < 1 || reqHash == "" {
		return nil, errReply("ERR_BAD_INPUT")
	}
	cur := f.db[keys[0]]
	state := cur["state"]
	prevHash := cur["req_hash"]
	expMs := atoi(cur["exp_ms"])

	if state == "DONE" && expMs > nowMs {
		if prevHash != reqHash {
			return nil, errReply("ERR_IDEM_MISMATCH")
		}
		return []any{"REPLAY", cur["status"], cur["etag"], cur["body"]}, nil
	}
	if state == "IN_PROGRESS" && expMs > nowMs {
		if prevHash != reqHash {
			return nil, errReply("ERR_IDEM_MISMATCH")
		}
		return nil, errReply("ERR_IDEM_INFLIGHT")
	}
	if state == "IN_PROGRESS" && expMs <= nowMs && prevHash == reqHash && cur["resource_id"] != "" {
		cur["exp_ms"] = strconv.FormatInt(nowMs+ttlMs, 10)
		return []any{"RECOVER", cur["resource_id"], cur["pool_id"]}, nil
	}
	h := f.hash(keys[0])
	h["state"] = "IN_PROGRESS"
	h["req_hash"] = reqHash
	h["resource_id"] = resourceID
	h["pool_id"] = poolID
	h["exp_ms"] = strconv.FormatInt(nowMs+ttlMs, 10)
	delete(h, "status")
	delete(h, "etag")
	delete(h, "body")
	return []any{"STARTED", resourceID, poolID}, nil
}

func mirrorControlIdemCommit(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(keys) < 1 || len(args) < 6 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	nowMs, ttlMs := atoi(args[0]), atoi(args[1])
	reqHash, status, etag, body := args[2], args[3], args[4], args[5]
	if ttlMs < 1 || reqHash == "" || status == "" {
		return nil, errReply("ERR_BAD_INPUT")
	}
	if prevHash, ok := fakeGet(f, keys[0], "req_hash"); ok && prevHash != reqHash {
		return nil, errReply("ERR_IDEM_MISMATCH")
	}
	h := f.hash(keys[0])
	h["state"] = "DONE"
	h["req_hash"] = reqHash
	h["status"] = status
	h["etag"] = etag
	h["body"] = body
	h["exp_ms"] = strconv.FormatInt(nowMs+ttlMs, 10)
	return int64(1), nil
}

func mirrorControlIdemAbort(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(keys) < 1 || len(args) < 1 || args[0] == "" {
		return nil, errReply("ERR_BAD_INPUT")
	}
	h := f.db[keys[0]]
	if h["state"] == "IN_PROGRESS" && h["req_hash"] == args[0] {
		delete(f.db, keys[0])
		return int64(1), nil
	}
	return int64(0), nil
}

func mirrorControlOutboxAppend(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(keys) < 2 || len(args) < 2 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	id, payload := args[0], args[1]
	base, ok := poolShapeBase(keys[1], ":pending")
	if !ok || id == "" || payload == "" || keys[0] != base+":items" {
		return nil, errReply("ERR_BAD_INPUT")
	}
	f.hash(keys[0])[id] = payload
	f.zset(keys[1])[id] = 0
	return int64(1), nil
}

func mirrorControlOutboxAck(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(keys) < 2 || len(args) < 1 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	base, ok := poolShapeBase(keys[1], ":pending")
	if !ok || keys[0] != base+":items" {
		return nil, errReply("ERR_BAD_INPUT")
	}
	acked := int64(0)
	for _, id := range args {
		if id == "" {
			return nil, errReply("ERR_BAD_INPUT")
		}
		if _, ok := f.zsets[keys[1]][id]; ok {
			delete(f.zsets[keys[1]], id)
			acked++
		}
		delete(f.db[keys[0]], id)
	}
	return acked, nil
}

func mirrorControlOutboxBridge(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(keys) != 4 || len(args) < 3 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	nowMs, err := strconv.ParseInt(args[0], 10, 64)
	if err != nil || nowMs < 0 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	streamMaxLen, err := strconv.ParseInt(args[1], 10, 64)
	if err != nil || streamMaxLen < 1 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	count64, err := strconv.ParseInt(args[2], 10, 64)
	if err != nil || count64 < 1 || count64 > int64((len(args)-3)/2) || len(args) != 3+int(count64)*2 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	base, ok := poolShapeBase(keys[3], ":stream_meta")
	if !ok || keys[0] != base+":items" || keys[1] != base+":pending" || keys[2] != base+":stream" {
		return nil, errReply("ERR_BAD_INPUT")
	}
	type bridgeEvent struct {
		id        string
		eventType string
		payload   string
	}
	events := make([]bridgeEvent, 0, count64)
	for i := 0; i < int(count64); i++ {
		at := 3 + i*2
		id, eventType := args[at], args[at+1]
		if id == "" || eventType == "" {
			return nil, errReply("ERR_BAD_INPUT")
		}
		stored, storedOK := fakeGet(f, keys[0], id)
		_, pendingOK := f.zsets[keys[1]][id]
		switch {
		case storedOK && pendingOK:
			events = append(events, bridgeEvent{id: id, eventType: eventType, payload: stored})
		case !storedOK && !pendingOK:
			// Already atomically bridged by a competing relay.
		default:
			return nil, errReply("ERR_OUTBOX_INCONSISTENT")
		}
	}
	if len(events) == 0 {
		return int64(0), nil
	}
	lastMs, lastSeq := int64(-1), int64(-1)
	if lastID := f.hash(keys[3])["last_id"]; lastID != "" {
		parts := strings.SplitN(lastID, "-", 2)
		if len(parts) != 2 {
			return nil, errReply("ERR_OUTBOX_INCONSISTENT")
		}
		var err error
		lastMs, err = strconv.ParseInt(parts[0], 10, 64)
		if err != nil {
			return nil, errReply("ERR_OUTBOX_INCONSISTENT")
		}
		lastSeq, err = strconv.ParseInt(parts[1], 10, 64)
		if err != nil || lastMs < 0 || lastSeq < 0 {
			return nil, errReply("ERR_OUTBOX_INCONSISTENT")
		}
	}
	bridged := int64(0)
	for _, event := range events {
		if nowMs > lastMs {
			lastMs = nowMs
			lastSeq = 0
		} else {
			lastSeq++
		}
		streamID := strconv.FormatInt(lastMs, 10) + "-" + strconv.FormatInt(lastSeq, 10)
		stream := append(f.streams[keys[2]], map[string]string{
			"id":         streamID,
			"event_id":   event.id,
			"event_type": event.eventType,
			"payload":    event.payload,
		})
		if int64(len(stream)) > streamMaxLen {
			stream = stream[len(stream)-int(streamMaxLen):]
		}
		f.streams[keys[2]] = stream
		f.hash(keys[3])["last_id"] = streamID
		delete(f.zsets[keys[1]], event.id)
		delete(f.db[keys[0]], event.id)
		bridged++
	}
	return bridged, nil
}

func validDLQKey(key string) bool {
	return strings.HasPrefix(key, "{dlq:") && strings.HasSuffix(key, "}") && len(key) > len("{dlq:}")
}

func dlqIndexMemberFromRaw(raw, id string) (string, bool) {
	var entry map[string]any
	if err := json.Unmarshal([]byte(raw), &entry); err != nil {
		return "", false
	}
	ts, _ := entry["FirstFailedAt"].(string)
	if !strings.HasSuffix(ts, "Z") || len(ts) < 20 {
		return "", false
	}
	body := ts[:len(ts)-1]
	base, frac, hasDot := strings.Cut(body, ".")
	if len(base) != 19 {
		return "", false
	}
	if !hasDot {
		frac = ""
	}
	if len(frac) > 9 {
		frac = frac[:9]
	} else if len(frac) < 9 {
		frac += strings.Repeat("0", 9-len(frac))
	}
	return base + "." + frac + "Z|" + id, true
}

func mirrorControlWebhookDLQPut(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(keys) != 3 || (len(args) != 3 && len(args) != 5) || !validDLQKey(keys[0]) || keys[1] != keys[0]+":idx" || keys[2] != keys[0]+":idx:ready" || args[0] == "" || args[1] == "" || args[2] == "" {
		return nil, errReply("ERR_BAD_INPUT")
	}
	bounded := len(args) == 5
	var maxEntries int64
	cutoffMember := ""
	if bounded {
		var err error
		maxEntries, err = strconv.ParseInt(args[3], 10, 64)
		if err != nil || maxEntries < 0 {
			return nil, errReply("ERR_BAD_INPUT")
		}
		cutoffMember = args[4]
	}
	var evicted int64
	if bounded && cutoffMember != "" {
		evicted += mirrorDLQEvictExpired(f, keys[0], keys[1], cutoffMember, 256)
	}
	wasEmpty := len(f.db[keys[0]]) == 0
	if prev, ok := fakeGet(f, keys[0], args[0]); ok {
		if prevMember, ok := dlqIndexMemberFromRaw(prev, args[0]); ok && prevMember != args[2] {
			delete(f.zset(keys[1]), prevMember)
		}
	}
	f.hash(keys[0])[args[0]] = args[1]
	f.zset(keys[1])[args[2]] = 0
	if wasEmpty {
		f.hash(keys[2])["v"] = "1"
	}
	if bounded && maxEntries > 0 {
		evicted += mirrorDLQEvictExcess(f, keys[0], keys[1], maxEntries, len(f.zset(keys[1])))
	}
	if bounded {
		return evicted, nil
	}
	return int64(1), nil
}

func mirrorControlWebhookDLQUpdate(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(keys) != 1 || len(args) != 4 || !validDLQKey(keys[0]) || args[0] == "" || args[1] == "" {
		return nil, errReply("ERR_BAD_INPUT")
	}
	status, err := strconv.ParseInt(args[3], 10, 64)
	if err != nil || status < 0 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	raw, ok := fakeGet(f, keys[0], args[0])
	if !ok {
		return int64(0), nil
	}
	var entry map[string]any
	if err := json.Unmarshal([]byte(raw), &entry); err != nil {
		return int64(0), nil
	}
	attempts, _ := entry["Attempts"].(float64)
	if attempts < 0 {
		attempts = 0
	}
	entry["Attempts"] = attempts + 1
	entry["LastFailedAt"] = args[1]
	entry["LastError"] = args[2]
	entry["StatusCode"] = status
	updated, err := json.Marshal(entry)
	if err != nil {
		return nil, errReply("ERR_BAD_INPUT")
	}
	f.hash(keys[0])[args[0]] = string(updated)
	return int64(1), nil
}

func mirrorControlWebhookDLQDelete(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(keys) != 3 || len(args) != 1 || !validDLQKey(keys[0]) || keys[1] != keys[0]+":idx" || keys[2] != keys[0]+":idx:ready" || args[0] == "" {
		return nil, errReply("ERR_BAD_INPUT")
	}
	h := f.hash(keys[0])
	prev, ok := h[args[0]]
	deleted := int64(0)
	if ok {
		if prevMember, ok := dlqIndexMemberFromRaw(prev, args[0]); ok {
			delete(f.zset(keys[1]), prevMember)
		}
		delete(h, args[0])
		deleted = 1
	}
	if len(h) == 0 {
		delete(f.db, keys[2])
	}
	return deleted, nil
}

func mirrorControlWebhookDLQBackfill(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(keys) != 3 || len(args) < 1 || (len(args)-1)%2 != 0 || !validDLQKey(keys[0]) || keys[1] != keys[0]+":idx" || keys[2] != keys[0]+":idx:ready" || (args[0] != "0" && args[0] != "1") {
		return nil, errReply("ERR_BAD_INPUT")
	}
	var indexed int64
	for i := 1; i < len(args); i += 2 {
		id, member := args[i], args[i+1]
		if id == "" || member == "" {
			return nil, errReply("ERR_BAD_INPUT")
		}
		if _, ok := fakeGet(f, keys[0], id); ok {
			f.zset(keys[1])[member] = 0
			indexed++
		}
	}
	if args[0] == "1" && len(f.db[keys[0]]) > 0 {
		f.hash(keys[2])["v"] = "1"
	}
	return indexed, nil
}

func mirrorControlPoolSyncSys(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(keys) != 1 || len(args) < 10 || args[0] == "" || atoi(args[1]) < 1 || atoi(args[2]) < 1 || atoi(args[3]) < 1 || atoi(args[4]) < 1 || atoi(args[5]) < 0 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	idx := 6
	readList := func() ([]string, bool) {
		if idx >= len(args) {
			return nil, false
		}
		n := int(atoi(args[idx]))
		idx++
		if n < 0 || len(args) < idx+n {
			return nil, false
		}
		out := append([]string{}, args[idx:idx+n]...)
		idx += n
		return out, true
	}
	modes, ok := readList()
	if !ok {
		return nil, errReply("ERR_BAD_INPUT")
	}
	isolations, ok := readList()
	if !ok {
		return nil, errReply("ERR_BAD_INPUT")
	}
	capabilities, ok := readList()
	if !ok || idx != len(args) {
		return nil, errReply("ERR_BAD_INPUT")
	}
	rev := atoi(args[1])
	h := f.hash(keys[0])
	currentRev := atoi(h["entity_rev"])
	if currentRev > rev || (currentRev == rev && args[0] != "decommissioned") {
		return int64(0), nil
	}
	for field := range h {
		if strings.HasPrefix(field, "hm:") || strings.HasPrefix(field, "iso:") || strings.HasPrefix(field, "cap:") {
			delete(h, field)
		}
	}
	h["status"] = args[0]
	h["entity_rev"] = strconv.FormatInt(rev, 10)
	h["max_concurrency"] = strconv.FormatInt(atoi(args[2]), 10)
	h["capacity_cpu_millis"] = strconv.FormatInt(atoi(args[3]), 10)
	h["capacity_memory_bytes"] = strconv.FormatInt(atoi(args[4]), 10)
	h["capacity_disk_bytes"] = strconv.FormatInt(atoi(args[5]), 10)
	for _, mode := range modes {
		h["hm:"+mode] = "1"
	}
	for _, isolation := range isolations {
		h["iso:"+isolation] = "1"
	}
	for _, capability := range capabilities {
		h["cap:"+capability] = "1"
	}
	return int64(1), nil
}

func mirrorControlPoolJobMeta(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(keys) < 1 || len(args) < 2 || args[1] == "" {
		return nil, errReply("ERR_BAD_INPUT")
	}
	nowMs := atoi(args[0])
	h := f.hash(keys[0])
	h["job_id"] = args[1]
	h["created_ms"] = strconv.FormatInt(nowMs, 10)
	return int64(1), nil
}

func mirrorControlBudgetSync(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(keys) < 1 || len(args) < 2 || atoi(args[0]) < 1 || atoi(args[1]) < 1 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	rev := atoi(args[1])
	h := f.hash(keys[0])
	if atoi(h["entity_rev"]) >= rev {
		return int64(0), nil
	}
	h["limit"] = strconv.FormatInt(atoi(args[0]), 10)
	h["entity_rev"] = strconv.FormatInt(rev, 10)
	return int64(1), nil
}

func mirrorControlCredHandlePut(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(keys) < 1 || len(args) < 3 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	handleID, sealed := args[0], args[1]
	ttlMs, err := strconv.ParseInt(args[2], 10, 64)
	if handleID == "" || sealed == "" || err != nil || ttlMs < 1 || ttlMs > 9007199254740991 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	h := f.hash(keys[0])
	h[handleID] = sealed
	if f.pttl == nil {
		f.pttl = map[string]int64{}
	}
	if current, ok := f.pttl[keys[0]]; !ok || current < ttlMs {
		f.pttl[keys[0]] = ttlMs
	}
	return int64(1), nil
}

func mirrorControlCredHandleDel(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(keys) < 1 || len(args) < 1 || args[0] == "" {
		return nil, errReply("ERR_BAD_INPUT")
	}
	h, ok := f.db[keys[0]]
	if !ok {
		return int64(0), nil
	}
	if _, exists := h[args[0]]; !exists {
		return int64(0), nil
	}
	delete(h, args[0])
	if len(h) == 0 {
		delete(f.db, keys[0])
		delete(f.pttl, keys[0])
	}
	return int64(1), nil
}

type controlTestEnv struct {
	fake     *fakeServer
	clock    *testClock
	pin      SlotClientProvider
	entities *EntityStore
	leases   *ExclusiveLeaseStore
	outbox   *OutboxStore
	idem     *IdempotencyStore
}

func pruneIndexedZSet(f *fakeServer, keys, args []string, marker string, keep func(id, raw string) bool) (any, *replyError) {
	if len(keys) < 1 || len(args) != len(keys)+1 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	idxPos := strings.Index(keys[0], marker)
	if idxPos < 0 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	base := keys[0][:idxPos]
	idxPrefix := base + marker
	if !strings.HasPrefix(base, "{") || !strings.HasSuffix(base, "}") || len(base) < 3 ||
		strings.ContainsAny(base[1:len(base)-1], "{}") ||
		keys[0] == idxPrefix+"none" || !validSHA256OrNoneKey(idxPrefix, keys[0]) {
		return nil, errReply("ERR_BAD_INPUT")
	}
	for i := 1; i < len(keys); i++ {
		id := args[i+1]
		if id == "" || keys[i] != base+":ent:"+id {
			return nil, errReply("ERR_BAD_INPUT")
		}
	}
	var pruned int64
	z := f.zset(keys[0])
	for i := 1; i < len(keys); i++ {
		id := args[i+1]
		raw, exists := fakeGet(f, keys[i], "payload")
		if exists && raw != "" && keep(id, raw) {
			continue
		}
		if _, present := z[id]; present {
			delete(z, id)
			pruned++
		}
	}
	return pruned, nil
}

func mirrorControlApprovalActiveIndexPrune(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(args) < 2 || args[0] == "" || args[1] == "" {
		return nil, errReply("ERR_BAD_INPUT")
	}
	action, resourceID := args[0], args[1]
	return pruneIndexedZSet(f, keys, args, ":idx:active:", func(id, raw string) bool {
		var decoded struct {
			ID          string          `json:"id"`
			Action      string          `json:"action"`
			ResourceID  string          `json:"resource_id"`
			Status      string          `json:"status"`
			Consumption json.RawMessage `json:"consumption"`
		}
		if err := json.Unmarshal([]byte(raw), &decoded); err != nil {
			return false
		}
		unconsumed := len(decoded.Consumption) == 0 || string(decoded.Consumption) == "null"
		return decoded.ID == id && decoded.Action == action && decoded.ResourceID == resourceID &&
			(decoded.Status == "pending" || decoded.Status == "approved") && unconsumed
	})
}

func mirrorControlEventFilterIndexPrune(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(args) < 2 || args[1] == "" {
		return nil, errReply("ERR_BAD_INPUT")
	}
	filterKind, filterValue := args[0], args[1]
	var marker string
	switch filterKind {
	case "type":
		marker = ":idx:type:"
	case "job_id":
		marker = ":idx:job:"
	default:
		return nil, errReply("ERR_BAD_INPUT")
	}
	return pruneIndexedZSet(f, keys, args, marker, func(id, raw string) bool {
		var decoded struct {
			ID   string         `json:"id"`
			Type string         `json:"type"`
			Data map[string]any `json:"data"`
		}
		if err := json.Unmarshal([]byte(raw), &decoded); err != nil || decoded.ID != id {
			return false
		}
		if filterKind == "type" {
			return decoded.Type == filterValue
		}
		jobID, _ := decoded.Data["job_id"].(string)
		return jobID == filterValue
	})
}

func newControlTestEnv(t *testing.T, shardCount int) *controlTestEnv {
	t.Helper()
	f := newFakeServer(t)
	clock := newTestClock()
	pin := NewStandalonePin(newClient(t, f.addr))
	entities, err := NewEntityStore(pin, clock, Pin{})
	if err != nil {
		t.Fatal(err)
	}
	leases, err := NewExclusiveLeaseStore(pin, clock, Pin{})
	if err != nil {
		t.Fatal(err)
	}
	outbox, err := NewOutboxStore(pin, clock, shardCount, Pin{})
	if err != nil {
		t.Fatal(err)
	}
	idem, err := NewIdempotencyStore(pin, clock, Pin{})
	if err != nil {
		t.Fatal(err)
	}
	return &controlTestEnv{
		fake:     f,
		clock:    clock,
		pin:      pin,
		entities: entities,
		leases:   leases,
		outbox:   outbox,
		idem:     idem,
	}
}
