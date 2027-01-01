package redistest

import (
	"encoding/json"
	"strconv"
	"strings"
)

var controlScriptImpls = map[string]scriptImpl{
	"control_entity_create":                            mirrorControlEntityCreate,
	"control_entity_create_lifecycle":                  mirrorControlEntityCreateLifecycle,
	"control_entity_save":                              mirrorControlEntitySave,
	"control_entity_remove":                            mirrorControlEntityRemove,
	"control_entity_save_journal":                      mirrorControlEntitySaveJournal,
	"control_entity_remove_journal":                    mirrorControlEntityRemoveJournal,
	"entity_journal_complete":                          mirrorEntityJournalComplete,
	"entity_journal_reap":                              mirrorEntityJournalReap,
	"entity_journal_quarantine":                        mirrorEntityJournalQuarantine,
	"control_job_admission_create":                     mirrorControlJobAdmissionCreate,
	"control_job_batch_admission":                      mirrorControlJobBatchAdmission,
	"control_job_matrix_reconcile":                     mirrorControlJobMatrixReconcile,
	"control_job_save":                                 mirrorControlJobSave,
	"control_job_remove":                               mirrorControlJobRemove,
	"control_job_save_journal":                         mirrorControlJobSaveJournal,
	"control_job_remove_journal":                       mirrorControlJobRemoveJournal,
	"control_job_concurrency_promote":                  mirrorControlJobConcurrencyPromote,
	"control_job_concurrency_prune":                    mirrorControlJobConcurrencyPrune,
	"control_job_concurrency_release_holder":           mirrorControlJobConcurrencyReleaseHolder,
	"control_job_concurrency_migrate_legacy":           mirrorControlJobConcurrencyMigrateLegacy,
	"control_job_concurrency_activate_migration":       mirrorControlJobConcurrencyActivateMigration,
	"control_job_index_backfill_entry":                 mirrorControlJobIndexBackfillEntry,
	"control_job_index_backfill_complete":              mirrorControlJobIndexBackfillComplete,
	"control_approval_create_lifecycle":                mirrorControlApprovalCreateLifecycle,
	"control_approval_save":                            mirrorControlApprovalSave,
	"control_approval_save_journal":                    mirrorControlApprovalSaveJournal,
	"control_approval_remove":                          mirrorControlApprovalRemove,
	"control_approval_remove_journal":                  mirrorControlApprovalRemoveJournal,
	"control_approval_index_backfill_entry":            mirrorControlApprovalIndexBackfillEntry,
	"control_approval_index_backfill_complete":         mirrorControlApprovalIndexBackfillComplete,
	"control_approval_active_index_prune":              mirrorControlApprovalActiveIndexPrune,
	"control_decision_status_index_backfill_batch":     mirrorControlDecisionStatusIndexBackfillBatch,
	"control_pool_index_backfill_entry":                mirrorControlPoolIndexBackfillEntry,
	"control_pool_index_prune":                         mirrorControlPoolIndexPrune,
	"control_system_draining_index_backfill_entry":     mirrorControlSystemDrainingIndexBackfillEntry,
	"control_system_draining_index_prune":              mirrorControlSystemDrainingIndexPrune,
	"control_tenant_quota_create":                      mirrorControlTenantQuotaCreate,
	"control_tenant_quota_save_journal":                mirrorControlTenantQuotaSaveJournal,
	"control_tenant_quota_remove_journal":              mirrorControlTenantQuotaRemoveJournal,
	"control_tenant_quota_index_backfill_entry":        mirrorControlTenantQuotaIndexBackfillEntry,
	"control_tenant_quota_index_prune":                 mirrorControlTenantQuotaIndexPrune,
	"control_tenant_quota_index_sync":                  mirrorControlTenantQuotaIndexSync,
	"control_tenant_quota_index_backfill_complete":     mirrorControlTenantQuotaIndexBackfillComplete,
	"control_rule_version_put":                         mirrorControlRuleVersionPut,
	"control_exl_acquire":                              mirrorControlExlAcquire,
	"control_exl_acquire_next":                         mirrorControlExlAcquireNext,
	"control_exl_renew":                                mirrorControlExlRenew,
	"control_exl_verify":                               mirrorControlExlVerify,
	"control_exl_release":                              mirrorControlExlRelease,
	"control_exl_reap":                                 mirrorControlExlReap,
	"control_idem_begin":                               mirrorControlIdemBegin,
	"control_idem_commit":                              mirrorControlIdemCommit,
	"control_idem_abort":                               mirrorControlIdemAbort,
	"control_cred_handle_put":                          mirrorControlCredHandlePut,
	"control_cred_handle_del":                          mirrorControlCredHandleDel,
	"control_outbox_append":                            mirrorControlOutboxAppend,
	"control_outbox_ack":                               mirrorControlOutboxAck,
	"control_outbox_bridge":                            mirrorControlOutboxBridge,
	"control_pool_sync_sys":                            mirrorControlPoolSyncSys,
	"control_pool_job_meta":                            mirrorControlPoolJobMeta,
	"control_budget_sync":                              mirrorControlBudgetSync,
	"control_webhook_dlq_put":                          mirrorControlWebhookDLQPut,
	"control_webhook_dlq_reap":                         mirrorControlWebhookDLQReap,
	"control_event_reap":                               mirrorControlEventReap,
	"control_decision_trace_reap":                      mirrorControlDecisionTraceReap,
	"control_decision_trace_created_backfill_entry":    mirrorControlDecisionTraceCreatedBackfillEntry,
	"control_decision_trace_created_backfill_complete": mirrorControlDecisionTraceCreatedBackfillComplete,
	"control_webhook_dlq_update":                       mirrorControlWebhookDLQUpdate,
	"control_webhook_dlq_delete":                       mirrorControlWebhookDLQDelete,
	"control_webhook_dlq_backfill":                     mirrorControlWebhookDLQBackfill,
	"control_pr_admission_barrier_acquire":             mirrorControlPRAdmissionBarrierAcquire,
	"control_pr_admission_barrier_release":             mirrorControlPRAdmissionBarrierRelease,
	"control_event_create_lifecycle":                   mirrorControlEventCreateLifecycle,
	"control_event_save":                               mirrorControlEventSave,
	"control_event_save_journal":                       mirrorControlEventSaveJournal,
	"control_event_remove":                             mirrorControlEventRemove,
	"control_event_remove_journal":                     mirrorControlEventRemoveJournal,
	"control_event_index_backfill_entry":               mirrorControlEventIndexBackfillEntry,
	"control_event_index_backfill_complete":            mirrorControlEventIndexBackfillComplete,
	"control_event_filter_index_prune":                 mirrorControlEventFilterIndexPrune,
	"control_event_arrival_backfill_entry":             mirrorControlEventArrivalBackfillEntry,
	"control_event_arrival_backfill_complete":          mirrorControlEventArrivalBackfillComplete,
	"control_event_trigger_create_lifecycle":           mirrorControlEventTriggerCreateLifecycle,
	"control_event_trigger_save":                       mirrorControlEventTriggerSave,
	"control_event_trigger_save_journal":               mirrorControlEventTriggerSaveJournal,
	"control_event_trigger_remove":                     mirrorControlEventTriggerRemove,
	"control_event_trigger_remove_journal":             mirrorControlEventTriggerRemoveJournal,
	"control_event_trigger_enabled_index_prune":        mirrorControlEventTriggerEnabledIndexPrune,
	"control_event_trigger_index_backfill_entry":       mirrorControlEventTriggerIndexBackfillEntry,
	"control_event_trigger_index_backfill_complete":    mirrorControlEventTriggerIndexBackfillComplete,
	"control_event_trigger_dlq":                        mirrorControlEventTriggerDLQ,
	"control_attempt_create_lifecycle":                 mirrorControlAttemptCreateLifecycle,
	"control_attempt_save":                             mirrorControlAttemptSave,
	"control_attempt_save_journal":                     mirrorControlAttemptSaveJournal,
	"control_attempt_remove":                           mirrorControlAttemptRemove,
	"control_attempt_remove_journal":                   mirrorControlAttemptRemoveJournal,
	"control_attempt_active_index_prune":               mirrorControlAttemptActiveIndexPrune,
	"control_job_deps_register":                        mirrorControlJobDepsRegister,
	"control_job_deps_prune":                           mirrorControlJobDepsPrune,
	"control_job_retry_prune":                          mirrorControlJobRetryPrune,
	"pool_backlog_enqueue":                             mirrorPoolBacklogEnqueue,
	"pool_backlog_remove":                              mirrorPoolBacklogRemove,
	"pool_backlog_preempt":                             mirrorPoolBacklogPreempt,
}

type jobConcurrencyPendingEntry struct {
	ID      string `json:"id"`
	SinceMS int64  `json:"since_ms"`
}

func encodeLuaCJSONString(s string) string {
	var b strings.Builder
	b.Grow(len(s) + 2)
	b.WriteByte('"')
	for i := range len(s) {
		writeLuaCJSONByte(&b, s[i])
	}
	b.WriteByte('"')
	return b.String()
}

func writeLuaCJSONByte(b *strings.Builder, c byte) {
	switch c {
	case '"':
		b.WriteString(`\"`)
	case '\\':
		b.WriteString(`\\`)
	case '/':
		b.WriteString(`\/`)
	case '\b':
		b.WriteString(`\b`)
	case '\f':
		b.WriteString(`\f`)
	case '\n':
		b.WriteString(`\n`)
	case '\r':
		b.WriteString(`\r`)
	case '\t':
		b.WriteString(`\t`)
	default:
		if c < 0x20 || c == 0x7f {
			const hexDigits = "0123456789abcdef"
			b.WriteString(`\u00`)
			b.WriteByte(hexDigits[c>>4])
			b.WriteByte(hexDigits[c&0x0f])
		} else {
			b.WriteByte(c)
		}
	}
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

func validLowerHexSHA256(s string) bool {
	if len(s) != 64 {
		return false
	}
	for _, r := range s {
		if (r < '0' || r > '9') && (r < 'a' || r > 'f') {
			return false
		}
	}
	return true
}

func validSHA256OrNoneKey(prefix, key string) bool {
	if key == prefix+"none" {
		return true
	}
	if !strings.HasPrefix(key, prefix) {
		return false
	}
	return validLowerHexSHA256(key[len(prefix):])
}

func validJobStateOrNoneKey(prefix, key string) bool {
	if !strings.HasPrefix(key, prefix) {
		return false
	}
	switch strings.TrimPrefix(key, prefix) {
	case "none", "queued", "awaiting_approval", "dispatching", "running", "reconciling", "retry_wait", "succeeded", "failed", "cancelled":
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

func validPullRequestAdmissionBarrierKey(base, key string) bool {
	return validSHA256OrNoneKey(base+":pr-cancel:", key)
}

func validPullRequestCancellationReportKeyShape(base, key string) bool {
	prefix := base + ":pr-cancel-report:"
	if !strings.HasPrefix(key, prefix) {
		return false
	}
	return validLowerHexSHA256(key[len(prefix):])
}

func decodeJobConcurrencyPending(raw string) ([]jobConcurrencyPendingEntry, bool) {
	if raw == "" {
		return []jobConcurrencyPendingEntry{}, true
	}
	var pending []jobConcurrencyPendingEntry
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

func concurrencyState(f *Server, key string) (string, bool, []jobConcurrencyPendingEntry, bool) {
	fields, exists := f.DB[key]
	if !exists {
		return "", false, []jobConcurrencyPendingEntry{}, true
	}
	pending, ok := decodeJobConcurrencyPending(fields["pending"])
	if !ok {
		return "", false, nil, false
	}
	holder, holderExists := fields["holder"]
	if holderExists && (holder == "" || pendingHas(pending, holder)) {
		return "", false, nil, false
	}
	return holder, holderExists, pending, true
}

func writeConcurrencyState(f *Server, key, holder string, holderExists bool, pending []jobConcurrencyPendingEntry) {
	fields := f.Hash(key)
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

func removePendingJob(pending []jobConcurrencyPendingEntry, id string) []jobConcurrencyPendingEntry {
	for i, entry := range pending {
		if entry.ID == id {
			return append(pending[:i], pending[i+1:]...)
		}
	}
	return pending
}

func releaseConcurrencyJob(f *Server, key, id string) bool {
	holder, holderExists, pending, ok := concurrencyState(f, key)
	if !ok {
		return false
	}
	pending = removePendingJob(pending, id)
	if holderExists && holder == id {
		if len(pending) > 0 {
			holder = pending[0].ID
			pending = pending[1:]
		} else {
			holderExists = false
			holder = ""
		}
	}
	writeConcurrencyState(f, key, holder, holderExists, pending)
	return true
}

func jobAdmissionClass(state string) string {
	switch state {
	case "queued":
		return "queued"
	case "dispatching", "running", "reconciling":
		return "active"
	default:
		return "none"
	}
}

func pendingHas(pending []jobConcurrencyPendingEntry, id string) bool {
	for _, entry := range pending {
		if entry.ID == id {
			return true
		}
	}
	return false
}
