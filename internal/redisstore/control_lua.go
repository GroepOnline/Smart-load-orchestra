package redisstore

import (
	_ "embed"
	"fmt"
)

//go:embed lua/control_system_draining_index_prune.lua
var controlSystemDrainingIndexPruneLua string

//go:embed lua/control_entity_create.lua
var controlEntityCreateLua string

//go:embed lua/control_entity_create_lifecycle.lua
var controlEntityCreateLifecycleLua string

//go:embed lua/control_event_create_lifecycle.lua
var controlEventCreateLifecycleLua string

//go:embed lua/control_event_save.lua
var controlEventSaveLua string

//go:embed lua/control_event_save_journal.lua
var controlEventSaveJournalLua string

//go:embed lua/control_event_remove.lua
var controlEventRemoveLua string

//go:embed lua/control_event_remove_journal.lua
var controlEventRemoveJournalLua string

//go:embed lua/control_event_index_backfill_entry.lua
var controlEventIndexBackfillEntryLua string

//go:embed lua/control_event_index_backfill_complete.lua
var controlEventIndexBackfillCompleteLua string

//go:embed lua/control_event_filter_index_prune.lua
var controlEventFilterIndexPruneLua string

//go:embed lua/control_event_arrival_backfill_entry.lua
var controlEventArrivalBackfillEntryLua string

//go:embed lua/control_event_arrival_backfill_complete.lua
var controlEventArrivalBackfillCompleteLua string

//go:embed lua/control_entity_save.lua
var controlEntitySaveLua string

//go:embed lua/control_entity_save_journal.lua
var controlEntitySaveJournalLua string

//go:embed lua/control_entity_remove.lua
var controlEntityRemoveLua string

//go:embed lua/control_entity_remove_journal.lua
var controlEntityRemoveJournalLua string

//go:embed lua/entity_journal_complete.lua
var entityJournalCompleteLua string

//go:embed lua/entity_journal_reap.lua
var entityJournalReapLua string

//go:embed lua/entity_journal_quarantine.lua
var entityJournalQuarantineLua string

//go:embed lua/control_job_admission_create.lua
var controlJobAdmissionCreateLua string

//go:embed lua/control_job_save.lua
var controlJobSaveLua string

//go:embed lua/control_job_remove.lua
var controlJobRemoveLua string

//go:embed lua/control_job_save_journal.lua
var controlJobSaveJournalLua string

//go:embed lua/control_job_remove_journal.lua
var controlJobRemoveJournalLua string

//go:embed lua/control_job_concurrency_promote.lua
var controlJobConcurrencyPromoteLua string

//go:embed lua/control_job_concurrency_prune.lua
var controlJobConcurrencyPruneLua string

//go:embed lua/control_job_concurrency_release_holder.lua
var controlJobConcurrencyReleaseHolderLua string

//go:embed lua/control_job_concurrency_migrate_legacy.lua
var controlJobConcurrencyMigrateLegacyLua string

//go:embed lua/control_job_concurrency_activate_migration.lua
var controlJobConcurrencyActivateMigrationLua string

//go:embed lua/control_job_index_backfill_entry.lua
var controlJobIndexBackfillEntryLua string

//go:embed lua/control_job_index_backfill_complete.lua
var controlJobIndexBackfillCompleteLua string

//go:embed lua/control_approval_create_lifecycle.lua
var controlApprovalCreateLifecycleLua string

//go:embed lua/control_approval_save.lua
var controlApprovalSaveLua string

//go:embed lua/control_approval_save_journal.lua
var controlApprovalSaveJournalLua string

//go:embed lua/control_approval_remove.lua
var controlApprovalRemoveLua string

//go:embed lua/control_approval_remove_journal.lua
var controlApprovalRemoveJournalLua string

//go:embed lua/control_approval_index_backfill_entry.lua
var controlApprovalIndexBackfillEntryLua string

//go:embed lua/control_approval_index_backfill_complete.lua
var controlApprovalIndexBackfillCompleteLua string

//go:embed lua/control_approval_active_index_prune.lua
var controlApprovalActiveIndexPruneLua string

//go:embed lua/control_decision_status_index_backfill_batch.lua
var controlDecisionStatusIndexBackfillBatchLua string

//go:embed lua/control_pool_index_backfill_entry.lua
var controlPoolIndexBackfillEntryLua string

//go:embed lua/control_pool_index_prune.lua
var controlPoolIndexPruneLua string

//go:embed lua/control_tenant_quota_create.lua
var controlTenantQuotaCreateLua string

//go:embed lua/control_tenant_quota_save_journal.lua
var controlTenantQuotaSaveJournalLua string

//go:embed lua/control_tenant_quota_remove_journal.lua
var controlTenantQuotaRemoveJournalLua string

//go:embed lua/control_tenant_quota_index_backfill_entry.lua
var controlTenantQuotaIndexBackfillEntryLua string

//go:embed lua/control_tenant_quota_index_prune.lua
var controlTenantQuotaIndexPruneLua string

//go:embed lua/control_tenant_quota_index_sync.lua
var controlTenantQuotaIndexSyncLua string

//go:embed lua/control_tenant_quota_index_backfill_complete.lua
var controlTenantQuotaIndexBackfillCompleteLua string

//go:embed lua/control_pr_admission_barrier_acquire.lua
var controlPRAdmissionBarrierAcquireLua string

//go:embed lua/control_pr_admission_barrier_release.lua
var controlPRAdmissionBarrierReleaseLua string

//go:embed lua/control_rule_version_put.lua
var controlRuleVersionPutLua string

//go:embed lua/control_exl_acquire.lua
var controlExlAcquireLua string

//go:embed lua/control_exl_acquire_next.lua
var controlExlAcquireNextLua string

//go:embed lua/control_exl_renew.lua
var controlExlRenewLua string

//go:embed lua/control_exl_release.lua
var controlExlReleaseLua string

//go:embed lua/control_exl_reap.lua
var controlExlReapLua string

//go:embed lua/control_idem_begin.lua
var controlIdemBeginLua string

//go:embed lua/control_idem_commit.lua
var controlIdemCommitLua string

//go:embed lua/control_idem_abort.lua
var controlIdemAbortLua string

//go:embed lua/control_cred_handle_put.lua
var controlCredHandlePutLua string

//go:embed lua/control_cred_handle_del.lua
var controlCredHandleDelLua string

//go:embed lua/control_outbox_append.lua
var controlOutboxAppendLua string

//go:embed lua/control_outbox_ack.lua
var controlOutboxAckLua string

//go:embed lua/control_outbox_bridge.lua
var controlOutboxBridgeLua string

//go:embed lua/control_pool_sync_sys.lua
var controlPoolSyncSysLua string

//go:embed lua/control_pool_job_meta.lua
var controlPoolJobMetaLua string

//go:embed lua/control_budget_sync.lua
var controlBudgetSyncLua string

//go:embed lua/control_webhook_dlq_put.lua
var controlWebhookDLQPutLua string

//go:embed lua/control_webhook_dlq_update.lua
var controlWebhookDLQUpdateLua string

//go:embed lua/control_webhook_dlq_delete.lua
var controlWebhookDLQDeleteLua string

//go:embed lua/control_webhook_dlq_backfill.lua
var controlWebhookDLQBackfillLua string

var (
	// ControlEntityCreate atomically creates a control entity and registers it in the kind index.
	ControlEntityCreate = newScript("control_entity_create", composeLua(controlEntityCreateLua, luaLibStripSuffix))
	// ControlEntityCreateLifecycle atomically creates a control entity and its persistent incarnation counter.
	ControlEntityCreateLifecycle = newScript("control_entity_create_lifecycle", composeLua(controlEntityCreateLifecycleLua, luaLibStripSuffix))
	// ControlEntitySave atomically updates a control entity with If-Match revision CAS.
	ControlEntitySave = newScript("control_entity_save", composeLua(controlEntitySaveLua, luaLibStripSuffix))
	// ControlEntityRemove atomically deletes a control entity with If-Match revision CAS.
	ControlEntityRemove = newScript("control_entity_remove", composeLua(controlEntityRemoveLua, luaLibStripSuffix))
	// ControlEntitySaveJournal atomically updates an entity and writes its same-slot mutation journal.
	ControlEntitySaveJournal = newScript("control_entity_save_journal", composeLua(controlEntitySaveJournalLua, luaLibStripSuffix))
	// ControlEntityRemoveJournal atomically deletes an entity and writes its same-slot mutation journal.
	ControlEntityRemoveJournal = newScript("control_entity_remove_journal", composeLua(controlEntityRemoveJournalLua, luaLibStripSuffix))
	// EntityJournalComplete marks one mutation journal published.
	EntityJournalComplete = newScript("entity_journal_complete", composeLua(entityJournalCompleteLua, luaLibStripSuffix))
	// EntityJournalReap deletes expired mutation journals.
	EntityJournalReap = newScript("entity_journal_reap", composeLua(entityJournalReapLua, luaLibStripSuffix))
	// EntityJournalQuarantine removes a malformed mutation journal from pending while retaining its payload.
	EntityJournalQuarantine = newScript("entity_journal_quarantine", composeLua(entityJournalQuarantineLua, luaLibStripSuffix))
	// ControlJobAdmissionCreate atomically admits and creates a Job with tenant quota counters.
	ControlJobAdmissionCreate = newScript("control_job_admission_create", composeLua(controlJobAdmissionCreateLua, luaLibStripSuffix, luaLibDecodePending, luaLibRemovePending, luaLibValidSHA256OrNone, luaLibValidStateOrNone, luaLibValidRepoOrNone, luaLibConcurrencyIdentity))
	// ControlJobSave atomically saves a Job and moves its tenant admission counters.
	ControlJobSave = newScript("control_job_save", composeLua(controlJobSaveLua, luaLibValidClass, luaLibStripSuffix, luaLibDecodePending, luaLibRemovePending, luaLibValidSHA256OrNone, luaLibValidStateOrNone, luaLibValidRepoOrNone))
	// ControlJobRemove atomically deletes a Job and releases its tenant admission counter.
	ControlJobRemove = newScript("control_job_remove", composeLua(controlJobRemoveLua, luaLibStripSuffix, luaLibDecodePending, luaLibRemovePending, luaLibValidSHA256OrNone, luaLibValidStateOrNone, luaLibValidRepoOrNone))
	// ControlJobSaveJournal atomically saves a Job, moves admission counters, and writes its mutation journal.
	ControlJobSaveJournal = newScript("control_job_save_journal", composeLua(controlJobSaveJournalLua, luaLibValidClass, luaLibStripSuffix, luaLibDecodePending, luaLibRemovePending, luaLibValidSHA256OrNone, luaLibValidStateOrNone, luaLibValidRepoOrNone))
	// ControlJobRemoveJournal atomically deletes a Job, releases admission, and writes its mutation journal.
	ControlJobRemoveJournal = newScript("control_job_remove_journal", composeLua(controlJobRemoveJournalLua, luaLibStripSuffix, luaLibDecodePending, luaLibRemovePending, luaLibValidSHA256OrNone, luaLibValidStateOrNone, luaLibValidRepoOrNone))
	// ControlJobConcurrencyPromote atomically promotes the oldest pending workflow-concurrency job.
	ControlJobConcurrencyPromote = newScript("control_job_concurrency_promote", composeLua(controlJobConcurrencyPromoteLua, luaLibStripSuffix, luaLibDecodePending))
	// ControlJobConcurrencyPrune atomically removes an idle workflow-concurrency group from idx:conc_queued.
	ControlJobConcurrencyPrune = newScript("control_job_concurrency_prune", composeLua(controlJobConcurrencyPruneLua, luaLibStripSuffix, luaLibDecodePending))
	// ControlJobConcurrencyReleaseHolder atomically clears a stale workflow-concurrency holder and promotes or prunes.
	ControlJobConcurrencyReleaseHolder = newScript("control_job_concurrency_release_holder", composeLua(controlJobConcurrencyReleaseHolderLua, luaLibStripSuffix, luaLibDecodePending))
	// ControlJobConcurrencyMigrateLegacy atomically merges legacy repository-name-keyed occupancy into exact repository-ID occupancy.
	ControlJobConcurrencyMigrateLegacy = newScript("control_job_concurrency_migrate_legacy", composeLua(controlJobConcurrencyMigrateLegacyLua, luaLibDecodePending))
	// ControlJobConcurrencyActivateMigration atomically publishes durable migration completion and exact-ID activation.
	ControlJobConcurrencyActivateMigration = newScript("control_job_concurrency_activate_migration", controlJobConcurrencyActivateMigrationLua)
	// ControlJobIndexBackfillEntry atomically rechecks live job state before backfilling its secondary indexes.
	ControlJobIndexBackfillEntry = newScript("control_job_index_backfill_entry", composeLua(controlJobIndexBackfillEntryLua, luaLibStripSuffix, luaLibValidSHA256OrNone, luaLibValidStateOrNone, luaLibValidRepoOrNone))
	// ControlJobIndexBackfillComplete atomically publishes durable secondary-index backfill completion.
	ControlJobIndexBackfillComplete = newScript("control_job_index_backfill_complete", controlJobIndexBackfillCompleteLua)
	// ControlApprovalCreateLifecycle atomically creates an Approval, advances its incarnation, and updates secondary indexes.
	ControlApprovalCreateLifecycle = newScript("control_approval_create_lifecycle", composeLua(controlApprovalCreateLifecycleLua, luaLibStripSuffix, luaLibValidSHA256OrNone))
	// ControlApprovalSave atomically updates an Approval with CAS and maintains its secondary indexes.
	ControlApprovalSave = newScript("control_approval_save", composeLua(controlApprovalSaveLua, luaLibStripSuffix, luaLibValidSHA256OrNone, luaLibExtractConsumedToken))
	// ControlApprovalSaveJournal atomically updates an Approval, writes its mutation journal, and maintains secondary indexes.
	ControlApprovalSaveJournal = newScript("control_approval_save_journal", composeLua(controlApprovalSaveJournalLua, luaLibStripSuffix, luaLibValidSHA256OrNone, luaLibExtractConsumedToken))
	// ControlApprovalRemove atomically deletes an Approval with CAS and cleans up its secondary indexes.
	ControlApprovalRemove = newScript("control_approval_remove", composeLua(controlApprovalRemoveLua, luaLibStripSuffix, luaLibValidSHA256OrNone, luaLibExtractConsumedToken))
	// ControlApprovalRemoveJournal atomically deletes an Approval, writes its mutation journal, and cleans up secondary indexes.
	ControlApprovalRemoveJournal = newScript("control_approval_remove_journal", composeLua(controlApprovalRemoveJournalLua, luaLibStripSuffix, luaLibValidSHA256OrNone, luaLibExtractConsumedToken))
	// ControlApprovalIndexBackfillEntry atomically rechecks live approval state before backfilling its secondary indexes.
	ControlApprovalIndexBackfillEntry = newScript("control_approval_index_backfill_entry", composeLua(controlApprovalIndexBackfillEntryLua, luaLibStripSuffix, luaLibValidSHA256OrNone))
	// ControlApprovalIndexBackfillComplete atomically publishes durable approval secondary-index backfill completion.
	ControlApprovalIndexBackfillComplete = newScript("control_approval_index_backfill_complete", controlApprovalIndexBackfillCompleteLua)
	// ControlApprovalActiveIndexPrune atomically prunes stale members from one approval active secondary index unless live entity is still active.
	ControlApprovalActiveIndexPrune = newScript("control_approval_active_index_prune", controlApprovalActiveIndexPruneLua)
	// ControlDecisionStatusIndexBackfillBatch atomically reads live decision statuses and updates their same-slot status secondary indexes in one batch.
	ControlDecisionStatusIndexBackfillBatch = newScript("control_decision_status_index_backfill_batch", composeLua(controlDecisionStatusIndexBackfillBatchLua, luaLibStripSuffix))
	// ControlPoolIndexBackfillEntry atomically rechecks live pool_id before backfilling one pool secondary index entry.
	ControlPoolIndexBackfillEntry = newScript("control_pool_index_backfill_entry", composeLua(controlPoolIndexBackfillEntryLua, luaLibStripSuffix))
	// ControlPoolIndexPrune atomically prunes stale members from one pool secondary index unless live entity still belongs to the pool.
	ControlPoolIndexPrune = newScript("control_pool_index_prune", composeLua(controlPoolIndexPruneLua, luaLibStripSuffix))
	// ControlTenantQuotaCreate atomically creates a TenantQuota entity and indexes it in its same-slot tenant index.
	ControlTenantQuotaCreate = newScript("control_tenant_quota_create", composeLua(controlTenantQuotaCreateLua, luaLibStripSuffix))
	// ControlTenantQuotaSaveJournal atomically updates a TenantQuota, syncs its tenant index, and writes its mutation journal.
	ControlTenantQuotaSaveJournal = newScript("control_tenant_quota_save_journal", composeLua(controlTenantQuotaSaveJournalLua, luaLibStripSuffix, luaLibValidSHA256OrNone))
	// ControlTenantQuotaRemoveJournal atomically deletes a TenantQuota, removes it from its tenant index, and writes its mutation journal.
	ControlTenantQuotaRemoveJournal = newScript("control_tenant_quota_remove_journal", composeLua(controlTenantQuotaRemoveJournalLua, luaLibStripSuffix, luaLibValidSHA256OrNone))
	// ControlTenantQuotaIndexBackfillEntry atomically rechecks live tenant_id before backfilling one tenant quota secondary index entry.
	ControlTenantQuotaIndexBackfillEntry = newScript("control_tenant_quota_index_backfill_entry", composeLua(controlTenantQuotaIndexBackfillEntryLua, luaLibStripSuffix))
	// ControlTenantQuotaIndexPrune atomically prunes stale members from one tenant quota secondary index unless live entity still belongs to the tenant.
	ControlTenantQuotaIndexPrune = newScript("control_tenant_quota_index_prune", controlTenantQuotaIndexPruneLua)
	// ControlTenantQuotaIndexSync atomically moves one quota between tenant secondary indexes (or adds/removes a side).
	ControlTenantQuotaIndexSync = newScript("control_tenant_quota_index_sync", controlTenantQuotaIndexSyncLua)
	// ControlTenantQuotaIndexBackfillComplete atomically publishes the tenant quota secondary index backfill completion marker.
	ControlTenantQuotaIndexBackfillComplete = newScript("control_tenant_quota_index_backfill_complete", controlTenantQuotaIndexBackfillCompleteLua)
	// ControlPRAdmissionBarrierAcquire atomically acquires or refreshes a pull-request admission barrier.
	ControlPRAdmissionBarrierAcquire = newScript("control_pr_admission_barrier_acquire", composeLua(controlPRAdmissionBarrierAcquireLua, luaLibStripSuffix))
	// ControlPRAdmissionBarrierRelease atomically releases a pull-request admission barrier.
	ControlPRAdmissionBarrierRelease = newScript("control_pr_admission_barrier_release", composeLua(controlPRAdmissionBarrierReleaseLua, luaLibStripSuffix))
	// ControlRuleVersionPut records an immutable rule revision snapshot.
	ControlRuleVersionPut = newScript("control_rule_version_put", composeLua(controlRuleVersionPutLua, luaLibStripSuffix))
	// ControlExlAcquire acquires or idempotently refreshes an exclusive deploy lease.
	ControlExlAcquire = newScript("control_exl_acquire", composeLua(controlExlAcquireLua, luaLibStripSuffix))
	// ControlExlAcquireNext atomically allocates the next fence and acquires an exclusive worker lease.
	ControlExlAcquireNext = newScript("control_exl_acquire_next", composeLua(controlExlAcquireNextLua, luaLibStripSuffix))
	// ControlExlRenew extends a held exclusive deploy lease under its fence.
	ControlExlRenew = newScript("control_exl_renew", composeLua(controlExlRenewLua, luaLibStripSuffix))
	// ControlExlRelease releases a held exclusive deploy lease under its fence.
	ControlExlRelease = newScript("control_exl_release", composeLua(controlExlReleaseLua, luaLibStripSuffix))
	// ControlExlReap expires held exclusive leases past their expiration timestamp.
	ControlExlReap = newScript("control_exl_reap", composeLua(controlExlReapLua, luaLibStripSuffix))
	// ControlIdemBegin begins or replays Phase 1 of an idempotency saga.
	ControlIdemBegin = newScript("control_idem_begin", controlIdemBeginLua)
	// ControlIdemCommit finalizes Phase 3 of an idempotency saga.
	ControlIdemCommit = newScript("control_idem_commit", controlIdemCommitLua)
	// ControlIdemAbort releases an inflight idempotency lock on failure.
	ControlIdemAbort = newScript("control_idem_abort", controlIdemAbortLua)
	// ControlCredHandlePut durably stores one sealed credential revocation handle.
	ControlCredHandlePut = newScript("control_cred_handle_put", controlCredHandlePutLua)
	// ControlCredHandleDel durably removes one confirmed revoked credential handle.
	ControlCredHandleDel = newScript("control_cred_handle_del", controlCredHandleDelLua)
	// ControlOutboxAppend appends an event to its shard outbox.
	ControlOutboxAppend = newScript("control_outbox_append", composeLua(controlOutboxAppendLua, luaLibStripSuffix))
	// ControlOutboxAck acknowledges and deletes pending events within a shard outbox.
	ControlOutboxAck = newScript("control_outbox_ack", composeLua(controlOutboxAckLua, luaLibStripSuffix))
	// ControlOutboxBridge atomically moves pending outbox events into the same-slot stream.
	ControlOutboxBridge = newScript("control_outbox_bridge", composeLua(controlOutboxBridgeLua, luaLibStripSuffix))
	// ControlPoolSyncSys projects a System status into {pool:<pid>}:sys:<sid>.
	ControlPoolSyncSys = newScript("control_pool_sync_sys", controlPoolSyncSysLua)
	// ControlPoolJobMeta records the Phase 2 job marker {pool:<pid>}:job:<jid>:meta.
	ControlPoolJobMeta = newScript("control_pool_job_meta", controlPoolJobMetaLua)
	// ControlBudgetSync projects a Budget limit into {bud:<bid>}.
	ControlBudgetSync = newScript("control_budget_sync", controlBudgetSyncLua)
	// ControlWebhookDLQPut durably writes one webhook dead-letter entry.
	ControlWebhookDLQPut = newScript("control_webhook_dlq_put", composeLua(controlWebhookDLQPutLua, luaLibNormalizeUTCTS))
	// ControlWebhookDLQUpdate durably updates retry metadata for one webhook dead-letter entry.
	ControlWebhookDLQUpdate = newScript("control_webhook_dlq_update", controlWebhookDLQUpdateLua)
	// ControlWebhookDLQDelete durably deletes one webhook dead-letter entry.
	ControlWebhookDLQDelete = newScript("control_webhook_dlq_delete", composeLua(controlWebhookDLQDeleteLua, luaLibNormalizeUTCTS))
	// ControlWebhookDLQBackfill durably backfills missing DLQ ZSET index members and sets the readiness marker.
	ControlWebhookDLQBackfill = newScript("control_webhook_dlq_backfill", controlWebhookDLQBackfillLua)
	// ControlEventCreateLifecycle atomically creates a KindEvent entity and updates its type and job_id secondary indexes.
	ControlEventCreateLifecycle = newScript("control_event_create_lifecycle", composeLua(controlEventCreateLifecycleLua, luaLibStripSuffix, luaLibHasPrefix))
	// ControlEventSave atomically updates a KindEvent entity and reconciles its type and job_id secondary indexes.
	ControlEventSave = newScript("control_event_save", composeLua(controlEventSaveLua, luaLibStripSuffix, luaLibHasPrefix))
	// ControlEventSaveJournal atomically updates a KindEvent entity, writes its mutation journal, and reconciles its secondary indexes.
	ControlEventSaveJournal = newScript("control_event_save_journal", composeLua(controlEventSaveJournalLua, luaLibStripSuffix, luaLibHasPrefix))
	// ControlEventRemove atomically removes a KindEvent entity and its type and job_id secondary index entries.
	ControlEventRemove = newScript("control_event_remove", composeLua(controlEventRemoveLua, luaLibStripSuffix, luaLibHasPrefix))
	// ControlEventRemoveJournal atomically removes a KindEvent entity, writes its mutation journal, and cleans up its secondary indexes.
	ControlEventRemoveJournal = newScript("control_event_remove_journal", composeLua(controlEventRemoveJournalLua, luaLibStripSuffix, luaLibHasPrefix))
	// ControlEventIndexBackfillEntry idempotently backfills one pre-existing KindEvent into its secondary indexes.
	ControlEventIndexBackfillEntry = newScript("control_event_index_backfill_entry", composeLua(controlEventIndexBackfillEntryLua, luaLibStripSuffix, luaLibHasPrefix))
	// ControlEventIndexBackfillComplete atomically publishes the event secondary index backfill completion marker.
	ControlEventIndexBackfillComplete = newScript("control_event_index_backfill_complete", controlEventIndexBackfillCompleteLua)
	// ControlEventFilterIndexPrune atomically prunes stale members from one event filter secondary index unless live entity still matches.
	ControlEventFilterIndexPrune = newScript("control_event_filter_index_prune", controlEventFilterIndexPruneLua)
	// ControlEventArrivalBackfillEntry idempotently backfills one pre-existing KindEvent into the monotonic arrival sequence index.
	ControlEventArrivalBackfillEntry = newScript("control_event_arrival_backfill_entry", composeLua(controlEventArrivalBackfillEntryLua, luaLibStripSuffix))
	// ControlEventArrivalBackfillComplete atomically publishes the event arrival-sequence backfill completion marker.
	ControlEventArrivalBackfillComplete = newScript("control_event_arrival_backfill_complete", controlEventArrivalBackfillCompleteLua)
	ControlSystemDrainingIndexPrune     = newScript("control_system_draining_index_prune", controlSystemDrainingIndexPruneLua)
)

// ControlScripts lists every Control Plane embedded Lua script in a stable order.
var ControlScripts = []*Script{
	ControlEntityCreate,
	ControlEntityCreateLifecycle,
	ControlEntitySave,
	ControlEntityRemove,
	ControlEntitySaveJournal,
	ControlEntityRemoveJournal,
	EntityJournalComplete,
	EntityJournalReap,
	EntityJournalQuarantine,
	ControlJobAdmissionCreate,
	ControlJobSave,
	ControlJobRemove,
	ControlJobSaveJournal,
	ControlJobRemoveJournal,
	ControlJobConcurrencyPromote,
	ControlJobConcurrencyPrune,
	ControlJobConcurrencyReleaseHolder,
	ControlJobConcurrencyMigrateLegacy,
	ControlJobConcurrencyActivateMigration,
	ControlJobIndexBackfillEntry,
	ControlJobIndexBackfillComplete,
	ControlApprovalCreateLifecycle,
	ControlApprovalSave,
	ControlApprovalSaveJournal,
	ControlApprovalRemove,
	ControlApprovalRemoveJournal,
	ControlApprovalIndexBackfillEntry,
	ControlApprovalIndexBackfillComplete,
	ControlApprovalActiveIndexPrune,
	ControlDecisionStatusIndexBackfillBatch,
	ControlPoolIndexBackfillEntry,
	ControlPoolIndexPrune,
	ControlTenantQuotaCreate,
	ControlTenantQuotaSaveJournal,
	ControlTenantQuotaRemoveJournal,
	ControlTenantQuotaIndexBackfillEntry,
	ControlTenantQuotaIndexPrune,
	ControlTenantQuotaIndexSync,
	ControlTenantQuotaIndexBackfillComplete,
	ControlPRAdmissionBarrierAcquire,
	ControlPRAdmissionBarrierRelease,
	ControlRuleVersionPut,
	ControlExlAcquire,
	ControlExlAcquireNext,
	ControlExlRenew,
	ControlExlVerify,
	ControlExlRelease,
	ControlExlReap,
	ControlIdemBegin,
	ControlIdemCommit,
	ControlIdemAbort,
	ControlCredHandlePut,
	ControlCredHandleDel,
	ControlOutboxAppend,
	ControlOutboxAck,
	ControlOutboxBridge,
	ControlPoolSyncSys,
	ControlPoolJobMeta,
	ControlBudgetSync,
	ControlWebhookDLQPut,
	ControlWebhookDLQUpdate,
	ControlWebhookDLQDelete,
	ControlWebhookDLQBackfill,
	ControlEventCreateLifecycle,
	ControlEventSave,
	ControlEventSaveJournal,
	ControlEventRemove,
	ControlEventRemoveJournal,
	ControlEventIndexBackfillEntry,
	ControlEventIndexBackfillComplete,
	ControlEventFilterIndexPrune,
	ControlEventArrivalBackfillEntry,
	ControlEventArrivalBackfillComplete,
	ControlAttemptCreateLifecycle,
	ControlAttemptSave,
	ControlAttemptSaveJournal,
	ControlAttemptRemove,
	ControlAttemptRemoveJournal,
	ControlAttemptActiveIndexPrune,
	ControlJobDepsRegister,
	ControlJobDepsPrune,
	ControlJobRetryPrune,
	ControlJobBatchAdmission,
	ControlJobMatrixReconcileSlots,
	ControlEventReap,
	ControlDecisionTraceReap,
	ControlDecisionTraceCreatedBackfillEntry,
	ControlDecisionTraceCreatedBackfillComplete,
	ControlWebhookDLQReap,
	ControlPoolBacklogEnqueue,
	ControlPoolBacklogRemove,
	ControlPoolBacklogPreempt,
	ControlEventTriggerCreateLifecycle,
	ControlEventTriggerSave,
	ControlEventTriggerSaveJournal,
	ControlEventTriggerRemove,
	ControlEventTriggerRemoveJournal,
	ControlEventTriggerEnabledIndexPrune,
	ControlEventTriggerIndexBackfillEntry,
	ControlEventTriggerIndexBackfillComplete,
	ControlEventTriggerDLQ,
	ControlSystemDrainingIndexPrune,
}

var controlScriptBySHA = func() map[string]*Script {
	bySHA := make(map[string]*Script, len(ControlScripts))
	for _, s := range ControlScripts {
		bySHA[s.SHA] = s
	}
	return bySHA
}()

// ControlScriptBySHA resolves a control-plane script by SHA1, or nil.
func ControlScriptBySHA(sha string) *Script { return controlScriptBySHA[sha] }

// MustControlScript resolves a control-plane script by name and panics on a typo.
func MustControlScript(name string) *Script {
	for _, s := range ControlScripts {
		if s.Name == name {
			return s
		}
	}
	panic(fmt.Sprintf("redisstore: unknown control script %q", name))
}
