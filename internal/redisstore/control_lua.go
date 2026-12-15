package redisstore

import "github.com/GroepOnline/Smart-load-orchestra/internal/redislua"

var (
	// ControlEntityCreate atomically creates a control entity and registers it in the kind index.
	ControlEntityCreate = redislua.ControlEntityCreate
	// ControlEntityCreateLifecycle atomically creates a control entity and its persistent incarnation counter.
	ControlEntityCreateLifecycle = redislua.ControlEntityCreateLifecycle
	// ControlEntitySave atomically updates a control entity with If-Match revision CAS.
	ControlEntitySave = redislua.ControlEntitySave
	// ControlEntityRemove atomically deletes a control entity with If-Match revision CAS.
	ControlEntityRemove = redislua.ControlEntityRemove
	// ControlEntitySaveJournal atomically updates an entity and writes its same-slot mutation journal.
	ControlEntitySaveJournal = redislua.ControlEntitySaveJournal
	// ControlEntityRemoveJournal atomically deletes an entity and writes its same-slot mutation journal.
	ControlEntityRemoveJournal = redislua.ControlEntityRemoveJournal
	// EntityJournalComplete marks one mutation journal published.
	EntityJournalComplete = redislua.EntityJournalComplete
	// EntityJournalReap deletes expired mutation journals.
	EntityJournalReap = redislua.EntityJournalReap
	// EntityJournalQuarantine removes a malformed mutation journal from pending while retaining its payload.
	EntityJournalQuarantine = redislua.EntityJournalQuarantine
	// ControlJobAdmissionCreate atomically admits and creates a Job with tenant quota counters.
	ControlJobAdmissionCreate = redislua.ControlJobAdmissionCreate
	// ControlJobSave atomically saves a Job and moves its tenant admission counters.
	ControlJobSave = redislua.ControlJobSave
	// ControlJobRemove atomically deletes a Job and releases its tenant admission counter.
	ControlJobRemove = redislua.ControlJobRemove
	// ControlJobSaveJournal atomically saves a Job, moves admission counters, and writes its mutation journal.
	ControlJobSaveJournal = redislua.ControlJobSaveJournal
	// ControlJobRemoveJournal atomically deletes a Job, releases admission, and writes its mutation journal.
	ControlJobRemoveJournal = redislua.ControlJobRemoveJournal
	// ControlJobConcurrencyPromote atomically promotes the oldest pending workflow-concurrency job.
	ControlJobConcurrencyPromote = redislua.ControlJobConcurrencyPromote
	// ControlJobConcurrencyMigrateLegacy atomically merges legacy repository-name-keyed occupancy into exact repository-ID occupancy.
	ControlJobConcurrencyMigrateLegacy = redislua.ControlJobConcurrencyMigrateLegacy
	// ControlJobConcurrencyActivateMigration atomically publishes durable migration completion and exact-ID activation.
	ControlJobConcurrencyActivateMigration = redislua.ControlJobConcurrencyActivateMigration
	// ControlPRAdmissionBarrierAcquire atomically acquires or refreshes a pull-request admission barrier.
	ControlPRAdmissionBarrierAcquire = redislua.ControlPRAdmissionBarrierAcquire
	// ControlPRAdmissionBarrierRelease atomically releases a pull-request admission barrier.
	ControlPRAdmissionBarrierRelease = redislua.ControlPRAdmissionBarrierRelease
	// ControlRuleVersionPut records an immutable rule revision snapshot.
	ControlRuleVersionPut = redislua.ControlRuleVersionPut
	// ControlExlAcquire acquires or idempotently refreshes an exclusive deploy lease.
	ControlExlAcquire = redislua.ControlExlAcquire
	// ControlExlAcquireNext atomically allocates the next fence and acquires an exclusive worker lease.
	ControlExlAcquireNext = redislua.ControlExlAcquireNext
	// ControlExlRenew extends a held exclusive deploy lease under its fence.
	ControlExlRenew = redislua.ControlExlRenew
	// ControlExlRelease releases a held exclusive deploy lease under its fence.
	ControlExlRelease = redislua.ControlExlRelease
	// ControlExlReap expires held exclusive leases past their expiration timestamp.
	ControlExlReap = redislua.ControlExlReap
	// ControlIdemBegin begins or replays Phase 1 of an idempotency saga.
	ControlIdemBegin = redislua.ControlIdemBegin
	// ControlIdemCommit finalizes Phase 3 of an idempotency saga.
	ControlIdemCommit = redislua.ControlIdemCommit
	// ControlIdemAbort releases an inflight idempotency lock on failure.
	ControlIdemAbort = redislua.ControlIdemAbort
	// ControlOutboxAppend appends an event to its shard outbox.
	ControlOutboxAppend = redislua.ControlOutboxAppend
	// ControlOutboxAck acknowledges and deletes pending events within a shard outbox.
	ControlOutboxAck = redislua.ControlOutboxAck
	// ControlOutboxBridge atomically moves pending outbox events into the same-slot stream.
	ControlOutboxBridge = redislua.ControlOutboxBridge
	// ControlPoolSyncSys projects a System status into {pool:<pid>}:sys:<sid>.
	ControlPoolSyncSys = redislua.ControlPoolSyncSys
	// ControlPoolJobMeta records the Phase 2 job marker {pool:<pid>}:job:<jid>:meta.
	ControlPoolJobMeta = redislua.ControlPoolJobMeta
	// ControlBudgetSync projects a Budget limit into {bud:<bid>}.
	ControlBudgetSync = redislua.ControlBudgetSync
	// ControlWebhookDLQPut durably writes one webhook dead-letter entry.
	ControlWebhookDLQPut = redislua.ControlWebhookDLQPut
	// ControlWebhookDLQUpdate durably updates retry metadata for one webhook dead-letter entry.
	ControlWebhookDLQUpdate = redislua.ControlWebhookDLQUpdate
	// ControlWebhookDLQDelete durably deletes one webhook dead-letter entry.
	ControlWebhookDLQDelete = redislua.ControlWebhookDLQDelete
)

// ControlScripts lists every Control Plane embedded Lua script in a stable order.
var ControlScripts = redislua.ControlScripts

// ControlScriptBySHA resolves a control-plane script by SHA1, or nil.
func ControlScriptBySHA(sha string) *Script { return redislua.ControlScriptBySHA(sha) }

// MustControlScript resolves a control-plane script by name and panics on a typo.
func MustControlScript(name string) *Script { return redislua.MustControlScript(name) }
