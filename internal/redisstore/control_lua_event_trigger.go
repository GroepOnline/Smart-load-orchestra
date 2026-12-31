package redisstore

import _ "embed"

//go:embed lua/control_event_trigger_create_lifecycle.lua
var controlEventTriggerCreateLifecycleLua string

//go:embed lua/control_event_trigger_save.lua
var controlEventTriggerSaveLua string

//go:embed lua/control_event_trigger_save_journal.lua
var controlEventTriggerSaveJournalLua string

//go:embed lua/control_event_trigger_remove.lua
var controlEventTriggerRemoveLua string

//go:embed lua/control_event_trigger_remove_journal.lua
var controlEventTriggerRemoveJournalLua string

//go:embed lua/control_event_trigger_enabled_index_prune.lua
var controlEventTriggerEnabledIndexPruneLua string

//go:embed lua/control_event_trigger_index_backfill_entry.lua
var controlEventTriggerIndexBackfillEntryLua string

//go:embed lua/control_event_trigger_index_backfill_complete.lua
var controlEventTriggerIndexBackfillCompleteLua string

//go:embed lua/control_event_trigger_dlq.lua
var controlEventTriggerDLQLua string

var (
	// ControlEventTriggerCreateLifecycle atomically creates an EventTrigger, advances its incarnation, and updates its enabled secondary index.
	ControlEventTriggerCreateLifecycle = newScript("control_event_trigger_create_lifecycle", composeLua(controlEventTriggerCreateLifecycleLua, luaLibStripSuffix, luaLibValidSHA256OrNone))
	// ControlEventTriggerSave atomically updates an EventTrigger with CAS and maintains its enabled secondary index.
	ControlEventTriggerSave = newScript("control_event_trigger_save", composeLua(controlEventTriggerSaveLua, luaLibStripSuffix, luaLibValidSHA256OrNone))
	// ControlEventTriggerSaveJournal atomically updates an EventTrigger, writes its mutation journal, and maintains its enabled secondary index.
	ControlEventTriggerSaveJournal = newScript("control_event_trigger_save_journal", composeLua(controlEventTriggerSaveJournalLua, luaLibStripSuffix, luaLibValidSHA256OrNone))
	// ControlEventTriggerRemove atomically deletes an EventTrigger with CAS and cleans up its enabled secondary index.
	ControlEventTriggerRemove = newScript("control_event_trigger_remove", composeLua(controlEventTriggerRemoveLua, luaLibStripSuffix, luaLibValidSHA256OrNone))
	// ControlEventTriggerRemoveJournal atomically deletes an EventTrigger, writes its mutation journal, and cleans up its enabled secondary index.
	ControlEventTriggerRemoveJournal = newScript("control_event_trigger_remove_journal", composeLua(controlEventTriggerRemoveJournalLua, luaLibStripSuffix, luaLibValidSHA256OrNone))
	// ControlEventTriggerEnabledIndexPrune atomically prunes stale members from one event-trigger enabled secondary index.
	ControlEventTriggerEnabledIndexPrune = newScript("control_event_trigger_enabled_index_prune", controlEventTriggerEnabledIndexPruneLua)
	// ControlEventTriggerIndexBackfillEntry atomically rechecks live EventTrigger fields before backfilling its enabled secondary index.
	ControlEventTriggerIndexBackfillEntry = newScript("control_event_trigger_index_backfill_entry", composeLua(controlEventTriggerIndexBackfillEntryLua, luaLibStripSuffix))
	// ControlEventTriggerIndexBackfillComplete atomically publishes the event-trigger enabled secondary index backfill completion marker.
	ControlEventTriggerIndexBackfillComplete = newScript("control_event_trigger_index_backfill_complete", controlEventTriggerIndexBackfillCompleteLua)
	// ControlEventTriggerDLQ atomically acknowledges a poison stream entry and writes it to the same-slot trigger DLQ stream.
	ControlEventTriggerDLQ = newScript("control_event_trigger_dlq", composeLua(controlEventTriggerDLQLua, luaLibStripSuffix))
)
