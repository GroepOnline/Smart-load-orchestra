package redisstore

import _ "embed"

//go:embed lua/control_attempt_create_lifecycle.lua
var controlAttemptCreateLifecycleLua string

//go:embed lua/control_attempt_save.lua
var controlAttemptSaveLua string

//go:embed lua/control_attempt_save_journal.lua
var controlAttemptSaveJournalLua string

//go:embed lua/control_attempt_remove.lua
var controlAttemptRemoveLua string

//go:embed lua/control_attempt_remove_journal.lua
var controlAttemptRemoveJournalLua string

//go:embed lua/control_attempt_active_index_prune.lua
var controlAttemptActiveIndexPruneLua string

var (
	// ControlAttemptCreateLifecycle atomically creates an Attempt, advances its incarnation, and updates job and active indexes.
	ControlAttemptCreateLifecycle = newScript("control_attempt_create_lifecycle", composeLua(controlAttemptCreateLifecycleLua, luaLibStripSuffix))
	// ControlAttemptSave atomically updates an Attempt with CAS and maintains its same-slot active index.
	ControlAttemptSave = newScript("control_attempt_save", composeLua(controlAttemptSaveLua, luaLibStripSuffix))
	// ControlAttemptSaveJournal atomically updates an Attempt, writes its mutation journal, and maintains its active index.
	ControlAttemptSaveJournal = newScript("control_attempt_save_journal", composeLua(controlAttemptSaveJournalLua, luaLibStripSuffix))
	// ControlAttemptRemove atomically deletes an Attempt with CAS and cleans up its job and active indexes.
	ControlAttemptRemove = newScript("control_attempt_remove", composeLua(controlAttemptRemoveLua, luaLibStripSuffix))
	// ControlAttemptRemoveJournal atomically deletes an Attempt, writes its mutation journal, and cleans up its job and active indexes.
	ControlAttemptRemoveJournal = newScript("control_attempt_remove_journal", composeLua(controlAttemptRemoveJournalLua, luaLibStripSuffix))
	// ControlAttemptActiveIndexPrune atomically prunes stale members from the attempt active index unless the live entity is active.
	ControlAttemptActiveIndexPrune = newScript("control_attempt_active_index_prune", composeLua(controlAttemptActiveIndexPruneLua, luaLibStripSuffix))
)
