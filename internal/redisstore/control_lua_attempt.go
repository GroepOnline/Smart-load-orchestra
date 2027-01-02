package redisstore

import _ "embed"

//go:embed lua/lib/cache_telemetry_rollup.lua
var luaLibCacheTelemetryRollup string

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
	// ControlAttemptCreateLifecycle atomically creates an Attempt, advances its incarnation, and updates job, active, and cache-telemetry rollup indexes.
	ControlAttemptCreateLifecycle = newScript("control_attempt_create_lifecycle", composeLua(controlAttemptCreateLifecycleLua, luaLibStripSuffix, luaLibCacheTelemetryRollup))
	// ControlAttemptSave atomically updates an Attempt with CAS and maintains its same-slot active index and cache-telemetry rollup.
	ControlAttemptSave = newScript("control_attempt_save", composeLua(controlAttemptSaveLua, luaLibStripSuffix, luaLibCacheTelemetryRollup))
	// ControlAttemptSaveJournal atomically updates an Attempt, writes its mutation journal, and maintains its active index and cache-telemetry rollup.
	ControlAttemptSaveJournal = newScript("control_attempt_save_journal", composeLua(controlAttemptSaveJournalLua, luaLibStripSuffix, luaLibCacheTelemetryRollup))
	// ControlAttemptRemove atomically deletes an Attempt with CAS and cleans up its job, active, and cache-telemetry rollup indexes.
	ControlAttemptRemove = newScript("control_attempt_remove", composeLua(controlAttemptRemoveLua, luaLibStripSuffix, luaLibCacheTelemetryRollup))
	// ControlAttemptRemoveJournal atomically deletes an Attempt, writes its mutation journal, and cleans up its job, active, and cache-telemetry rollup indexes.
	ControlAttemptRemoveJournal = newScript("control_attempt_remove_journal", composeLua(controlAttemptRemoveJournalLua, luaLibStripSuffix, luaLibCacheTelemetryRollup))
	// ControlAttemptActiveIndexPrune atomically prunes stale members from the attempt active index unless the live entity is active.
	ControlAttemptActiveIndexPrune = newScript("control_attempt_active_index_prune", composeLua(controlAttemptActiveIndexPruneLua, luaLibStripSuffix))
)
