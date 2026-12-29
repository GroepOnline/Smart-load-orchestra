package redisstore

import _ "embed"

//go:embed lua/control_job_batch_create.lua
var controlJobBatchCreateLua string

// ControlJobBatchAdmissionCreate atomically admits and creates a batch of
// queued Job entities, updates tenant quota counters and secondary indexes, and
// registers dependency reverse-index edges in one single-slot transition.
var ControlJobBatchAdmissionCreate = newScript(
	"control_job_batch_create",
	composeLua(controlJobBatchCreateLua, luaLibStripSuffix, luaLibValidSHA256OrNone, luaLibValidRepoOrNone),
)
