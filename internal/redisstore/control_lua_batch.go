package redisstore

import _ "embed"

//go:embed lua/control_job_batch_admission.lua
var controlJobBatchAdmissionLua string

// ControlJobBatchAdmission atomically admits a batch of queued Jobs under
// tenant quota counters and registers their reverse dependency edges in one
// {tenant:ctl-job} slot transition.
var ControlJobBatchAdmission = newScript(
	"control_job_batch_admission",
	composeLua(controlJobBatchAdmissionLua, luaLibStripSuffix),
)
