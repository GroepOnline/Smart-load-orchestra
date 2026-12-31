package redisstore

import _ "embed"

//go:embed lua/control_job_batch_admission.lua
var controlJobBatchAdmissionLua string

//go:embed lua/control_job_matrix_reconcile.lua
var controlJobMatrixReconcileLua string

// ControlJobBatchAdmission atomically admits a batch of queued Jobs under
// tenant quota counters and registers their reverse dependency edges in one
// {tenant:ctl-job} slot transition.
var ControlJobBatchAdmission = newScript(
	"control_job_batch_admission",
	composeLua(controlJobBatchAdmissionLua, luaLibStripSuffix),
)

// ControlJobMatrixReconcileSlots atomically releases terminal matrix cell slots
// and promotes pending sibling cells up to max_parallel in {tenant:ctl-job}.
var ControlJobMatrixReconcileSlots = newScript(
	"control_job_matrix_reconcile",
	composeLua(controlJobMatrixReconcileLua, luaLibStripSuffix),
)
