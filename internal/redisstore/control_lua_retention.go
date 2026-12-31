package redisstore

import _ "embed"

//go:embed lua/control_event_reap.lua
var controlEventReapLua string

//go:embed lua/control_decision_trace_reap.lua
var controlDecisionTraceReapLua string

//go:embed lua/control_decision_trace_created_backfill_entry.lua
var controlDecisionTraceCreatedBackfillEntryLua string

//go:embed lua/control_decision_trace_created_backfill_complete.lua
var controlDecisionTraceCreatedBackfillCompleteLua string

//go:embed lua/control_webhook_dlq_reap.lua
var controlWebhookDLQReapLua string

var (
	// ControlEventReap atomically prunes expired or excess KindEvent entities,
	// lifecycle counters, and all secondary indexes, and advances the durable
	// retention watermark in arrival:meta.
	ControlEventReap = newScript("control_event_reap", composeLua(controlEventReapLua, luaLibStripSuffix, luaLibHasPrefix))
	// ControlDecisionTraceReap atomically prunes expired or excess KindDecisionTrace
	// entities while enforcing the minimum retention floor.
	ControlDecisionTraceReap = newScript("control_decision_trace_reap", composeLua(controlDecisionTraceReapLua, luaLibStripSuffix))
	// ControlDecisionTraceCreatedBackfillEntry idempotently backfills one
	// pre-existing KindDecisionTrace into the same-slot creation-time sorted set.
	ControlDecisionTraceCreatedBackfillEntry = newScript("control_decision_trace_created_backfill_entry", composeLua(controlDecisionTraceCreatedBackfillEntryLua, luaLibStripSuffix))
	// ControlDecisionTraceCreatedBackfillComplete atomically publishes the
	// durable decision-trace creation-time backfill completion marker.
	ControlDecisionTraceCreatedBackfillComplete = newScript("control_decision_trace_created_backfill_complete", controlDecisionTraceCreatedBackfillCompleteLua)
	// ControlWebhookDLQReap atomically prunes expired or excess webhook dead-letter
	// entries for one subscription in a bounded batch.
	ControlWebhookDLQReap = newScript("control_webhook_dlq_reap", controlWebhookDLQReapLua)
)
