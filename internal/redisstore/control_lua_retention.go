package redisstore

import _ "embed"

//go:embed lua/control_event_reap.lua
var controlEventReapLua string

//go:embed lua/control_decision_trace_reap.lua
var controlDecisionTraceReapLua string

//go:embed lua/control_webhook_dlq_reap.lua
var controlWebhookDLQReapLua string

var (
	// ControlEventReap atomically reaps expired or excess KindEvent entities,
	// lifecycle counters, and all same-slot indexes, updating the durable
	// retention watermark in {tenant:ctl-event}:arrival:meta.
	ControlEventReap = newScript("control_event_reap", composeLua(controlEventReapLua, luaLibStripSuffix, luaLibHasPrefix))
	// ControlDecisionTraceReap atomically reaps expired or excess
	// KindDecisionTrace entities while preserving traces inside the minimum
	// retention floor.
	ControlDecisionTraceReap = newScript("control_decision_trace_reap", composeLua(controlDecisionTraceReapLua, luaLibStripSuffix))
	// ControlWebhookDLQReap atomically reaps expired or excess oldest entries
	// from one per-subscription webhook dead-letter queue in a bounded batch.
	ControlWebhookDLQReap = newScript("control_webhook_dlq_reap", controlWebhookDLQReapLua)
)
