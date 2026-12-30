package redisstore

import _ "embed"

//go:embed lua/pool_backlog_enqueue.lua
var poolBacklogEnqueueLua string

//go:embed lua/pool_backlog_remove.lua
var poolBacklogRemoveLua string

//go:embed lua/pool_backlog_preempt.lua
var poolBacklogPreemptLua string

// ControlPoolBacklogEnqueue atomically inserts a capacity-blocked job into its
// pool's same-slot priority backlog.
var ControlPoolBacklogEnqueue = newScript(
	"pool_backlog_enqueue",
	composeLua(poolBacklogEnqueueLua, luaLibStripSuffix),
)

// ControlPoolBacklogRemove atomically removes a job from its pool's same-slot
// priority backlog and updates tenant counters.
var ControlPoolBacklogRemove = newScript(
	"pool_backlog_remove",
	composeLua(poolBacklogRemoveLua, luaLibStripSuffix),
)

// ControlPoolBacklogPreempt atomically claims an in-flight preemption marker
// for an active attempt inside {pool:<pid>}:backlog:preempt.
var ControlPoolBacklogPreempt = newScript(
	"pool_backlog_preempt",
	composeLua(poolBacklogPreemptLua, luaLibStripSuffix),
)
