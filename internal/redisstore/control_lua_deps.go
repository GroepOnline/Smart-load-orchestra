package redisstore

import _ "embed"

//go:embed lua/control_job_deps_register.lua
var controlJobDepsRegisterLua string

//go:embed lua/control_job_deps_prune.lua
var controlJobDepsPruneLua string

var (
	// ControlJobDepsRegister atomically registers a job's upstream dependency
	// reverse-index edges and enqueues the job in idx:deps_waiting while queued.
	ControlJobDepsRegister = newScript("control_job_deps_register", composeLua(controlJobDepsRegisterLua, luaLibStripSuffix))
	// ControlJobDepsPrune atomically removes a job from idx:deps_waiting when
	// forced or when the live job is missing or no longer queued.
	ControlJobDepsPrune = newScript("control_job_deps_prune", composeLua(controlJobDepsPruneLua, luaLibStripSuffix))
)
