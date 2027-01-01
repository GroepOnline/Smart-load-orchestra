package redisstore

import _ "embed"

//go:embed lua/control_exl_verify.lua
var controlExlVerifyLua string

// ControlExlVerify verifies that an exclusive lease is still held by holder_id
// under fence_token and has not expired.
var ControlExlVerify = newScript("control_exl_verify", composeLua(controlExlVerifyLua, luaLibStripSuffix))
