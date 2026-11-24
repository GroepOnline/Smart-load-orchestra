---
name: redis-lua-atomic
description: Verify single-slot store operations and lease fencing decisions.
---

Keep Lua transitions to one slot. Inject time, compare fences, check script errors, and keep floating-point scoring in Go. M0 only runs the three-node Cluster smoke with PING and an explicit CROSSSLOT negative; do not add production scripts or replace the smoke with a mocked Redis client.
