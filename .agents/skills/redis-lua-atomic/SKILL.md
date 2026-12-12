---
name: redis-lua-atomic
description: Verify atomic Valkey transitions, lease fencing, budget replay and durability in standalone and cluster modes.
---

Trace each key from the Go caller to its script under `internal/redisstore/lua/`. Keep a transition within one hash slot. Inject time, check the current fence and online status, and keep floating-point scheduling in Go. Pin critical writes and WAITAOF to the same primary connection.

Run `CGO_ENABLED=1 go test -race -count=1 ./internal/redisstore ./internal/nodeapi ./internal/control`. Then run `make verify-cluster` with VERIFY_PROFILE unset and a working container runtime. Confirm the selected cases in `tools/verify-cluster-profile.sh`.

For lease or budget changes, test duplicate delivery, stale fences, expiry, retry after partial persistence and a primary change. Preserve script error mapping and least-privilege ACLs. Use the real cluster for cross-slot and failover checks.
