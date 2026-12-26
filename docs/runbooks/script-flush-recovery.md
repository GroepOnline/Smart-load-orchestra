# Runbook: `NOSCRIPT` recovery after `SCRIPT FLUSH`

**Severity:** SEV2 · **Owner:** platform on-call · **Trigger:** Lua `EVALSHA`/`EVAL` returning `NOSCRIPT` in bursts after `SCRIPT FLUSH`, failover, or cache loss.

## Background

Plane-2 lease transitions run as Lua scripts (`claim_attempt.lua`,
`renew_lease.lua`, `complete_attempt.lua`, `reap_expired_leases.lua`,
`budget_*.lua`) on hash-tagged keys (`{pool:<pid>}`, `{bud:<bid>}`). Scripts
are loaded by SHA; `SCRIPT FLUSH` (manual, failover, or `FLUSHALL`-class
operations) invalidates every cached SHA. Per `AGENTS.md` §4 there is **no
`EVALSHA` in pipelines** — but a cold cache still surfaces `NOSCRIPT` on the
first call per script until the client reloads.

## Symptoms

- Log lines `ERR Error running script ... NOSCRIPT No matching script. Please
  use EVAL.` on `claim`/`renew`/`complete`/`reap`/`budget` paths.
- Spike in `409`/`5xx` on `/v1/node/*/leases/*` and control-plane dispatch.
- No data corruption — `NOSCRIPT` is a cache miss, not a state error.

## Immediate recovery (zero downtime)

1. **Do not restart blindly.** The store is healthy; only script SHAs are
   missing. Restarting `chef-server` causes a thundering-herd reconnect and
   loses in-flight idempotency state.
2. Issue `SCRIPT LOAD` for every bundled script, or rely on the client's
   `NOSCRIPT`-then-`EVAL` fallback if implemented — verify which path the
   deployed binary takes (M7+). The fallback must be automatic; if it is not,
   that is a bug — file it, do not paper over it.
3. Pre-warm: after any planned `SCRIPT FLUSH`/failover, run the Go script
   loader **before** reopening traffic so Valkey loads the exact composed
   `Script.Src` payloads matching the compiled binary's `Script.SHA` digests:
   ```sh
   # Standalone Valkey (or comma-separated per-node URLs):
   go run ./tools/cmd/slo-tool load-lua-scripts --redis-url "$VALKEY_URL"

   # Valkey Cluster (discovers and pre-warms every primary shard via ForEachMaster):
   go run ./tools/cmd/slo-tool load-lua-scripts --cluster --redis-url "$VALKEY_URL"
   ```
   (or emit the composed `.lua` files first with `--write-dir /tmp/slo-lua`
   and feed them to `valkey-cli -x SCRIPT LOAD` when loading from a jump host).
4. Watch error rate return to baseline; confirm one claim + one renew + one
   complete succeed on a canary system.

## Verification

- [ ] Zero `NOSCRIPT` in logs for ≥ 5 min (`reaper_interval_ms` = 5000 → at
      least one full reaper cycle clean)
- [ ] `claim_attempt` → `200`, `renew_lease` → `200`, `complete_attempt` →
      `200` on a test attempt
- [ ] `reap_expired_leases` ran (expired attempt moved to `reconciling`,
      never blind back to `queued`)
- [ ] Budget scripts (`reserve`/`release`/`settle`) respond without `NOSCRIPT`

## Prevention

- Never run `SCRIPT FLUSH`/`FLUSHALL` on the production logical DB; use
  targeted `DEL`/`UNLINK` for cache invalidation.
- After any failover (see [valkey-failover.md](valkey-failover.md)), run the
  script-load step as part of the recovery checklist **before** lifting
  traffic restrictions.
- Alert on `NOSCRIPT` count > 0 sustained for > 30 s.
