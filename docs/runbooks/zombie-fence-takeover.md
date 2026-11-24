# Runbook: zombie fence takeover after runner crash

**Severity:** SEV2 · **Owner:** platform on-call · **Trigger:** runner process dies mid-attempt → lease expiry → `reconciling` → fence-token takeover by a new claim.

## Background

Fencing is the core safety invariant (`AGENTS.md` §4): every lease mutation
carries `X-Fence-Token`, checked atomically in Lua
(`tonumber(ARGV[fence]) ~= tonumber(current_fence)` → `409
ERR_FENCE_MISMATCH`). A crashed runner cannot renew; `reap_expired_leases.lua`
(on `{pool:<pid>}`, every `reaper_interval_ms = 5000`) moves the expired
attempt to `reconciling` — **never blind back to `queued`** — and a fresh
claim issues a strictly greater `fence_token`. `chef-runner` self-fences with
a monotone clock plus `self_fence_margin_ms = 5000`: a partitioned runner
must never believe it still owns the lease.

## Detection

- Attempt stuck in `running`/`claimed` with `lease_expires_at_ms` in the past.
- Runner host metrics: process gone, container exited, node `unhealthy`.
- `reconciling` count rising for the pool.
- Zombie symptom: the dead runner's late `renew`/`complete` returns
  `409 ERR_FENCE_MISMATCH` (expected — proof fencing works, not a bug).

## Procedure

1. **Confirm the runner is actually dead**, not partitioned: check node
   `System.status`, runner heartbeat gap vs. `heartbeat_interval_ms`
   (5000 ms) and `accept_ttl_ms` (20000 ms).
2. Let the reaper do its job — do **not** hand-edit lease keys. Wait up to
   `reaper_interval_ms + running_lease_ttl_ms` worst case, or trigger the
   reaper path if the deployment exposes one.
3. Verify transition: attempt `state` → `reconciling` (never `queued`),
   `fence_token` unchanged until re-claim.
4. Re-dispatch: a new claim on the attempt increments `fence_token`
   monotonically. The old holder's next mutation must fail `409
   ERR_FENCE_MISMATCH`.
5. If the runner was partitioned rather than dead: when it heals, its
   monotone clock detects lease loss (`self_fence_margin_ms`) and it must
   self-terminate the attempt — verify it does not complete with the stale
   fence.

## Verification checklist

- [ ] Attempt reached `reconciling`, then `claimed`/`running` under a new
      fence — monotonic increase confirmed (`fence_token` new > old)
- [ ] Old fence mutation → `409` + `code: ERR_FENCE_MISMATCH`
- [ ] No duplicate side effects (artifact writes, webhook events) from the
      zombie holder — check `DecisionTrace`/audit for the attempt
- [ ] `complete_attempt` by the new holder succeeds; terminal state reached
- [ ] Runner self-fence margin honoured: healed zombie exited, did not
      report `succeeded` with stale fence

## Conformance cross-check

`tests/conformance` (`AttemptMutations/zombie-fence-takeover`) reproduces
this exact sequence deterministically against the reference server — use it
to validate any implementation change to lease expiry or fencing.

## Escalation

A `fence_token` that does **not** increase on re-claim, or a stale holder
completing successfully, is a SEV0 fencing breach — stop dispatch
(`dispatch_mode` → `shadow`/halt), page the tech lead, preserve logs.
