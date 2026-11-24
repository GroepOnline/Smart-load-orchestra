# Runbook: Valkey failover within `failover_budget_ms`

**Severity:** SEV1 · **Owner:** platform on-call · **Last reviewed:** SPEC v2.4 / AGENTS.md §2

## Scope and versions

- Primary store: **Valkey `9.0` (min) / `9.1` (target)**. Compatible fallback:
  Redis `7.2+` / `8.2+`.
- **Redis `8.0` is excluded** — it reaches end-of-life on 1 Dec 2026 (see
  `docs/M0-VERIFICATION.md`). Do not run failover drills or capacity planning
  against it.
- All critical writes go through `DurabilityPin`: standalone executes directly
  + `WaitAOF`; cluster uses `MasterForKey` → `master.Conn()` → Lua +
  `conn.WaitAOF`. There is no `EVALSHA` in pipelines, so a promoted replica
  never serves stale script state silently — but see
  [script-flush-recovery.md](script-flush-recovery.md) for `NOSCRIPT`.

## Budget

`failover_budget_ms = 15000`. Detection + promotion + first successful
`DurabilityPin` write must complete inside this window. Timer invariants
(`AGENTS.md` §4) guarantee leases survive the gap:
`accept_ttl_ms (20000) >= failover + heartbeat (15000+5000)` and
`running_lease_ttl_ms (45000) >= failover + 3*heartbeat`.

## Detection

1. `chef-server` logs: `dial tcp ... i/o timeout` / `READONLY` / `CLUSTERDOWN`
   bursts on the Redis client.
2. Metrics: command error rate, `WAIT`/`WAITAOF` latency p99, pool
   `inflight` stalling.
3. Probe: `valkey-cli -h <primary> PING` from a bastion inside the same VPC.

## Standalone failover

1. Confirm the primary is actually dead, not partitioned: check replica
   `INFO replication` (`master_link_status:down`) and client error spread.
2. Promote the replica:
   `valkey-cli -h <replica> REPLICAOF NO ONE` then verify `ROLE` = master.
3. Repoint `CHEF_REDIS_*` (host/port or sentinel name) via the config
   management path — **Class-B env only**, never inline in code.
4. Restart or reload `chef-server` planes that hold pooled connections
   (`--planes=control,node,telemetry` as deployed).
5. Verify `DurabilityPin` write: issue a benign control-plane mutation and
   confirm `WAITAOF` returns before the response commits.

## Cluster failover

1. `CLUSTER NODES` / `CLUSTER INFO` — identify the failed master and its
   replicas. Wait for `cluster_state:ok` or force failover if the manager is
   configured for it (`CLUSTER FAILOVER TAKEOVER` on a healthy replica is the
   manual path).
2. All keys are hash-tagged single-slot (`{pool:<pid>}`, `{bud:<bid>}`), so
   `MasterForKey` resolves the new primary per slot — no client-side slot
   cache flush is required beyond reconnect.
3. Re-verify `DurabilityPin` on the promoted node for **each** affected slot
   before declaring recovery.

## Verification checklist

- [ ] `PING`/`ROLE` correct on new primary
- [ ] `WAIT`/`WAITAOF` succeeds (AOF fsync policy intact — `appendonly yes`)
- [ ] Control-plane mutation succeeds end-to-end
- [ ] Node-plane heartbeat accepted; no mass `409`/`401` storms
- [ ] Elapsed failover ≤ `failover_budget_ms`; log the actual number
- [ ] Post-incident: replica re-seeded, sentinel/cluster config drift checked

## Rollback

If the old primary recovers: **do not** auto-revert. Keep the promoted node
as primary, rebuild the old node as replica, and schedule the topology change
through normal change management. Split-brain is worse than a planned
failover.
