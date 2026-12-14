# Operational runbooks (A7.1 · M7 · Acceptatie & Chaos, SPEC-BUILD-EXEC-01)

Owner: Smart Workload Orchestrator project (Linear `P-1GR-36`). Wayfinder
research `1GR-122` ("Geen productimplementatie") is input only, not the owner
of this work.

Operator-ready procedures for the Smart Workload Orchestrator, per `AGENTS.md`
v2.4. All timing values are Class-C bootstrap data from
`configs/bootstrap/platform-policy.json`; all fencing semantics follow the
Lua contract in `AGENTS.md` §4. No secrets appear in these documents —
credential material is referenced by Class-B environment variable **name**
only.

## Index

| Runbook | Trigger | Severity |
| --- | --- | --- |
| [valkey-failover.md](valkey-failover.md) | Valkey primary loss / replica promotion (standalone or cluster) | SEV1 |
| [script-flush-recovery.md](script-flush-recovery.md) | `NOSCRIPT` after `SCRIPT FLUSH` / failover cache loss | SEV2 |
| [dlq-503-replay.md](dlq-503-replay.md) | Downstream webhook endpoint 503 ≥ 60 s → DLQ growth | SEV2 |
| [zombie-fence-takeover.md](zombie-fence-takeover.md) | Runner crash → lease expiry → `reconciling` → fence takeover | SEV2 |
| [error-to-insight.md](error-to-insight.md) | CI failure, alert or Sentry error → deduplicated GitHub issue | SEV2 |
| [operator-cli.md](operator-cli.md) | Operator CLI inspection and bootstrap validation smoke | Routine |
| [deployment-recovery.md](deployment-recovery.md) | Pre-canary deploymentcontract, artifact reproducibility, Valkey recovery and rollback drill | Routine |
| [tier0-break-glass.md](tier0-break-glass.md) | Control-plane outage requiring emergency bootstrap override | SEV0 |

## Severity & escalation matrix

| Level | Definition | Examples | First response | Escalation |
| --- | --- | --- | --- | --- |
| **SEV0** | Control plane cannot serve mutations; workloads cannot be dispatched or reconciled | `chef-server` down, bootstrap trust roots lost, split-brain fencing | Page on-call + tech lead immediately; open incident bridge | Tech lead → platform owner within 15 min |
| **SEV1** | Data-plane degradation with bounded blast radius | Valkey failover in progress, single pool offline, node plane unreachable | On-call engineer; declare incident if `failover_budget_ms` (15 000 ms) exceeded | On-call lead if not recovered in 30 min |
| **SEV2** | Recoverable degradation, no immediate workload loss | `NOSCRIPT` bursts, DLQ accumulation, single zombie attempt | Business-hours on-call; track in Linear | Squad lead if recurring |
| **Routine** | Planned operator check | CLI inspection or bootstrap validation | Run the documented checks and record failures | Escalate under the applicable severity if a check reveals degradation |

## Canonical timer reference (do not tune ad hoc)

| Setting | Value | Invariant |
| --- | --- | --- |
| `heartbeat_interval_ms` | 5000 | runner liveness cadence |
| `accept_ttl_ms` | 20000 | `>= failover_budget_ms + heartbeat_interval_ms` |
| `running_lease_ttl_ms` | 45000 | `>= failover_budget_ms + 3*heartbeat_interval_ms` |
| `reaper_interval_ms` | 5000 | expired-lease sweeper cadence |
| `failover_budget_ms` | 15000 | max acceptable store failover |
| `self_fence_margin_ms` | 5000 | monotone-clock self-fencing margin |
| `command_output_drain` | 5000 milliseconds | post-exit stdout/stderr drain bound |
| `node_jwt_max_ttl_sec` | 600 | max Plane-2 JWT lifetime |

## Tier-0 break-glass quick reference

Full procedure: [tier0-break-glass.md](tier0-break-glass.md).

1. Confirm scope: is `--planes=control,node,telemetry` required, or is a
   single-plane restart sufficient? Prefer the smallest plane set.
2. Snapshot current env (`env | grep '^CHEF_' | sort` — names only, never
   values into tickets/chat).
3. Apply the Class-B override in `.env`: `CHEF_BOOTSTRAP_OIDC_*`,
   `CHEF_AUTH_INTROSPECT_URL`, `CHEF_REDIS_*`, `CHEF_KEK_FILE`.
4. Restart `cmd/chef-server` with the agreed `--planes` flag.
5. Verify: health endpoint, one control-plane mutation, one node heartbeat,
   introspection fail-closed behaviour (`503` on mutation when introspect is
   down — by design).
6. Roll back by restoring the previous `.env` and restarting; re-verify.

**Never** commit `.env`, paste secret values, or disable fencing/introspection
as a "fix". Every break-glass action gets a Linear follow-up within 24 h.
