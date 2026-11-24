# Runbook: Tier-0 break-glass for `cmd/chef-server`

**Severity:** SEV0 · **Owner:** tech lead + platform owner · **Trigger:** control plane cannot serve mutations and normal recovery paths are exhausted.

## Scope

Emergency procedure for restarting `cmd/chef-server` — the single binary
hosting `--planes=control,node,telemetry` — under a **Class-B bootstrap
override** when the normal configuration path is broken (lost OIDC trust
roots, unreachable introspection endpoint, rotated KEK, corrupt Redis ACL
config). This is break-glass: every step is logged, time-boxed, and followed
by a mandatory post-incident review.

## Preconditions

- [ ] SEV0 declared; incident bridge open; second engineer on the call.
- [ ] Access to the deployment host and the secret store (names only —
      never paste values into chat, tickets, or shell history).
- [ ] A known-good previous `.env` snapshot or the secret-store versions
      pinned in change management.

## Procedure

### 1. Snapshot and freeze

```sh
systemctl stop chef-server.service   # or the deployed unit
cp /etc/chef-server/.env /etc/chef-server/.env.pre-breakglass.$(date +%s)
env | grep '^CHEF_' | sort           # names only for the incident log
```

### 2. Apply the Class-B override

Edit `.env` (Class-B trust roots live only here or in read-only secret
files — `AGENTS.md` §3):

| Variable | Purpose |
| --- | --- |
| `CHEF_BOOTSTRAP_OIDC_ISSUER` / `CHEF_BOOTSTRAP_OIDC_JWKS_URL` | Plane-1/3 token trust roots |
| `CHEF_AUTH_INTROSPECT_URL` | Generic introspection for planes 1 & 3 (fail-closed `503` for mutations when unreachable — by design, do not "fix" by disabling) |
| `CHEF_REDIS_*` | Store endpoint/credentials (see [valkey-failover.md](valkey-failover.md) if the store itself is the problem) |
| `CHEF_KEK_FILE` | Key-encryption key for sealed secrets |

Rules: rotate only what is broken; prefer the previous known-good values
over freshly generated ones unless the old material is compromised.

### 3. Restart with explicit planes

```sh
chef-server --planes=control,node,telemetry
```

Start with the **minimal** plane set that restores service if unsure:
`--planes=control` first, verify, then add `node` and `telemetry`. Plane
selection is a deploy-time flag, not a code change.

### 4. Verify before opening traffic

- [ ] Process up; `/healthz` (or equivalent) returns success.
- [ ] One control-plane mutation succeeds (create/read an entity).
- [ ] One node-plane heartbeat accepted (`POST /v1/node/{sysId}/heartbeat`
      → `202`).
- [ ] Introspection path: with `CHEF_AUTH_INTROSPECT_URL` unreachable,
      mutations return `503` (fail-closed) — confirm this is the observed
      behaviour, not a silent bypass.
- [ ] Plane-2 JWT checks still enforce `jwt.sub == sysId` and
      `node_jwt_max_ttl_sec = 600` — run `tests/conformance` against the
      live target if time permits.

### 5. Rollback

If verification fails: restore `.env.pre-breakglass.*`, restart, re-verify.
A failed break-glass attempt must end in a **known state**, not a third
configuration. Document which step failed.

## Post-incident (mandatory, ≤ 24 h)

- Linear follow-up on the incident issue: root cause, exact env names
  changed (never values), verification evidence, rollback decision.
- Rotate any credential that was exposed during the procedure.
- Re-run `go test -race ./tests/conformance/...` and the relevant runbook
  verification checklists; attach outputs.
- Review whether the break-glass path itself needs a runbook update.

## What this runbook is NOT

- Not a licence to disable fencing, introspection, or `DurabilityPin`.
- Not a substitute for the valkey/script-flush/DLQ/zombie runbooks — check
  those first; most SEV0s are a store or trust-root problem with a
  documented recovery.
