# CI-03 Deployment Contract & Pre-Canary Recovery Drill (`1GR-1501`)

**Status:** Pre-canary deployment contract & drill specification (baseline `main` @ `1d67a3e`, 2026-12-18)  
**Owning issue:** [`1GR-1501`](https://linear.app/1groeponline/issue/1GR-1501/orchestra-deploymentcontract-en-herstelrepetitie-voor-canary)  
**Blocks:** [`1GR-1201`](https://linear.app/1groeponline/issue/1GR-1201/ci-03-o5-secretless-status-canary) (CI-03-O5 Secretless Status canary) and Phase 1 of the `ci-runners` deprecation gate  
**Companion runbooks:** [`docs/runbooks/deployment-recovery.md`](../runbooks/deployment-recovery.md), [`docs/runbooks/valkey-failover.md`](../runbooks/valkey-failover.md), [`docs/runbooks/zombie-fence-takeover.md`](../runbooks/zombie-fence-takeover.md), [`docs/runbooks/script-flush-recovery.md`](../runbooks/script-flush-recovery.md), [`docs/acceptance/m7-chaos.md`](../acceptance/m7-chaos.md), [`docs/RELEASE.md`](../RELEASE.md)

> **Scope boundary:** This contract defines the production topology, ingress/auth/storage invariants, and pre-canary recovery drill pass/fail criteria required before `1GR-1201` (O5 canary) is authorized. Checking this document into `main` does **not** deploy binaries, mutate fleet hosts/DNS/secrets, or authorize live canary traffic.

---

## 1. Release Artifact & Reproducibility Contract

All five orchestrator binaries are distributed via immutable `v<MAJOR.MINOR.PATCH>[-<prerelease>]` GitHub Releases (`.github/workflows/release.yml`), built statically with `CGO_ENABLED=0` and `-trimpath` for `linux/amd64` and `linux/arm64`, plus the multi-arch `ghcr.io/groeponline/chef-relay:<version>` OCI image:

| Artifact | Entrypoint | Role | Smoke Check |
|---|---|---|---|
| `chef-server` | `cmd/chef-server` | Single binary serving `--planes=control,node,telemetry` | `env -u CHEF_LISTEN_ADDR chef-server --planes=control` (non-listening validation) |
| `chef-runner` | `cmd/chef-runner` | Headless workload runner (`--run-attempt`, `--run-next`, `--daemon`) | `chef-runner --version` |
| `chef-bridge` | `cmd/chef-bridge` | GitHub webhook ingress (`serve-webhook`) & canary/shadow dispatcher | `chef-bridge version` |
| `chef-relay` | `cmd/chef-relay` | Outbox-to-Valkey-Streams webhook delivery worker + OCI image | `chef-relay --version` |
| `chef-cli` | `cmd/chef-cli` | Operator CLI (`validate-bootstrap`, lifecycle, operability) | `chef-cli version` |

**Reproducibility gate:** Before promoting any release candidate to a live drill host, run `tools/check-release-reproducibility.sh <semver-without-leading-v>` on a clean checkout. Both independent builds must produce byte-identical `SHA256SUMS` across `linux/amd64` and `linux/arm64`.

---

## 2. Production Topology & Runtime Configuration Contract

### 2.1 `chef-server` (`--planes=control,node,telemetry`)

- **CLI / Environment:**
  - `--planes=control,node,telemetry` (mounts `/v1/control/`, `/v1/node/`, `/v1/telemetry/`; unselected planes have no routes, and unavailable plane modules fail closed with RFC 9457 `503 application/problem+json`).
  - `--listen` / `CHEF_LISTEN_ADDR` (exposes `GET /healthz`, `GET /readyz`, `GET /metrics`, plus mounted plane routes).
  - `--config-dir` / `CHEF_BOOTSTRAP_CONFIG_DIR` (Class-C bootstrap dir `configs/bootstrap/` containing `platform-policy.json`, `pool.json`, `system.json`, `execution-profile.json`, `adapter-type.json`, `rule.json`).
  - `--bootstrap-write` / `CHEF_BOOTSTRAP_WRITE` (only initializes when no `ConfigRevision` exists).
  - `--control-config` / `CHEF_CONTROL_CONFIG` (`configs/control-plane.json`), `--schema-dir` / `CHEF_SCHEMA_DIR`, `--log-level` / `CHEF_LOG_LEVEL`.
  - HTTP server timeouts (`CHEF_HTTP_READ_HEADER_TIMEOUT_MS`, `CHEF_HTTP_READ_TIMEOUT_MS`, `CHEF_HTTP_WRITE_TIMEOUT_MS`, `CHEF_HTTP_IDLE_TIMEOUT_MS`, `CHEF_HTTP_SHUTDOWN_TIMEOUT_MS`).
  - Optional isolated profiler listener: `CHEF_PPROF_LISTEN_ADDR` (kept off the public API listener; empty disables profiling).
  - Optional telemetry/error sinks: `OTEL_EXPORTER_OTLP_ENDPOINT` (requires positive `CHEF_OTLP_EXPORT_TIMEOUT_MS`), `SENTRY_DSN` (requires positive `CHEF_SENTRY_HTTP_TIMEOUT_MS` and `CHEF_SENTRY_FLUSH_TIMEOUT_MS`).
- **Offline Contract & Lease Timing Invariants (`configs/bootstrap/platform-policy.json`):**
  - `heartbeat_interval_ms = 5000`, `failover_budget_ms = 15000`, `reaper_interval_ms = 5000`, `self_fence_margin_ms = 5000`, `node_jwt_max_ttl_sec = 600`.
  - Enforced fail-closed at startup (`cmd/chef-server/config.go`):
    - `accept_ttl_ms (20000) >= failover_budget_ms + heartbeat_interval_ms (20000)`
    - `running_lease_ttl_ms (45000) >= 3 * heartbeat_interval_ms + failover_budget_ms (30000)`
  - Overridable only via explicit positive `CHEF_HEARTBEAT_INTERVAL_MS`, `CHEF_ACCEPT_TTL_MS`, `CHEF_RUNNING_LEASE_TTL_MS`, `CHEF_REAPER_INTERVAL_MS`, `CHEF_FAILOVER_BUDGET_MS`, `CHEF_SELF_FENCE_MARGIN_MS`, `CHEF_NODE_JWT_MAX_TTL_SEC`. Do **not** relax `failover_budget_ms` for drills.
- **Auth & RFC 7662 Token Introspection (`1GR-2098`):**
  - Control, telemetry, and node planes require `CHEF_BOOTSTRAP_OIDC_ISSUER` and `CHEF_BOOTSTRAP_OIDC_JWKS_URL` (bounded by `configs/control-plane.json` `auth.jwks_*`). The primary OAuth audience in `configs/control-plane.json` (`auth.audience`) is the canonical RFC 8707 HTTPS resource URI (`https://orchestra.chefgroep.online` in production; `https://orchestra-dev.chefgroep.online` in development). During rolling upgrades, `auth.compatibility_audiences` (default `["chefgroep-orchestrator"]`) permits legacy tokens alongside the canonical HTTPS URI without accepting wildcards or skipping audience validation. The node plane validates short-lived node JWTs (`node_jwt_max_ttl_sec = 600`) locally via JWKS and does **not** perform RFC 7662 introspection.
  - Optional active RFC 7662 introspection on the **control and telemetry planes** via `CHEF_AUTH_INTROSPECT_URL` authenticated with `CHEF_AUTH_INTROSPECT_CLIENT_ID`, `CHEF_AUTH_INTROSPECT_AUTH_METHOD`, and `CHEF_AUTH_INTROSPECT_CLIENT_SECRET_FILE` (recommended for production file-based rotation) or `CHEF_AUTH_INTROSPECT_CLIENT_SECRET`. Note that `CHEF_AUTH_INTROSPECT_CLIENT_SECRET` takes precedence over `CHEF_AUTH_INTROSPECT_CLIENT_SECRET_FILE` when both are set (`cmd/chef-server/control_plane.go`), so production systemd/supervisor units MUST ensure `CHEF_AUTH_INTROSPECT_CLIENT_SECRET` is unset whenever using `*_FILE`.
- **Encrypted Redis Revocation Ledger (`1GR-2052`):**
  - When `CHEF_GITHUB_API_BASE_URL` is configured on the node plane (`cmd/chef-server/node_ports.go`), `GitHubAppBroker` persists minted attempt credential handles in Valkey (`redisstore.NewCredentialHandleStore(pin, writePin)`) so restarts and multi-replica failovers never orphan active installation tokens.
  - **Mandatory startup key:** `CHEF_GITHUB_API_BASE_URL` fails closed unless an encryption key is provided via `CHEF_CREDENTIAL_LEDGER_KEY_REF` (`<provider>:<uri>`, e.g., Vault `SecretRef` via `CHEF_VAULT_ADDR` + `CHEF_VAULT_TOKEN_FILE` / `CHEF_VAULT_TOKEN`), `CHEF_CREDENTIAL_LEDGER_KEY_FILE` (optionally rooted under `CHEF_SECRET_FILE_ROOT`), or `CHEF_CREDENTIAL_LEDGER_KEY`. Startup runs `broker.ValidateHandleKey(...)` before serving traffic.

### 2.2 `chef-runner` (Headless Workload Execution)

- **Modes:** One-shot (`--run-attempt`, `--run-next`) or continuous daemon (`--daemon`), plus `--validate-timers` preflight.
- **Shared OAuth `TokenSource` (`1GR-2098`, `internal/auth/tokensource_env.go`):**
  - Machine-to-machine auth across `chef-runner`, `chef-bridge`, and `chef-cli` uses automatic token refresh when `--oauth-token-url` / `CHEF_AUTH_TOKEN_URL` is configured:
    - `--oauth-client-id` / `CHEF_AUTH_CLIENT_ID`
    - `--oauth-auth-method` / `CHEF_AUTH_METHOD` (`private_key_jwt` preferred for production; `client_credentials` supported)
    - `--oauth-private-key-file` / `CHEF_AUTH_PRIVATE_KEY_FILE` + optional `--oauth-private-key-id` / `CHEF_AUTH_PRIVATE_KEY_ID` (for `private_key_jwt`)
    - `--oauth-client-secret-file` / `CHEF_AUTH_CLIENT_SECRET_FILE` (for `client_credentials`)
    - `--oauth-resource` / `CHEF_AUTH_RESOURCE` (RFC 8707 canonical HTTPS Orchestra resource URI: `https://orchestra.chefgroep.online` in production, `https://orchestra-dev.chefgroep.online` in development) and `--oauth-scope` / `CHEF_AUTH_SCOPE` (`control:read`, `control:write`, `control:approve`, `control:lease:deploy`, `control:lease:worker`)
  - Legacy static bearer fallback (`CHEF_AUTH_TOKEN` / static token file) is only active when `CHEF_AUTH_TOKEN_URL` is unset.
- **Lease & Self-Fence Invariant:** Runner enforces `self_fence_margin_ms` (5 000 ms) and `output_drain_timeout_ms` (5 000 ms) so partitioned runners self-fence (exit `125`) before the control/node reaper reassigns a higher fence generation.

### 2.3 `chef-relay` (Two-Phase Graceful Drain `#181`)

- **CLI / Environment:** `--config` / `CHEF_RELAY_CONFIG` (`configs/relay.json`), `--listen` / `CHEF_LISTEN_ADDR` (`/healthz`, `/readyz`, `/metrics`), `--consumer` / `CHEF_RELAY_CONSUMER` (unique per replica), `--log-level` / `CHEF_LOG_LEVEL`, `CHEF_SECRET_FILE_ROOT`, and `CHEF_REDIS_*`.
- **Two-phase shutdown contract (`cmd/chef-relay/main.go`, PR `#181`):**
  1. **Phase 1 (Worker drain):** On `SIGTERM`/`SIGINT`, `chef-relay` cancels `runCtx` to stop claiming new Valkey Stream entries and waits up to `worker_shutdown_timeout_ms + 1s` (`10000 ms + 1s = 11s` default in `configs/relay.json`) for in-flight webhook deliveries and `XACK` writes to complete.
  2. **Phase 2 (HTTP drain):** Only after the worker finishes (or hits its bounded deadline) does `chef-relay` call `srv.Shutdown(drainCtx)` with `http_shutdown_timeout_ms` (`5000 ms` default), keeping `/healthz`, `/readyz`, and `/metrics` observable throughout worker drain.
- **Supervisor stop timeout:** Systemd/container orchestrators MUST derive `TimeoutStopSec` from the deployed `configs/relay.json` so that `TimeoutStopSec > worker_shutdown_timeout_ms + 1s + http_shutdown_timeout_ms` (e.g., `>= 20s` for the checked-in defaults of `10000 ms + 1s + 5000 ms = 16s`, scaled upward whenever either timeout is increased) so `SIGKILL` never truncates Phase 1 ACKs.

### 2.4 `chef-bridge` (GitHub Canary & Shadow Bridge)

- **Webhook ingress (`chef-bridge serve-webhook`):**
  - Required flags (`cmd/chef-bridge/ingress.go`): `--listen`, `--path` (exact path, e.g., `/github/workflow_job`), `--policy` (`configs/canary/chefgroep-status.json`), `--webhook-secret-file`, `--endpoint` (or `CHEF_CONTROL_ENDPOINT`), plus explicit positive `--read-timeout`, `--write-timeout`, `--idle-timeout`, `--control-timeout`, and `--shutdown-timeout`.
  - Direct-trigger mode (`--direct-trigger`) additionally requires `--github-api-url`, `--github-token-file`, `--route-inventory`, and `--classifier-command`.
- **Canary selector scope (`configs/canary/chefgroep-status.json`):**
  - Checked-in default is `dispatch_mode: "shadow"`, `canary_percent: 10`, scoped strictly to `GroepOnline/chefgroep-status`, label `chefgroep-ci-oci`, workflow `ChefStatus CI`, jobs `test-build` and `migration-postgres-18`.
  - Missing `workflow_job.workflow_name` or `workflow_job.name` fails closed as `job_identity_missing`; a shared runner label alone cannot admit sibling jobs.

### 2.5 Valkey Cluster, Durability & ACL Contract

- **Engine version:** Valkey `9.0` (minimum) / `9.1` (target). Redis `8.0` is **excluded** (EOL 2026-12-01).
- **Connection & TLS:** Choose exactly one of `CHEF_REDIS_ADDR` (standalone) or `CHEF_REDIS_CLUSTER_ADDRS` (cluster; mutually exclusive). Optional `CHEF_REDIS_CLUSTER_ADDR_MAP` translates announced-to-dial addresses while preserving announced TLS SNI. Set `CHEF_REDIS_TLS_ENABLED=true` (enforces `tls.VersionTLS13` minimum) and `CHEF_REDIS_READINESS_TIMEOUT_MS` in production.
- **Durability posture:** `appendonly yes`, `appendfsync always`, and `DurabilityPin` (`MasterForKey` → `master.Conn()` → Lua + `WAITAOF`). In HA cluster deployments, override `waitaof.replicas` from `0` (dev/standalone default in `configs/control-plane.json` and `configs/relay.json`) to `>= 1` so acknowledged writes survive single-primary loss. Keeping `WAITAOF` with `replicas >= 1` succeeding immediately after a single-primary kill requires `>= 2` replicas per primary (e.g., 3 primaries × 2 replicas = 9 nodes); with only 1 replica per primary (6 nodes), the promoted primary has `0` remaining replicas and `WAITAOF` with `replicas >= 1` fails closed during the degraded recovery window until a replacement replica is attached.
- **Least-privilege ACL roles (`configs/valkey-acl.json`, schema v2) & plane credential mapping:**
  - `acl_control`: RW on `{cfg}:*`, `{tenant:*`, `{pool:*`, `{bud:*`, `{ev:*` (including `set`, `getdel`, `evalsha`, `script|load`, `waitaof`).
  - `acl_exec`: R on `{cfg}:*`, RW on `{pool:*` (core pool-slot execution + `waitaof`). **Important:** `acl_exec` does **not** grant `{tenant:*` keys or `SET`/`GETDEL`, so it **cannot** by itself serve a full `--planes=node` `chef-server` instance (which issues/consumes WebSocket tickets under `{tenant:node-ws}:ws-ticket:*` via `SET`/`GETDEL`, writes node idempotency keys under `{tenant:node}:idem:*`, persists encrypted revocation handles under `{tenant:cred}:handles:*`, and publishes outbox events under `{ev:*`).
  - `acl_telemetry`: R on `{cfg}:*`, `{pool:*`, `{bud:*`, `{log:*`, RW on `{ev:*`, `{dlq:*` plus scoped selectors for `{tenant:*}:ws-ticket:*` (`+set`, `+getdel`), `{tenant:*}:idem:*`, `{tenant:ctl-event}:*`, and R on secret-ref/webhook-destination metadata.
  - `acl_relay`: R on `{tenant:ctl-webhook-destination}:*` and `{tenant:ctl-secret-ref}:*`, RW on `{bud:*`, `{ev:*`, `{dlq:*` (Valkey Streams consumer group + `waitaof`).
  - `acl_auth_sync`: RW exclusively on `{auth}:jwks:*`.
  - **Shared client per `chef-server` process:** `cmd/chef-server` opens a single Valkey client (`CHEF_REDIS_ACL_USER`, `CHEF_REDIS_ACL_PASSWORD`) shared across all selected `--planes=...`. For a combined `--planes=control,node,telemetry` process, provision an ACL user with the union of required plane grants (`acl_control` covers control + node keyspaces/commands including `{tenant:node-ws}:ws-ticket:*` `SET`/`GETDEL`, and co-hosted telemetry additionally requires `{log:*`, `{dlq:*`, and stream/DLQ commands from `acl_telemetry`); alternatively, split planes into separate `chef-server` processes with plane-complete credentials (adding the required node-plane selectors before using `acl_exec` for `--planes=node`).
  - Credentials are injected strictly via Class-B environment (`CHEF_REDIS_ACL_USER`, `CHEF_REDIS_ACL_PASSWORD`), never in Class-C JSON.

---

## 3. TLS & Webhook Ingress Contract

1. **TLS termination:** `chef-server`, `chef-relay`, and `chef-bridge serve-webhook` bind plain TCP listeners (`--listen`) behind a TLS-terminating reverse proxy/ingress (TLS 1.3 preferred, TLS 1.2 minimum) on private/Tailscale or edge networks. `CHEF_REDIS_TLS_ENABLED=true` enforces TLS 1.3 directly on the Valkey transport.
2. **Webhook authentication & fail-closed status:** `chef-bridge serve-webhook` verifies GitHub HMAC-SHA256 signatures using `--webhook-secret-file`. Missing, malformed, or mismatched signatures fail closed before policy evaluation, and responses intentionally omit upstream internal details (`webhookIngressResponse`).
3. **Bounded exposure:**
   - Never expose `CHEF_PPROF_LISTEN_ADDR` or `/metrics` to the public internet.
   - `configs/control-plane.json` `waf` middleware (`internal/httpapi/control/waf.go`) applies strictly to **control-plane routes** (`/v1/control/`), enforcing `max_body_bytes: 104857600`, `rate_limit_requests: 600` per `60000 ms`, and `max_entries: 10000`.
   - `chef-bridge serve-webhook` enforces a 25 MiB pre-authentication body cap (`internal/github.MaxWebhookBodyBytes = 25 << 20`) and explicit HTTP timeouts (`--read-timeout` for `ReadHeaderTimeout`/`ReadTimeout`, `WriteTimeout = --read-timeout + --control-timeout + --write-timeout`, and `--idle-timeout`), and has **no built-in rate limiter** — the front-door reverse proxy/edge ingress MUST enforce rate limiting on the webhook route.
   - All Class-C bootstrap configs (`configs/bootstrap/`) MUST pass `chef-cli validate-bootstrap --schemas schemas configs/bootstrap` with zero literal secrets (Vault `SecretRef` URIs `vault://chefgroep/<host>/<workload>/<name>` only).

---

## 4. Pre-Canary Rollback & Recovery Drill Procedure

Execute every phase below against the exact release candidate SHA and record the full transcript in the drill receipt.

### Phase A — Preflight & Reproducibility Gate

```sh
git rev-parse HEAD
git status --porcelain
chef-cli validate-bootstrap --schemas schemas configs/bootstrap
tools/check-release-reproducibility.sh <semver-without-leading-v>
```

- **Pass:** Clean tree (`git status --porcelain` empty), `validate-bootstrap` exits `0` with zero secret-scan findings, and `check-release-reproducibility.sh` exits `0` with byte-identical `SHA256SUMS` for `linux/amd64` and `linux/arm64`.
- **Fail:** Any dirty file, schema/timing violation, literal credential match, or checksum mismatch → **NO-GO**.

### Phase B — Valkey Failover, Restart & Script-Flush Drill

1. **Automated integration baseline (required on exact candidate SHA):**
   ```sh
   go test -race -tags=integration -count=1 ./tests/integration \
     -run 'TestM7(ValkeyReplicaTakeover|ClusterScriptFlushAndZombieFence)$' -v
   go test -race -tags=integration -count=1 ./tests/integration/node \
     -run 'TestM7ValkeyRestartRecovery$' -v
   ```
2. **Live staging/pre-prod Valkey drill (required before `1GR-1501` closes):**
   - Confirm `appendonly yes`, `appendfsync always`, and `waitaof.replicas >= 1` on the target Valkey cluster.
   - **Replica topology requirement:**
     - **Zero-degradation HA (`>= 2` replicas per primary, e.g., 9-node cluster — recommended for production):** Trigger a controlled primary kill / `CLUSTER FAILOVER TAKEOVER` while an active lease and credential handle exist. At least 1 healthy replica remains attached to the promoted primary, so measure elapsed time from fault injection until `PING`/`ROLE`, `/readyz` (`200`), and the first `DurabilityPin` write + `WAITAOF` (`replicas >= 1`) succeed on the promoted primary.
     - **Single-replica-per-primary staging (1 replica per primary, e.g., 6-node cluster matching `tests/integration/testdata/m7_valkey_failover.sh`):** After killing the primary, the promoted primary has `0` remaining replicas, so `WAITAOF` with `replicas >= 1` will fail closed by design during the degraded recovery window until a replacement replica is attached. Verify pre-failover `WAITAOF` (`1, 1`) durability and post-failover local AOF promotion/readability within `failover_budget_ms`, then rebuild/attach the old primary as a replica and confirm `DurabilityPin` write + `WAITAOF` (`replicas >= 1`) succeeds once replica sync (`master_link_status:up`) is restored.
   - Verify the old primary is rebuilt as a replica (never auto-reverted).

- **Pass:**
  - All three `TestM7*` tests pass with `-race` and zero skipped subtests.
  - Live failover completes within `failover_budget_ms` (`<= 15000 ms`, exact measured ms logged), with `WAITAOF` (`replicas >= 1`) succeeding immediately on `>= 2`-replica-per-primary clusters or immediately upon replacement replica re-attachment on single-replica clusters.
  - Zero split-brain leases, zero zombie completions (stale fence rejected), and encrypted credential handles (`1GR-2052`) remain readable/revocable after failover.
- **Fail:** Elapsed failover `> 15000 ms`, `WAITAOF` not enforced per topology contract, lost AOF write, zombie renewal/completion accepted, or unreadable revocation handle → **NO-GO**.

### Phase C — `chef-relay` Two-Phase Drain & OAuth `TokenSource` Refresh Drill

1. Send `SIGTERM` to a running `chef-relay` replica with in-flight webhook deliveries and confirm Phase 1 completes deliveries/ACKs inside `worker_shutdown_timeout_ms + 1s` (`11s` default) while `/metrics` remains reachable before Phase 2 HTTP shutdown (`5s` default).
2. Verify `chef-runner` and `chef-bridge` authenticate to `chef-server` via `CHEF_AUTH_TOKEN_URL` (`private_key_jwt` or `client_credentials`) and transparently refresh expiring tokens without `401` bursts; on the **control and telemetry planes** (which use `CHEF_AUTH_INTROSPECT_URL`), verify RFC 7662 introspection rejects revoked tokens fail-closed (the node plane validates short-lived node JWTs locally via JWKS rather than introspecting).

- **Pass:** Zero dropped/un-ACKed stream entries across `SIGTERM`; zero auth `401` errors during token refresh; revoked tokens rejected.
- **Fail:** `SIGKILL` truncation, stuck consumer PEL entries requiring manual cleanup, or failed token refresh → **NO-GO**.

### Phase D — Canary Rollback to Shadow Drill (`<= 15s` Budget)

1. **Automated bridge rollback verification:**
   ```sh
   go test -race -count=1 ./cmd/chef-bridge \
     -run 'Test(DispatchRollbackToShadowWithinFailoverBudget|CheckedInChefStatusCanaryPolicy)$' -v
   ```
2. **Live pre-canary policy flip & rollback timing:**
   - Verify checked-in `configs/canary/chefgroep-status.json` selects only `ChefStatus CI` (`test-build`, `migration-postgres-18`) and fails closed (`job_identity_missing`) on missing workflow/job identity.
   - Flip policy from dry-run/canary mode back to `dispatch_mode: "shadow"` via the target deployment mechanism and measure end-to-end fleet propagation time.

- **Pass:**
  - Automated tests pass with `-race`.
  - Repeated delivery after rollback produces **zero** duplicate dispatches, reports `dispatch_reason=shadow_mode`, requires zero manual state repair, and completes within `failover_budget_ms` (`<= 15000 ms`).
- **Fail:** Duplicate dispatch, sibling job admitted on shared label, manual Valkey repair required, or fleet rollback `> 15000 ms` → **NO-GO**.

---

## 5. Pre-Canary Sign-Off Checklist (Gate to `1GR-1201`)

All items must be verified and attached to `1GR-1501` before moving `1GR-1501` to `Done` and unblocking [`1GR-1201`](https://linear.app/1groeponline/issue/1GR-1201/ci-03-o5-secretless-status-canary) (O5 canary):

- [x] **Contract & Runbook in `main`:** Deployment contract (`docs/ci03/deployment-contract-and-recovery-drill.md`) and technical drill runbook (`docs/runbooks/deployment-recovery.md`) aligned with `main` (`1d67a3e`: `chef-relay` two-phase drain `#181`, encrypted revocation ledger `1GR-2052`, OAuth `TokenSource` & RFC 7662 introspection `1GR-2098`).
- [x] **Local/CI Artifact & Harness Baseline:** PR `#125` (`ac17f07e`) proved `CGO_ENABLED=0` reproducible `linux/amd64` + `linux/arm64` builds, `validate-bootstrap` secretless checks, `TestM7ValkeyReplicaTakeover`, `TestM7ClusterScriptFlushAndZombieFence`, `TestM7ValkeyRestartRecovery`, and `TestDispatchRollbackToShadowWithinFailoverBudget` at loopback/testcontainer level.
- [ ] **Exact Release Candidate Tag & Checksums:** Immutable `v*` tag cut on green `main` (`>= 1d67a3e`) with byte-identical `SHA256SUMS` recorded.
- [ ] **Live Target Host & Vault Wiring:** Production/staging host inventory, systemd/supervisor units (`TimeoutStopSec > worker_shutdown_timeout_ms + 1s + http_shutdown_timeout_ms` for `chef-relay`; `CHEF_AUTH_INTROSPECT_CLIENT_SECRET` unset when using `*_FILE`), Valkey `9.0`/`9.1` cluster with `appendonly yes` / `appendfsync always` / `waitaof.replicas >= 1` (`>= 2` replicas per primary for zero-degradation post-failover `WAITAOF`), plane-complete Valkey ACL users per §2.5, and Vault `SecretRef` (`1GR-1318`) + `CHEF_CREDENTIAL_LEDGER_KEY_REF` (`1GR-2052`) provisioned.
- [ ] **Live Recovery & Rollback Drill Executed:** Measured Valkey primary failover (`<= 15000 ms`), `chef-relay` two-phase drain, OAuth `TokenSource` refresh, and live fleet rollback to `shadow` (`<= 15000 ms`) with exact timestamps, SHA, and zero manual state repair.
- [ ] **Verification Receipt Published:** Complete drill receipt linked in Linear `1GR-1501`, `P-1GR-36`, and uploaded to R2 bucket `chefgroep-verification-proof` (a missing checksum, missing exact SHA, skipped test, dirty tree, or unmeasured rollback duration renders the receipt `INCOMPLETE`).
- [ ] **Explicit Human GO for `1GR-1201` (O5) & `ci-runners` Phase 1:** Human sign-off recorded after `1GR-1501` is `Done` and `1GR-1200` (O4) shadow parity with `live_branch_protection` is verified.
