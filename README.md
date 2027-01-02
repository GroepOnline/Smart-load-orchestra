# Smart-load-orchestra

ChefGroep Smart Workload Orchestrator — a headless, 100% API-first, zero-hardcode
orchestrator for **ephemeral workloads** (CI, build, test, controlled CD). This is
Layer 1 of the ChefGroep platform, governed by `AGENTS.md` (SPEC-BUILD-EXEC-01
v2.4; v2.4 wins on any conflict with older spec text).

![Smart-load-orchestra Architecture](docs/diagrams/smart-load-orchestra-architecture.svg)

Binaries:

| Binary | Role |
| --- | --- |
| `cmd/chef-server` | Server binary; validates `--planes=control,node,telemetry`, serves `/healthz` and `/readyz` on `--listen` (with opt-in `CHEF_METRICS_LISTEN_ADDR` `/metrics` and pprof admin listeners) and wired Plane 1 (`/v1/control/*`) handlers; M4 runtime, telemetry, recovery evidence (`#93`, `#105`) and atomic live dispatch placement (`#106`) are wired; unconfigured planes remain fail-closed `503` |
| `cmd/chef-runner` | Job runner; supports host enrollment (`--enroll`), continuous daemon (`--daemon`), one-shot execution (`--run-next`, `--run-attempt`), and host/policy probes (`--check-psi`, `--validate-timers`) with M4 runtime, telemetry, and atomic dispatch placement wired via `#93`/`#106` |
| `cmd/chef-bridge` | Bridge adapter with dry-run/canary inspection, explicit `dispatch-admission` and HMAC-verified `serve-webhook` ingress; the control plane remains the authoritative dispatcher |
| `cmd/chef-relay` | Headless webhook relay worker; bridges sharded Valkey outbox events (`{ev:<shard>}`) into Valkey Streams (`{ev:<shard>}:stream`) consumer groups, delivers Standard Webhooks v1 signed payloads, isolates retryable failures in per-subscription DLQs (`{dlq:<subId>}`), and serves only `/healthz`, `/readyz`, and `/metrics`. Flags/env: `--config` (`CHEF_RELAY_CONFIG`, default `configs/relay.json`), `--listen` (`CHEF_LISTEN_ADDR`; empty validates config and exits), `--consumer` (`CHEF_RELAY_CONSUMER`), `--log-level` (`CHEF_LOG_LEVEL`); Valkey/secret env: `CHEF_REDIS_ADDR` or `CHEF_REDIS_CLUSTER_ADDRS`, `CHEF_REDIS_TLS_ENABLED`, `CHEF_REDIS_ACL_USER`, `CHEF_REDIS_ACL_PASSWORD`, `CHEF_REDIS_READINESS_TIMEOUT_MS`, `CHEF_SECRET_FILE_ROOT` |
| `cmd/chef-cli` | Headless operator CLI with `version`, `login`, `logout`, `auth`, `whoami`, `apply`, `validate`, `validate-bootstrap`, `migrate-config`, `import-ci-runners`, `insight`, `register-toolchains`, `health`, `ready`, `job`, `attempt`, `system`, `enrollment`, `approval`, `logs`, `overview`, `events`, `artifacts`, `dlq`, `export-config`, `import-config`, `mcp` and `meta` commands; `insight` aggregates CI failures, Alertmanager alerts, Sentry issues and structured error logs into deduplicated GitHub issues (`docs/runbooks/error-to-insight.md`) |

Primary store is Valkey 9.x (Redis 7.2+/8.2+ compatible; Redis 8.0 is avoided —
EOL 1 Dec 2026). All policy, thresholds, timers and limits live as data (Class C);
protocol constants carry `source:`/`checked:` citations (Class A); only the trust
roots in `.env.example` are process-start configuration (Class B).

## Prerequisites

- Go 1.27.x (see `go.mod` for the version pin)
- GCC / CGO toolchain — `go test -race` and `golangci-lint` run with
  `CGO_ENABLED=1` (and `go tool revive` inherits default CGO); only release
  builds use `CGO_ENABLED=0`
- GNU Make and curl (the Makefile downloads a checksum-verified golangci-lint
  into `.bin/`)
- Tooling linters on `PATH`: `shellcheck` (`0.11.0`) and `actionlint`
  (`1.7.12`), alongside the Go-native `slo-tool` (`tools/cmd/slo-tool`).
  Required by `tools/check-tooling-hygiene.sh` during `make verify-lint` and
  `make verify-hygiene` (pinned versions and SHA-256 checksums live in
  `.github/actions/install-tooling-linters/action.yml`). On Linux (`x86_64` or
  `aarch64`), install `shellcheck` and `actionlint` into `$HOME/.local/bin` and
  ensure it is on `PATH`:

  ```bash
  BIN_DIR="${HOME}/.local/bin"
  mkdir -p "$BIN_DIR"
  arch="$(uname -m)"
  case "$arch" in
    x86_64|amd64)   al_arch=amd64; sc_arch=x86_64  ;;
    aarch64|arm64)  al_arch=arm64; sc_arch=aarch64 ;;
    *) echo "unsupported arch: $arch" >&2; exit 1 ;;
  esac
  tmp="$(mktemp -d)" && trap 'rm -rf "$tmp"' EXIT
  curl -fsSL "https://github.com/rhysd/actionlint/releases/download/v1.7.12/actionlint_1.7.12_linux_${al_arch}.tar.gz" \
    | tar -xz -C "$tmp" actionlint && install -m 0755 "$tmp/actionlint" "$BIN_DIR/actionlint"
  curl -fsSL "https://github.com/koalaman/shellcheck/releases/download/v0.11.0/shellcheck-v0.11.0.linux.${sc_arch}.tar.xz" \
    | tar -xJ -C "$tmp" "shellcheck-v0.11.0/shellcheck" && install -m 0755 "$tmp/shellcheck-v0.11.0/shellcheck" "$BIN_DIR/shellcheck"
  export PATH="$BIN_DIR:$PATH"
  ```
- Docker or Podman with Compose v2 — needed for the local Valkey service and for
  the testcontainers-based `verify-cluster` suite
- Optional: VS Code / devcontainer or DevPod flow via `.devcontainer/` (Go
  toolchain + docker-in-docker + gitleaks; runs `make hooks-install`
  automatically via `postCreateCommand`); `.devpodignore` keeps remote
  workspace upload small and secret-free

## Quick start

```bash
git clone git@github.com:GroepOnline/Smart-load-orchestra.git
cd Smart-load-orchestra
make hooks-install            # activate .githooks/pre-commit and pre-push
cp .env.example .env          # Class B trust roots; safe defaults, zero secrets
docker compose up -d valkey   # Valkey 9.1 on 127.0.0.1:6379 with AOF persistence
CGO_ENABLED=0 go build ./cmd/...
make verify                   # all five gates must exit 0
```

On first boot against an empty Valkey store, pass `--bootstrap-write` (or set
`CHEF_BOOTSTRAP_WRITE=true`) so `chef-server` idempotently seeds the entities
from `CHEF_BOOTSTRAP_CONFIG_DIR` (default `configs/bootstrap`) and initializes
`ConfigRevision` `rev-1`. Leave it `false` for normal restarts and existing
clusters.

After bootstrapping, run the unified onboarding wizard to verify cluster
defaults, submit a first smoke-test job, and register a GitHub repository with
ready-to-run `chef-bridge` Class-C config:

```bash
./chef-cli onboard first-job --dry-run
./chef-cli onboard github-ci --repo owner/repo --labels self-hosted,linux --output-dir ./onboard-out
./chef-bridge serve-webhook --config ./onboard-out/bridge-webhook.json
```

See [`docs/FIRST-WORKLOAD-QUICKSTART.md`](docs/FIRST-WORKLOAD-QUICKSTART.md) for the
complete walkthrough covering `chef-cli onboard`, `job create --resolve-defaults` /
`--use-defaults`, `job template`, `import-ci-runners --apply`, `chef-bridge init`,
and `chef-bridge serve-webhook --config`.

## Verification — `make verify`

Run `tools/verify-candidate.sh` from a clean commit before publishing a PR.
It runs `make build` and `make verify` with the repository defaults and prints
a local directory containing logs, a receipt and the final exit status.
A changed HEAD or dirty checkout invalidates the run.

Every phase must exit 0. Keep all lint exceptions documented.

| Phase | What it runs |
| --- | --- |
| `verify-openapi` | `go tool vacuum lint -d -e -r api/vacuum-ruleset.yaml` on each `api/openapi/*-v1.yaml`, then `go generate ./internal/httpapi/...`; the generated tree must stay diff-clean |
| `verify-lint` | `tools/check-agent-skills.sh`, `tools/check-tooling-hygiene.sh` (`slo-tool`, `shellcheck`, `actionlint`), pinned checksum-verified `golangci-lint` (`.bin/`, `CGO_ENABLED=1`, incl. `--build-tags integration`), plus `go tool revive -config revive.toml -set_exit_status ./...` |
| `verify-unit-pbt-cov` | `CGO_ENABLED=1 go test -race -count=1 -coverpkg=./... -coverprofile=coverage.out ./...`, then `tools/check-coverage` (>=85% for `domain`/`ilb`/`redisstore`, >=80% elsewhere); architecture AST scanners live in `tests/architecture_test.go` |
| `verify-cluster` | `CGO_ENABLED=1 go test -v -race -count=1 -tags=integration ./tests/integration/...` — spins up a pinned Valkey cluster via testcontainers; default CI profile is `VERIFY_PROFILE ?= m4` (cumulative M0–M4, defined in `GNUmakefile`; see `docs/MILESTONE-VERIFICATION.md`) |
| `verify-security` | `go tool govulncheck ./...` |

`make build` is `CGO_ENABLED=0 go build ./cmd/...` (static release binaries).

`make coverage-report` converts the `coverage.out` profile produced by `verify-unit-pbt-cov` into Cobertura XML (`coverage.xml`, via `go tool gocover-cobertura`) for IDEs and the CI coverage upload, generating a profile if it is missing. Both outputs are gitignored. Report generation and publication are best-effort; `verify-unit-pbt-cov` still enforces the required thresholds.

## Error to insight

`.github/workflows/error-to-insight.yml` turns failing watched workflows,
Alertmanager alerts, Sentry issues and structured error logs into deduplicated
GitHub issues. `chef-cli insight` normalises every signal, fingerprints the
failure (volatile IDs, timestamps, IPs and line numbers removed), aggregates
recurrences and either creates one issue or comments new evidence on the
existing fingerprint. The pipeline is notify-first and fail-closed: if the open
issue list cannot be read, it creates nothing rather than risking duplicates.

Generated issues carry `insight:auto`, `type:bug`, one `priority:*` and one
`area:*` label, plus a linked runbook. Alertmanager and Sentry payloads enter
through `repository_dispatch` (`tools/dispatch-error-signal.sh`); the optional
Sentry poll uses `SENTRY_ORG` / `SENTRY_PROJECT` repository variables. Exact
draft-admission sentinel failures are intentionally filtered before collection
because they are admission evidence, not product defects. Full operation,
configuration, failure modes and rollback:
`docs/runbooks/error-to-insight.md`.

## Releases

Immutable `v*` tags and GitHub Releases are the canonical artifact-distribution
path for `chef-server`, `chef-runner`, `chef-bridge` and `chef-cli`. Binary
versions omit the leading `v`; milestone builds use a SemVer prerelease suffix
such as `0.1.0-m0`. Artifact publication is not deployment or production
cutover evidence. The exact versioning, artifact, immutable-tag and deployment
boundary policy lives in `docs/RELEASE.md`.

## Interactive QA path

What the current base serves today: `chef-server` parses and validates
`--planes`. Without `--listen` it exits after validation; with `--listen` it
serves `/healthz`, `/readyz`, and the mounted `/v1/<plane>/` subtrees on the
public API listener (`cmd/chef-server/main.go`). Prometheus `/metrics` is never
exposed on the public listener — it is served only on the opt-in
`CHEF_METRICS_LISTEN_ADDR` admin listener (`cmd/chef-server/admin_servers.go`).
Selected planes with a wired module (such as Plane 1 `/v1/control/*` when Valkey
and auth trust roots are configured) serve their authenticated API handlers;
selected planes without a registered module fail closed with HTTP `503`
(`cmd/chef-server/planes.go`; see `docs/READINESS.md`). The sequence below
verifies the live surface.

```bash
# 1. Start the local store and prove it answers.
docker compose up -d valkey
docker compose exec valkey valkey-cli ping        # -> PONG

# 2. Load the Class B environment roots.
set -a; . ./.env; set +a

# 3. Build the server binary and check validation-only mode.
CGO_ENABLED=0 go build -o /tmp/chef-server ./cmd/chef-server
/tmp/chef-server --planes control,node,telemetry  # exit 0, no output

# 4. Exercise the flag contract (expected failures).
/tmp/chef-server --planes bogus            # stderr: unknown plane "bogus"; exit 1
/tmp/chef-server --planes control,control  # stderr: duplicate plane "control"; exit 1

# 5. Start the public API listener and the opt-in metrics admin listener.
#    `--bootstrap-write` safely seeds an empty Valkey store once (ConfigRevision rev-1)
#    and is a no-op once ConfigRevision already exists.
#    `/metrics` is served only on CHEF_METRICS_LISTEN_ADDR, never on :8080.
CHEF_METRICS_LISTEN_ADDR=127.0.0.1:9090 \
  /tmp/chef-server --planes control,node,telemetry --listen 127.0.0.1:8080 --bootstrap-write &
server_pid=$!
curl -fsS http://127.0.0.1:8080/healthz
curl -fsS http://127.0.0.1:8080/readyz
curl -fsS http://127.0.0.1:9090/metrics | head

# 6. `/v1/<plane>/` is always mounted for selected planes (cmd/chef-server/planes.go):
#    returns a wired auth response (e.g. 401 without a bearer token when configured)
#    or fail-closed 503 when the plane module is unavailable.
curl -sS -o /dev/null -w '%{http_code}\n' http://127.0.0.1:8080/v1/control/whoami
# -> 401 (wired control plane without token) or 503 (unconfigured plane module)

kill "$server_pid"
wait "$server_pid" 2>/dev/null || true

# 7. Teardown.
docker compose down       # add -v to also drop the valkey-data volume
```

API surface under contract (JWT-protected; see `api/openapi/`):

- `control-v1.yaml` — `/v1/control/*`: identity, capabilities, policy, schemas,
  pools, systems, profiles, cache stores, secret refs, rules, jobs, sources,
  budgets, quotas, exclusive leases, approvals, webhooks, config import/export
- `node-v1.yaml` — `/v1/node/*`: enroll, ws-ticket, channel, heartbeat, lease
  claim/renew, credentials, artifact presign, logs, attempt complete
- `telemetry-v1.yaml` — `/v1/telemetry/*`: overview, events

## Configuration

`.env.example` lists every Class B trust root (read at process start):
`CHEF_BOOTSTRAP_OIDC_ISSUER`, `CHEF_BOOTSTRAP_OIDC_JWKS_URL`,
`CHEF_AUTH_INTROSPECT_URL` (optional, fail-closed), `CHEF_REDIS_ADDR` or
`CHEF_REDIS_CLUSTER_ADDRS`, `CHEF_REDIS_TLS_ENABLED`, `CHEF_REDIS_ACL_USER`,
`CHEF_REDIS_ACL_PASSWORD`, `CHEF_BOOTSTRAP_WRITE` (default `false`; set `true`
or pass `--bootstrap-write` for idempotent first-boot persistence),
`CHEF_BOOTSTRAP_CONFIG_DIR` (default `configs/bootstrap`), and `CHEF_KEK_FILE`.
`cmd/chef-relay` additionally reads `CHEF_RELAY_CONFIG` (default
`configs/relay.json`), `CHEF_LISTEN_ADDR`, `CHEF_RELAY_CONSUMER`,
`CHEF_LOG_LEVEL`, `CHEF_REDIS_READINESS_TIMEOUT_MS`, and
`CHEF_SECRET_FILE_ROOT`. Everything else is Class C data, seeded from
`configs/bootstrap/` (and `configs/relay.json` for the relay worker) and stored
in Valkey.

## SDKs

Public SDKs support OAuth 2.1 (`private_key_jwt` / `client_credentials`) with RFC 9449 DPoP proof signing and automatic `DPoP-Nonce` retries, alongside backward-compatible Bearer authentication for non-DPoP clusters:

- **Go SDK**: [`pkg/auth`](pkg/auth/) + [`pkg/sdk`](pkg/sdk/) + [`pkg/httpclient`](pkg/httpclient/) — typed Control, Node, and Telemetry clients with `auth.NewOAuthTokenSource` / `auth.NewTokenSourceFromEnv` and `sdk.Config.TokenSource`.
- **TypeScript SDK**: [`packages/orchestra-sdk`](packages/orchestra-sdk/README.md) (`@groeponline/orchestra-sdk`) — zero-dependency Node 22 Web Crypto ES256/Ed25519 DPoP signer, OAuth 2.1 token provider, typed read/write methods for all OpenAPI operations with `Idempotency-Key` support, and RFC 9457 Problem Details error fidelity.
- **Full quickstart**: see [`docs/SDK-QUICKSTART.md`](docs/SDK-QUICKSTART.md) for complete Go, TypeScript, and `chef-runner`/`chef-cli` DPoP examples (`--oauth-dpop-key-file` / `CHEF_AUTH_DPOP_KEY_FILE`).

## MCP (`POST /mcp` & `chef-cli mcp`)

Smart-load-orchestra supports MCP `2025-06-18` with safety annotations (`readOnlyHint`, `destructiveHint`, `idempotentHint`, `openWorldHint`) and typed recovery errors over both remote Streamable HTTP and local stdio:

- **Remote `/mcp` (`chef-server`)**: mounted when `--planes` includes `control`, with RFC 9728 discovery at `/.well-known/oauth-protected-resource/mcp`, OAuth 2.1 + DPoP authentication, fail-closed cookie rejection, and fail-closed browser CORS configured via `mcp.cors.allowed_origins` in `configs/control-plane.json` (or `CHEF_MCP_CORS_ALLOWED_ORIGINS`).
- **Local stdio (`chef-cli mcp`)**: runs a local MCP server backed by `chef-cli` credentials (`CHEF_CONTROL_ENDPOINT`, optional `CHEF_TELEMETRY_ENDPOINT`, and `chef-cli login` or M2M auth env vars):

```bash
chef-cli mcp --doctor --endpoint https://orchestra.chefgroep.online
chef-cli mcp --print-config --read-only --endpoint https://orchestra.chefgroep.online
chef-cli mcp --read-only --endpoint https://orchestra.chefgroep.online
```

See [`docs/MCP-QUICKSTART.md`](docs/MCP-QUICKSTART.md) for full remote `/mcp` OAuth 2.1/DPoP + CORS setup and copy-paste `mcpServers` JSON snippets (and [`docs/runbooks/operator-cli.md`](docs/runbooks/operator-cli.md#local-mcp-server-chef-cli-mcp) for operator runbook details).

## Mobile Operator PWA (`/app`)

The embedded mobile operator PWA is **opt-in** (`CHEF_MOBILE_UI_ENABLED=false` by default) so headless API-first deployments continue returning `404` on `/app` and omit `/app` from `GET /`.

To enable `/app` (and advertise it on `GET /` in both HTML and JSON responses):

1. Start `chef-server` with `--mobile-ui` or set `CHEF_MOBILE_UI_ENABLED=true`.
2. For OAuth 2.1 browser sign-in, configure `CHEF_BOOTSTRAP_OIDC_ISSUER` and a public OAuth client ID via `CHEF_MOBILE_UI_CLIENT_ID` (or `--mobile-ui-client-id`). Never configure a client secret for the public browser client.
3. Register `<server-origin>/app/auth/callback` as an allowed redirect URI on your identity provider and grant the operator scopes (`control:read`, `control:write`, `control:approve`, `control:lease:deploy`).

```bash
CHEF_MOBILE_UI_ENABLED=true \
CHEF_BOOTSTRAP_OIDC_ISSUER=https://auth.example.com \
CHEF_MOBILE_UI_CLIENT_ID=orchestra-mobile-pwa \
  ./chef-server --planes control,node,telemetry --listen 127.0.0.1:8080 --mobile-ui
```

See [`docs/FIRST-WORKLOAD-QUICKSTART.md`](docs/FIRST-WORKLOAD-QUICKSTART.md#5-optional-enable-the-mobile-operator-pwa-app) for the full mobile PWA setup and first-run onboarding walkthrough.

## Governance

- `AGENTS.md` — binding engineering rules: scope, zero-hardcode classes, the
  Lua/Go single-slot split, fencing and offline contracts, `make verify` gates
- `REVIEW.md` — model-agnostic code review, context and learning protocol
- `docs/READINESS.md` — capabilitymatrix that separates contract, component,
  wiring, integration, E2E acceptance and cutover readiness
- Linear `P-1GR-36` — issues and planning (leading)
- Notion `SPEC-BUILD-EXEC-01` — the spec (v2.4 is authoritative)
