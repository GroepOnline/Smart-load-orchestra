# First Workload Quickstart

This guide takes you from a freshly bootstrapped `chef-server` (`--bootstrap-write`)
to a verified control plane, your first smoke-test job, an imported CI runner
inventory or atomically onboarded GitHub repository, and live `chef-bridge`
webhook ingress.

## Prerequisites

- Valkey 9.1 running (`docker compose up -d valkey`)
- Release binaries built (`CGO_ENABLED=0 go build ./cmd/...`) or installed on `PATH`
- Class B trust roots loaded (`set -a; . ./.env; set +a`)
- Authenticated CLI session (`chef-cli login` or `CHEF_AUTH_TOKEN` / OAuth M2M env vars)

---

## 1. Boot, bootstrap, and verify `chef-server`

On first boot against an empty Valkey store, pass `--bootstrap-write` once to seed
the Class-C bootstrap entities (`configs/bootstrap/`) and initialize `ConfigRevision`
`rev-1`:

```bash
./chef-server --planes control,node,telemetry --listen 127.0.0.1:8080 --bootstrap-write
```

For subsequent restarts, omit `--bootstrap-write`. Confirm the control plane is
live, ready, and accepting authenticated requests:

```bash
export CHEF_CONTROL_ENDPOINT="http://127.0.0.1:8080"

chef-cli health
chef-cli ready
chef-cli whoami
chef-cli doctor
chef-cli onboard status
```

`chef-cli onboard status` is read-only (`GET /v1/control/onboarding/status`) and
prints the active `ConfigRevision`, `dispatch_mode`, resolved pool/profile
defaults, online system counts, and readiness hints (pass `--non-interactive`
for machine-readable JSON).

---

## 2. Submit your first job (without looking up raw ULIDs)

Instead of copying opaque `polp_*`, `prf_*`, and `src_*` IDs from
`configs/bootstrap/`, use the onboarding wizard or live default resolution.

### Option A: Unified `chef-cli onboard first-job` wizard

Inspect `GET /v1/control/onboarding/status`, display resolved pool/profile
defaults and readiness hints, and validate or submit a smoke-test job:

```bash
# Dry-run validation first (does not persist a job)
chef-cli onboard first-job --dry-run

# Submit a live smoke-test job (or emit JSON for CI/automation)
chef-cli onboard first-job --non-interactive
```

### Option B: Inline `job create` with `--use-defaults` or `--resolve-defaults`

```bash
# Resolve defaults from /v1/control/onboarding/status
chef-cli job create --use-defaults --dry-run

# Or fail-closed live resolution across /v1/control/{pools,profiles,sources,whoami}
chef-cli job create --resolve-defaults --dry-run
chef-cli job create --resolve-defaults
```

### Option C: Generate a reusable `JobAdmission` template

```bash
chef-cli job template > first-job.json
chef-cli job create --file first-job.json --dry-run
chef-cli job create --file first-job.json
```

### Inspect job state

```bash
chef-cli job list
chef-cli job <job_id>
```

---

## 3. Onboard a GitHub CI repository or runner inventory

### Option A: Atomic repository onboarding (`chef-cli onboard github-ci`)

Register a repository (`SecretRef`, `Source`, and routing `Rule`) in a single atomic
Control Plane transaction (`POST /v1/control/onboarding/ci-repository` with `If-Match`
and `Idempotency-Key`) and generate ready-to-run Class-C `chef-bridge` configuration:

```bash
chef-cli onboard github-ci \
  --repo owner/repo \
  --labels self-hosted,linux \
  --webhook-secret-file ./onboard-out/github-webhook.secret \
  --generate-webhook-secret \
  --output-dir ./onboard-out
```

This writes two validated Class-C JSON files (with `policy_path` and
`webhook_secret_file` relativized against `./onboard-out` so `chef-bridge`
loads them cleanly regardless of working directory):

- `./onboard-out/canary-policy.json` — Canary selector policy bound to the newly created `source_id`, `pool_id`, and `profile_id`
- `./onboard-out/bridge-webhook.json` — `chef-bridge serve-webhook` ingress config referencing the canary policy, webhook secret file, and timeouts

Passing `--generate-webhook-secret` writes a fresh `0600` random HMAC secret if
the target file does not exist and refuses to overwrite an existing file. When
running on an interactive terminal without `--non-interactive`, omitting
`--repo` or `--labels` prompts for them on `stdin`. Pass `--non-interactive`
for deterministic CI/automation JSON output or `--dry-run` to validate without
persisting entities or writing files.

### Option B: Import an existing CI runner inventory (`import-ci-runners --apply`)

Preview the entities generated from your workflow routing, capacity policy, and
bootstrap mapping JSON files using deterministic offline `--dry-run` mode, then
apply directly to the control plane:

```bash
chef-cli import-ci-runners \
  --dry-run \
  --at 2026-01-05T00:00:00Z \
  workflow-routing.json \
  dynamic-ci-capacity-policy.json \
  bootstrap-mapping.json

chef-cli import-ci-runners \
  --apply \
  workflow-routing.json \
  dynamic-ci-capacity-policy.json \
  bootstrap-mapping.json
```

---

## 4. Start live GitHub webhook ingress with `chef-bridge`

If you did not already generate bridge files via `chef-cli onboard github-ci`,
you can also scaffold them offline with `chef-bridge init`:

```bash
chef-bridge init \
  --repo owner/repo \
  --labels self-hosted,linux,x64 \
  --out-dir ./onboard-out
```

Validate the canary policy, configure M2M daemon authentication (note that
`chef-bridge` runs as a headless service and does not reuse interactive
`chef-cli login` keychain sessions — export `CHEF_AUTH_TOKEN` or OAuth M2M
variables `CHEF_AUTH_TOKEN_URL`, `CHEF_AUTH_CLIENT_ID`, and
`CHEF_AUTH_CLIENT_SECRET` / `CHEF_AUTH_CLIENT_SECRET_FILE` /
`CHEF_AUTH_PRIVATE_KEY_FILE`), and launch `chef-bridge serve-webhook` directly
from the Class-C config file (or set `CHEF_BRIDGE_CONFIG`):

```bash
chef-bridge validate-canary --policy ./onboard-out/canary-policy.json

export CHEF_AUTH_TOKEN="<m2m-bearer-token>" # or set CHEF_AUTH_TOKEN_URL + OAuth M2M client credentials
chef-bridge serve-webhook --config ./onboard-out/bridge-webhook.json
```

Any explicit CLI flag (such as `--listen`, `--path`, or `--read-timeout`)
overrides the corresponding value from `--config`. See `configs/bridge-webhook.json`
for the starter Class-C schema.

---

## Further reading

- Full operator CLI reference: [`docs/runbooks/operator-cli.md`](runbooks/operator-cli.md)
- MCP server quickstart: [`docs/MCP-QUICKSTART.md`](MCP-QUICKSTART.md)
- Go / TypeScript SDK quickstart: [`docs/SDK-QUICKSTART.md`](SDK-QUICKSTART.md)
