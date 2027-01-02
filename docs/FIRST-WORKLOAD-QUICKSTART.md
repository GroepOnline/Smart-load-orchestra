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

`chef-cli onboard status` is read-only and displays cluster bootstrap state,
`ConfigRevision`, dispatch mode, default pool/profile IDs, online systems, and
readiness hints without submitting a job. Pass `--non-interactive` for
machine-readable JSON output.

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

When run on an interactive terminal without `--repo` or `--labels` (and without
`--non-interactive`), `chef-cli onboard github-ci` prompts for missing required
values and confirms the webhook secret path. Passing `--generate-webhook-secret`
creates a new random HMAC secret with `0600` permissions if the file does not
already exist (and refuses to overwrite an existing file).

This writes and round-trip validates two Class-C JSON files with paths
relativized to `./onboard-out`:

- `./onboard-out/canary-policy.json` — Canary selector policy bound to the newly created `source_id`, `pool_id`, and `profile_id`
- `./onboard-out/bridge-webhook.json` — `chef-bridge serve-webhook` ingress config referencing `canary-policy.json` and the webhook secret file relative to the config directory

Pass `--non-interactive` for structured JSON output (including webhook secret
status and bridge handoff details) or `--dry-run` to validate without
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

Validate the canary policy, configure M2M authentication for the headless
`chef-bridge` daemon (`chef-bridge` does not read `chef-cli login` keychain
sessions), and launch `chef-bridge serve-webhook` directly from the Class-C
config file (or set `CHEF_BRIDGE_CONFIG`):

```bash
chef-bridge validate-canary --policy ./onboard-out/canary-policy.json

# Authenticate chef-bridge using either a static bearer token:
export CHEF_AUTH_TOKEN="<m2m-bearer-token>"
# Or OAuth 2.1 M2M client credentials:
# export CHEF_AUTH_TOKEN_URL="https://auth.example.com/oauth/token"
# export CHEF_AUTH_CLIENT_ID="chef-bridge"
# export CHEF_AUTH_CLIENT_SECRET_FILE="/etc/chef-bridge/oauth-client.secret"

chef-bridge serve-webhook \
  --config ./onboard-out/bridge-webhook.json
```

Any explicit CLI flag (such as `--listen`, `--path`, or `--read-timeout`)
overrides the corresponding value from `--config`. See `configs/bridge-webhook.json`
for the starter Class-C schema.

---

## 5. Optional: Enable the Mobile Operator PWA (`/app`)

`/app` is disabled by default (`CHEF_MOBILE_UI_ENABLED=false`) to preserve
headless API-first operation. Enable it with `--mobile-ui` or
`CHEF_MOBILE_UI_ENABLED=true` so `chef-server` serves the embedded PWA at `/app`
and advertises a clickable `/app` link on `GET /`:

```bash
export CHEF_MOBILE_UI_ENABLED=true
export CHEF_BOOTSTRAP_OIDC_ISSUER="https://auth.example.com"
export CHEF_MOBILE_UI_CLIENT_ID="orchestra-mobile-pwa"

./chef-server --planes control,node,telemetry --listen 127.0.0.1:8080 --mobile-ui
```

Register `<server-origin>/app/auth/callback` (for example,
`http://127.0.0.1:8080/app/auth/callback` or
`https://orchestra.example.com/app/auth/callback`) as an allowed redirect URI
on your OAuth 2.1 identity provider for the public client
`CHEF_MOBILE_UI_CLIENT_ID`, and permit the operator scopes (`control:read`,
`control:write`, `control:approve`, `control:lease:deploy`).

If `CHEF_MOBILE_UI_CLIENT_ID` is not set yet, `/app` still opens and guides you
through the required server variables while offering a collapsible manual
access-token drawer for local testing. Once signed in on a new cluster, the
Overview and Runners tabs display live cluster readiness status and
`readiness_hints` from `GET /v1/control/onboarding/status`.

---

## Further reading

- Full operator CLI reference: [`docs/runbooks/operator-cli.md`](runbooks/operator-cli.md)
- MCP server quickstart: [`docs/MCP-QUICKSTART.md`](MCP-QUICKSTART.md)
- Go / TypeScript SDK quickstart: [`docs/SDK-QUICKSTART.md`](SDK-QUICKSTART.md)
