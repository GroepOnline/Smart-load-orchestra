# First Workload Quickstart

This guide takes you from a freshly bootstrapped `chef-server` (`--bootstrap-write`)
through your first smoke-test job and live GitHub Actions webhook ingress using the
unified `chef-cli onboard` wizard.

## Prerequisites

- Valkey 9.1 running (`docker compose up -d valkey`)
- Release binaries built (`CGO_ENABLED=0 go build ./cmd/...`)
- Class B trust roots loaded (`set -a; . ./.env; set +a`)
- Authenticated CLI session (`chef-cli login` or `CHEF_AUTH_TOKEN` / OAuth M2M env vars)

## 1. Boot and bootstrap `chef-server`

On first boot against an empty Valkey store, pass `--bootstrap-write` once to seed
the Class-C bootstrap entities (`configs/bootstrap/`) and initialize `ConfigRevision`
`rev-1`:

```bash
./chef-server --planes control,node,telemetry --listen 127.0.0.1:8080 --bootstrap-write
```

For subsequent restarts, omit `--bootstrap-write`.

## 2. Verify cluster defaults and run your first smoke-test job

Run `chef-cli onboard first-job --dry-run` to inspect `GET /v1/control/onboarding/status`,
display resolved pool/profile defaults and readiness hints, and validate a smoke-test
job without looking up raw ULIDs:

```bash
export CHEF_CONTROL_ENDPOINT=http://127.0.0.1:8080
./chef-cli onboard first-job --dry-run
```

When ready to submit a live job (or for scripting/CI automation with `--non-interactive`):

```bash
./chef-cli onboard first-job --non-interactive
```

You can also use the same control-plane defaults directly in `chef-cli job create`:

```bash
./chef-cli job create --use-defaults --dry-run
```

## 3. Onboard a GitHub CI repository atomically

Register a repository (`SecretRef`, `Source`, and routing `Rule`) in a single atomic
Control Plane transaction (`POST /v1/control/onboarding/ci-repository` with `If-Match`
and `Idempotency-Key`) and generate ready-to-run Class-C `chef-bridge` configuration:

```bash
./chef-cli onboard github-ci \
  --repo owner/repo \
  --labels self-hosted,linux \
  --webhook-secret-file /etc/chef-bridge/github-webhook.secret \
  --output-dir ./onboard-out
```

This writes two Class-C JSON files:

- `./onboard-out/canary-policy.json` — Canary selector policy bound to the newly created `source_id`, `pool_id`, and `profile_id`
- `./onboard-out/bridge-webhook.json` — `chef-bridge serve-webhook` ingress config referencing the canary policy and timeouts

Pass `--non-interactive` for structured JSON output or `--dry-run` to validate without
persisting entities or writing files.

## 4. Start live GitHub webhook ingress with `chef-bridge`

Launch `chef-bridge serve-webhook` directly from the generated Class-C config file
(or set `CHEF_BRIDGE_CONFIG`):

```bash
./chef-bridge serve-webhook --config ./onboard-out/bridge-webhook.json
```

Explicit CLI flags (for example `--listen 127.0.0.1:9085`) override values in
`--config` when needed. See `configs/bridge-webhook.example.json` for the complete
Class-C schema and `docs/runbooks/operator-cli.md` for full operator reference.
