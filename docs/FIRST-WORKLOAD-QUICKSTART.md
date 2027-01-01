# First Workload Quickstart

This walkthrough takes a freshly bootstrapped Smart-load-orchestra cluster from
`chef-server --bootstrap-write` to a verified control plane, a first submitted
job, an imported CI runner inventory, and a running `chef-bridge` GitHub
webhook ingress.

Prerequisites:
- Binaries built (`CGO_ENABLED=0 go build ./cmd/...`) or installed on `PATH`
- Valkey running (`docker compose up -d valkey`)
- `chef-server` booted once with `--bootstrap-write` against `configs/bootstrap`
- Control-plane endpoint and auth configured (for example `CHEF_CONTROL_ENDPOINT=http://127.0.0.1:8080` and `CHEF_AUTH_TOKEN` or `chef-cli login`)

---

## 1. Verify the cluster

Confirm the control plane is live, ready, and accepting authenticated requests:

```bash
export CHEF_CONTROL_ENDPOINT="http://127.0.0.1:8080"

chef-cli health
chef-cli ready
chef-cli whoami
chef-cli doctor
```

---

## 2. Submit your first job (without looking up raw ULIDs)

Instead of copying opaque `polp_*`, `prf_*`, and `src_*` IDs from
`configs/bootstrap/`, resolve live defaults directly from the control plane.

### Option A: Preview and submit inline with `--resolve-defaults`

```bash
# Dry-run validation first (does not persist a job)
chef-cli job create --resolve-defaults --dry-run

# Submit the job
chef-cli job create --resolve-defaults
```

If the cluster has zero or multiple pools, execution profiles, or sources,
`--resolve-defaults` fails closed and prints the candidate IDs so you can pass
`--pool-id`, `--profile-id`, or `--source-id` explicitly.

### Option B: Generate a reusable `JobAdmission` template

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

## 3. Onboard an existing CI runner inventory

Preview the entities generated from your workflow routing, capacity policy, and
bootstrap mapping JSON files using deterministic offline `--dry-run` mode:

```bash
chef-cli import-ci-runners \
  --dry-run \
  --at 2026-01-05T00:00:00Z \
  workflow-routing.json \
  dynamic-ci-capacity-policy.json \
  bootstrap-mapping.json
```

When the preview looks right, apply the generated `ConfigBundle` directly to
the control plane. In `--apply` mode, `--at` defaults to the current UTC time
when omitted, the CLI fetches the active revision ETag from
`/v1/control/config/export`, and submits `PUT /v1/control/config/import` with
`If-Match`:

```bash
chef-cli import-ci-runners \
  --apply \
  workflow-routing.json \
  dynamic-ci-capacity-policy.json \
  bootstrap-mapping.json
```

Pass `--if-match rev-<n>` if you want to pin a specific revision precondition
explicitly, or `--config-bundle-output bundle.json` to archive the exact
`ConfigBundle` written.

---

## 4. Connect a GitHub repository with `chef-bridge`

Generate a starter Class-C canary policy (`canary-policy.json`) and webhook
bridge config (`bridge-webhook.json`) for your repository:

```bash
chef-bridge init \
  --repo owner/repo \
  --labels self-hosted,linux,x64 \
  --out-dir ./bridge-config
```

Validate the generated canary policy:

```bash
chef-bridge validate-canary --policy ./bridge-config/canary-policy.json
```

Start the webhook ingress using the single `--config` flag (or
`CHEF_BRIDGE_CONFIG`) instead of passing all ten listen, path, policy, and
timeout flags by hand:

```bash
chef-bridge serve-webhook \
  --config ./bridge-config/bridge-webhook.json \
  --webhook-secret-file /path/to/github-webhook-secret \
  --endpoint "$CHEF_CONTROL_ENDPOINT"
```

Any explicit CLI flag (such as `--listen`, `--path`, or `--read-timeout`)
overrides the corresponding value from `--config`.

---

## Further reading

- Full operator CLI reference: [`docs/runbooks/operator-cli.md`](runbooks/operator-cli.md)
- MCP server quickstart: [`docs/MCP-QUICKSTART.md`](MCP-QUICKSTART.md)
- Go / TypeScript SDK quickstart: [`docs/SDK-QUICKSTART.md`](SDK-QUICKSTART.md)
