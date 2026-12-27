# Runbook: Error to insight pipeline

Scope: how error signals from CI, Prometheus/Alertmanager, Sentry and
structured error logs become deduplicated, triage-ready GitHub issues. The
pipeline is notify-first: it never deploys, restarts, replays or otherwise
mutates runtime state. It implements the "error to insight" readiness signal
with the vendor integration isolated, opt-in and endpoint-free: the pipeline itself reads provider payloads/APIs, while server-side Sentry capture is disabled unless `SENTRY_DSN` is configured.

Owner: Smart Workload Orchestrator project (Linear `P-1GR-36`). Workflow:
`.github/workflows/error-to-insight.yml`. CLI: `chef-cli insight`. Logic:
`internal/insight`.

## Pipeline

```text
failed workflow run ─┐
Alertmanager webhook ├─> collect step ─> chef-cli insight ─> GitHub issues
Sentry issues ───────┤   normalise       fingerprint +      (create or
structured error logs┘   per source        aggregate          comment once)
```

1. **Collect.** The workflow gathers a bounded payload per source:
   - `workflow_run` failure: the failed run plus its jobs (default branch
     checkout only; no pull-request code is executed). One intentional
     exception is the draft-admission sentinel: when every failing job in the
     completed pull-request run is exactly the terminal `Reject draft pull
     request` step from `Milestone verification`/`verify` or `Hygiene
     Gates`/`Structural hygiene`, the workflow records no insight and skips the
     expensive collection/build after the trusted default-branch checkout. That
     suppression additionally requires immutable workflow provenance: the run's
     authoritative workflow path must be the canonical path for that display
     name, the workflow file at the run's exact head SHA must be byte-identical
     to the trusted default-branch workflow, and that trusted workflow must match
     the pinned digest in `configs/sentinel-workflow-trust.json` for
     the reviewed canonical sentinel implementation. The same trust root also
     pins the exact bytes of the error-to-insight workflow and sentinel
     classifier that are allowed to participate in suppression; drift in either
     contract artifact disables suppression fail-open. The runtime deliberately
     does not approximate YAML semantics: any workflow edit,
     including a semantically equivalent spelling change, disables suppression
     until the digest and contract evidence are updated in the same review. Any
     additional failing step, missing jobs pagination evidence, missing or false
     trusted-workflow provenance, or trusted-workflow digest mismatch leaves the
     run visible as a genuine failure candidate. The collector writes explicit
     `jobs_complete` and `sentinel_trusted` provenance into the bounded payload;
     the parser may suppress only when both are `true` and otherwise emits at
     least the run-level failure fallback.
   - Daily schedule / manual dispatch: failed workflow runs from the last 24
     hours, capped at 20 runs.
   - `repository_dispatch` (`alertmanager`, `sentry`, `error-batch`): the
     `client_payload` posted by an operator-controlled relay.
   - Optional Sentry poll: unresolved issues from `SENTRY_ORG` /
     `SENTRY_PROJECT` when `SENTRY_AUTH_TOKEN` is configured.
2. **Normalise.** `chef-cli insight` parses each payload, maps provider levels
   to `info|warning|error|critical`, infers the owning component and selects a
   runbook.
3. **Aggregate.** Events are grouped by a stable fingerprint. Volatile values
   (UUID/ULID, hashes, IPs, timestamps, pointers, line numbers, `rev-<n>`) are
   normalised before hashing, so the same failure stays one insight across
   replicas, attempts and process restarts.
4. **Sync.** For every insight the tool lists open issues labelled
   `insight:auto`:
   - no matching fingerprint → create one issue;
   - matching fingerprint with new evidence → add one comment;
   - matching fingerprint with only seen evidence → skip (no comment spam).

The issue body starts with `<!-- insight:fingerprint <hash> -->`; every
occurrence contributes one `<!-- insight:evidence <id> -->` marker. Do not
remove those markers: they are the dedupe contract.

## Signals and triggers

| Signal | Trigger | Notes |
| --- | --- | --- |
| Workflow failure | `workflow_run` completed with `failure`, `timed_out`, `startup_failure` or `action_required` | Only workflows named in the workflow file are watched; add a name there when a new gate becomes relevant. |
| Daily sweep | `schedule` at 05:17 UTC | Catches failures whose `workflow_run` event was lost; 24-hour lookback, 20-run cap. |
| Alertmanager | `repository_dispatch` type `alertmanager` | Relay the webhook JSON with `tools/dispatch-error-signal.sh alertmanager <file>`. |
| Sentry webhook | `repository_dispatch` type `sentry` | Same relay: `tools/dispatch-error-signal.sh sentry <file>`. |
| Sentry poll | Daily / manual run with `SENTRY_ORG`, `SENTRY_PROJECT`, `SENTRY_AUTH_TOKEN` | Optional; skipped cleanly when any variable is empty or the API is unavailable. |
| Structured error logs | `repository_dispatch` type `error-batch` or a manual CLI run | NDJSON `slog` records; only `error` and above are turned into insights. |

Alertmanager cannot call GitHub authenticated APIs directly. Point the
receiver at your relay and have the relay run the script:

```yaml
# Example Alertmanager receiver (the URL is the operator's relay, not a
# repo-owned endpoint).
receivers:
  - name: github-insight
    webhook_configs:
      - url: https://alert-relay.example.internal/alertmanager
        send_resolved: false
```

The relay stores a GitHub token with permission to create repository
dispatches. It must not forward the token into the payload.

## Configuration

| Name | Where | Effect |
| --- | --- | --- |
| `GITHUB_TOKEN` | workflow `secrets.GITHUB_TOKEN` | Creates labels, issues and comments; `issues: write`, `actions: read`, `contents: read`. |
| `SENTRY_ORG` | repository **variable** | Sentry organisation slug for the optional poll. |
| `SENTRY_PROJECT` | repository **variable** | Sentry project slug for the optional poll. |
| `SENTRY_AUTH_TOKEN` | repository **secret** | Read-only Sentry API token for the optional poll. Absent = poll skipped. |
| `insight:auto` | label | Applied to every generated issue; the sync step converges the label definition with `gh label create --force`. |
| `--max-bytes` | CLI flag | Per-input payload cap, default 8 MiB. |
| `--existing` | CLI flag | Offline JSON issue list (`number`, `title`, `body`) for dry-run dedupe. |
| `--api-base` | CLI flag | GitHub REST base; defaults to `https://api.github.com`. Plaintext HTTP is accepted only for loopback test endpoints. |
| `SENTRY_DSN` | server environment | Optional server-side Sentry capture; empty disables the SDK. |
| `CHEF_SENTRY_HTTP_TIMEOUT_MS` | server environment | Required positive outbound timeout when `SENTRY_DSN` is set. |
| `CHEF_SENTRY_FLUSH_TIMEOUT_MS` | server environment | Required positive shutdown flush timeout when `SENTRY_DSN` is set. |

Issue labels follow `.github/labels.md`: `insight:auto`, `type:bug`, exactly
one `priority:p0..p3`, and one `area:*` label derived from the owning component.
If a required taxonomy label is missing, issue creation fails loudly instead of
silently dropping classification.

## Manual operation

Dry run against captured payloads (no token, no writes):

```bash
go run ./cmd/chef-cli insight \
  --repo GroepOnline/Smart-load-orchestra \
  --input alertmanager=/tmp/alertmanager.json \
  --input workflow=/tmp/workflow-runs.json \
  --input sentry=/tmp/sentry-issues.json \
  --input log=/tmp/error-logs.ndjson
```

The CLI prints JSON plans (`create`, `comment`, `skip`) plus a one-line summary
on stderr. Add `--existing issues.json` to evaluate dedupe offline.

Apply for real:

```bash
GITHUB_TOKEN=... go run ./cmd/chef-cli insight \
  --apply \
  --repo GroepOnline/Smart-load-orchestra \
  --branch main \
  --input auto=/tmp/payload.json
```

Forward a webhook payload from a relay:

```bash
GITHUB_REPOSITORY=GroepOnline/Smart-load-orchestra \
  tools/dispatch-error-signal.sh alertmanager /tmp/alertmanager.json
```

## Triage procedure

1. Open the issue and follow the linked runbook in the body; the mapping is
   keyword-based and falls back to the component's default runbook.
2. Correlate the evidence links (run/job URL, Sentry permalink, Prometheus
   generator URL) and any `trace_id` with the structured server logs.
3. If a Linear incident exists, add its `1GR-xxxx` identifier. The existing
   GitHub→Linear sync attaches status comments.
4. Keep the issue open until the runbook's verification step passes. A later
   recurrence adds a comment to the same issue; closing it does not prevent a
   future recurrence from opening a fresh issue (the fingerprint persists in
   the closed issue, while the sync only lists **open** issues).

## Failure modes

- **Open-issue list fails** → the whole sync aborts before creating anything.
  This is deliberate: creating without dedupe would flood the tracker. Retry
  the workflow when the GitHub API recovers.
- **Comment listing fails** → that sync aborts; no partial duplicate comments
  are posted for the current run.
- **Missing labels** → issue creation fails with the GitHub validation error;
  converge labels from `.github/labels.md` and rerun.
- **Sentry poll fails** → a workflow warning is emitted and GitHub issue sync
  continues. The poll is optional, not a gate.
- **Payload too large** → `chef-cli insight` exits with `payload exceeds N bytes`;
  trim the collector output rather than raising the cap without a bound.
- **Rate limiting** → the workflow fails visibly. Pagination is capped (50
  pages of 100 issues/comments) so the tool cannot loop forever.
- **Draft sentinel skipped** → draft pull-request validation intentionally
  fails fast, so trusted exact sentinel-only runs are operational admission
  evidence rather than product defects. They do not create `insight:auto`
  issues; a manual dry run can therefore contain zero workflow events even
  though the Actions run itself is red. If any other step or job fails, if the
  workflow path is not the canonical trusted path, if the head workflow blob
  differs from the trusted default-branch workflow, if the trusted workflow
  digest differs from the pinned canonical implementation, or if jobs evidence
  is incomplete/malformed, the suppression does not apply.

## Incident queue

GitHub creates a workflow record for every watched completion, including green
ones. A skipped `classify` or `triage` job is not a runner allocation or a lost
incident. Sentinel classification for same-repo `workflow_run` failures runs in
the lightweight `classify` pre-job without acquiring the `error-to-insight`
concurrency group; `sentinel_only` draft failures are dropped before entering
the incident writer queue. Suppression applies only when `classify` succeeds
with `sentinel_only == 'true'`; if `classify` fails or is skipped on a
qualifying same-repo failure, `triage` fails open so real incidents are never
dropped. Only accepted non-sentinel `triage` jobs share the
single issue-writer concurrency group, which permits
[up to 100 pending jobs](https://docs.github.com/en/actions/how-tos/write-workflows/choose-when-workflows-run/control-workflow-concurrency);
unrelated healthy completions and sentinel-only draft runs cannot occupy or
evict an incident waiting to run.
This is not durable delivery beyond GitHub's queue limit. Check cancellations
at the job level; the scheduled sweep is bounded and not a complete replay log.

## Security boundaries

- **Fork isolation boundary:** `workflow_run` execution in
  `.github/workflows/error-to-insight.yml` is gated at the job level on both
  `classify` and `triage` with
  `github.event.workflow_run.head_repository.full_name == github.repository`
  (while `schedule`, `workflow_dispatch`, and `repository_dispatch` bypass
  `classify` and enter `triage` directly), so failing runs from external fork
  pull requests never start `classify` or the `triage` job with `issues: write`
  permissions. As defence-in-depth,
  `tools/internal/sentinel/collect.go` also filters out runs whose
  `head_repository.full_name` is missing or does not match `REPOSITORY`
  case-insensitively in both `workflow_run` and daily `schedule` sweeps before
  calling the jobs API or writing `workflow.json`.
- **Step-scoped secrets:** Both `classify` (read-only `contents: read`,
  `actions: read`) and `triage` run on `ubuntu-24.04` with zero secrets in
  job-level `env` and never reference `secrets.*` in `if:` expressions.
  `SENTRY_AUTH_TOKEN`, `SENTRY_ORG`, and `SENTRY_PROJECT` are bound
  exclusively on the `Collect error events` step in `triage`, and `GH_TOKEN` is
  bound only on the four steps that call GitHub APIs (`Classify draft
  verification sentinel` in `classify`, and `Ensure insight label exists`,
  `Collect error events`, and `Triage and sync issues` in `triage`). These
  invariants are enforced by `TestErrorToInsightIsolationContract` in
  `tools/cmd/slo-tool/workflow_contract_test.go`.
- The workflow checks out the **default branch** with
  `persist-credentials: false`, never a pull-request head. A `workflow_run`
  from a fork therefore cannot execute modified code with the write-scoped
  token.
- The pinned workflow digest is a drift/evolution tripwire, not a defence
  against a malicious default-branch merge: the classifier itself executes from
  that same trust domain. Its security value is that accidental or unreviewed
  workflow drift fails open instead of being reinterpreted by approximate YAML
  parsing. The pinned error-to-insight bytes are also covered by a structural
  Go contract test using a real YAML parser: the exact classifier step,
  downstream sentinel guards and collector wiring must remain present, so a
  digest update cannot silently drop the suppression plumbing. That parser is
  test evidence only; the runtime still trusts exact bytes rather than YAML
  interpretation.
- The token is read from an environment variable and sent only as a bearer
  header. Error messages include the response body snippet, never the token.
- Log payloads redact values whose key contains `token`, `secret`, `password`,
  `authorization`, `apikey`, `dsn`, `privatekey`, `jwt`, `cookie` or
  `credential` before rendering. Inline `key=value`, JSON `"key":"value"`,
  bearer credentials and URL userinfo are scrubbed before they reach issue
  bodies or fingerprints.
- Issues are plain text/Markdown; the renderer truncates fields and neutralises
  code fences so a malicious payload cannot break out of a block.

## Verification

```bash
go test -race -count=1 ./internal/insight ./cmd/chef-cli
go test -count=1 ./tests        # architecture scanners
go run ./tools/check-coverage --profile=coverage.out --core-min=85 --pkg-min=80
```

The package-level coverage gate applies to both new packages (>= 80%).

## Rollback

Disable the `Error to insight` workflow in the Actions UI, or remove
`.github/workflows/error-to-insight.yml`. Existing issues remain normal GitHub
issues; no runtime state is touched. The CLI can be removed independently of
the workflow. Re-enabling resumes dedupe against open `insight:auto` issues.
