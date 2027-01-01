# Operator CLI smoke

`chef-cli` is the headless operator interface for local and fleet-deployed orchestrators. It reads the base URL and bearer credential from explicit configuration; it does not encode fleet placement, hosts, tenants, or secrets.

## Configuration

### Interactive OAuth login (recommended for human operators)

Human operators can authenticate interactively via OAuth 2.1 PKCE (browser) or RFC 8628 device authorization (`--device`), inspect active credentials with `auth status`, and revoke/clear cached sessions with `logout`. By default, `chef-cli login` generates a per-session ES256 (P-256) RFC 9449 DPoP key pair automatically, binds the authorization code (`dpop_jkt`) and `/oauth/token` exchange (with transparent `use_dpop_nonce` retry), and stores the bound key atomically alongside the session so CLI commands and `chef-cli mcp` work on DPoP-enforcing clusters with zero extra configuration:

```bash
# Browser OAuth 2.1 PKCE login with RFC 9728 endpoint discovery (saves active cluster context in contexts.json)
chef-cli login --endpoint https://orchestra.chefgroep.online

# Split-plane login with separate telemetry endpoint and explicit context name
chef-cli login --endpoint https://orchestra.example.internal \
  --telemetry-endpoint https://telemetry.example.internal \
  --context staging

# Headless / SSH device-code flow (prints verification URI + user code)
chef-cli login --endpoint https://orchestra.chefgroep.online --device --allow-file-store

# Reuse an existing PEM DPoP key file (or set CHEF_AUTH_DPOP_KEY_FILE)
chef-cli login --endpoint https://orchestra.chefgroep.online --dpop-key-file /path/to/dpop-signing.pem

# Connect to a legacy Bearer-only issuer without DPoP proofs
chef-cli login --endpoint https://orchestra.chefgroep.online --no-dpop

# Manage named cluster contexts (stored atomically with 0600 permissions; never stores secrets)
chef-cli context list
chef-cli context current
chef-cli context use staging
chef-cli context set prod --endpoint https://orchestra.chefgroep.online --use
chef-cli context delete staging

# Override context for a single command without mutating current_context on disk
chef-cli --context staging whoami
CHEF_CONTEXT=staging chef-cli overview

# Verify active context, RFC 9728 metadata, credentials, /v1/control/whoami, and telemetry reachability
chef-cli doctor
chef-cli doctor --json

# Inspect active authentication source, DPoP binding state, and JWK thumbprint (never prints tokens or keys)
chef-cli auth status
chef-cli auth status --json

# Revoke tokens at /oauth/revoke and remove the stored session and DPoP key (--local-only skips revocation)
chef-cli logout
```

Interactive login flags and environment variables:

- `--endpoint <url>`: Control Plane base URL for RFC 9728 `/.well-known/oauth-protected-resource` discovery; saves/updates a named context profile on login success.
- `--telemetry-endpoint <url>`: optional Telemetry Plane base URL saved in the context profile for split-plane deployments.
- `--context <name>`: named cluster context to create/update and activate (defaults to a sanitized hostname derived from `--endpoint`).
- `CHEF_CONFIG_FILE`: override path to `contexts.json` (defaults to `<UserConfigDir>/chef-cli/contexts.json`).
- `CHEF_CONTEXT` (or leading `--context <name>`): per-command context override without mutating `current_context` on disk.
- Resolution precedence is strict: **explicit CLI flag > environment variable > active context profile > fallback default (issuer only)**, so automated CI scripts setting `CHEF_CONTROL_ENDPOINT`, `CHEF_TELEMETRY_ENDPOINT`, or `CHEF_AUTH_ISSUER` remain deterministic.

- `--dpop-key-file <path>` (env `CHEF_AUTH_DPOP_KEY_FILE`): bind the interactive session to an existing ES256 (P-256) or Ed25519 PEM private key file instead of generating an embedded per-session key. Keep `CHEF_AUTH_DPOP_KEY_FILE` set when running subsequent commands against a file-bound session.
- `--no-dpop`: disable RFC 9449 DPoP proof-of-possession binding and fall back to legacy Bearer tokens.
- `--no-browser`: print the authorization URL without attempting to open a system browser.
- `--credential-store <auto|keychain|file>` (env `CHEF_AUTH_CREDENTIAL_STORE`, default `auto`): select the credential storage backend.
- `--allow-file-store`: explicitly allow `0600` file fallback on headless hosts without an OS keychain (or set `CHEF_AUTH_CREDENTIAL_STORE=file`).
- `--credential-file <path>` (env `CHEF_AUTH_CREDENTIAL_FILE`): override the credential file path when using the file store.
- `CHEF_AUTH_ISSUER` (flag `--issuer`, default `https://auth.chefgroep.online`): OAuth 2.1 issuer origin for interactive `login`, `logout`, and `auth status`.

`chef-cli` resolves credentials in strict precedence order:

1. `CHEF_AUTH_TOKEN_URL` (M2M OAuth `private_key_jwt` or `client_credentials`)
2. `CHEF_AUTH_CREDENTIAL_HELPER` (external exec JSON helper)
3. `CHEF_AUTH_TOKEN` (static bearer token)
4. Stored interactive OAuth session (OS keychain or `0600` file store)

When `CHEF_AUTH_TOKEN_URL`, `CHEF_AUTH_CREDENTIAL_HELPER`, or `CHEF_AUTH_TOKEN` is set in the shell environment, it overrides any cached interactive session.

### OAuth `private_key_jwt` (preferred for production)

Machine-to-machine authentication uses the shared OAuth `TokenSource` with automatic token refresh whenever `CHEF_AUTH_TOKEN_URL` is set (see [`docs/ci03/deployment-contract-and-recovery-drill.md`](../ci03/deployment-contract-and-recovery-drill.md)). `private_key_jwt` is preferred for production; `client_credentials` (`CHEF_AUTH_CLIENT_SECRET_FILE` or `CHEF_AUTH_CLIENT_SECRET`) is also supported:

```bash
export CHEF_CONTROL_ENDPOINT=https://orchestra.chefgroep.online
export CHEF_AUTH_TOKEN_URL=https://auth.chefgroep.online/oauth/token
export CHEF_AUTH_CLIENT_ID=<oauth-client-id>
export CHEF_AUTH_METHOD=private_key_jwt
export CHEF_AUTH_PRIVATE_KEY_FILE=/path/to/client-private-key.pem
export CHEF_AUTH_PRIVATE_KEY_ID=<optional-key-id>
export CHEF_AUTH_RESOURCE=https://orchestra.chefgroep.online # https://orchestra-dev.chefgroep.online in dev
export CHEF_AUTH_SCOPE="control:read control:write control:approve"
```

### Static bearer token (fallback only)

Static `CHEF_AUTH_TOKEN` is a fallback for local smoke checks and is only active when `CHEF_AUTH_TOKEN_URL` is unset:

```bash
export CHEF_CONTROL_ENDPOINT=http://127.0.0.1:8080
# In split-plane deployments where Plane 3 runs on a separate address:
export CHEF_TELEMETRY_ENDPOINT=http://127.0.0.1:8082
read -rs -p 'Operator token: ' CHEF_AUTH_TOKEN
printf '\n'
export CHEF_AUTH_TOKEN
```

Control-plane commands use `CHEF_CONTROL_ENDPOINT`. Telemetry-plane commands (`overview`, `events`, `attempt`, `logs`, `artifacts`, and `dlq`) use `CHEF_TELEMETRY_ENDPOINT` when set and automatically fall back to `CHEF_CONTROL_ENDPOINT` in single-process combined-plane setups. Passing `--endpoint` overrides both environment variables for a single invocation. Never write tokens, private keys, or client secrets to shell history, bootstrap files, or committed configuration.

## Server inspection smoke

```sh
chef-cli health
chef-cli ready
chef-cli overview
chef-cli overview --json
chef-cli events
chef-cli events --all
chef-cli events --limit 20
chef-cli events --follow --json
chef-cli job list --state queued
chef-cli job <job-id>
chef-cli system list
chef-cli system <system-id>
chef-cli attempt <attempt-id>
chef-cli logs <attempt-id>
chef-cli logs <attempt-id> --all
chef-cli logs <attempt-id> --follow --json
chef-cli artifacts list <attempt-id>
chef-cli artifacts list <attempt-id> --all
chef-cli artifacts download <attempt-id> --output ./artifacts/
chef-cli artifacts download <attempt-id> --path reports/junit.xml --output ./artifacts/
chef-cli dlq list <subscription-id>
chef-cli dlq replay <subscription-id> --event-id <event-id> --dry-run
chef-cli approval list
chef-cli approval list --status pending --limit 20 --table
chef-cli approval <approval-id>
chef-cli approval approve <approval-id> --if-match rev-<revision>
chef-cli approval approve <approval-id> --if-match rev-<revision> --idempotency-key <key> --yes
chef-cli approval reject <approval-id> --if-match rev-<revision>
chef-cli approval reject <approval-id> --if-match rev-<revision> --idempotency-key <key> --yes
chef-cli enrollment list --status pending
chef-cli enrollment <enrollment-id>
chef-cli enrollment approve <enrollment-id> --system-id <system-id> --preflight
chef-cli enrollment reject <enrollment-id> --if-match rev-<revision>
chef-cli system approve <system-id> --if-match rev-<revision>
chef-cli system reject <system-id> --if-match rev-<revision>
```

One-shot `chef-cli events` returns a single server page by default (pass `--all` to follow `next_cursor` across all matching pages, or `--limit <n>` to cap results; `--all` cannot be combined with `--follow` or `--limit`). In default table mode, whenever `next_cursor` is non-empty, a single-line continuation hint is written to `stderr` so `stdout` stays clean for pipes (`--json` emits `telemetryEventsPage` with `next_cursor`). `chef-cli events --follow` streams live SSE events with fixed-width columns (`CREATED_AT`, `ID`, `TYPE`, `SHARD`, `JOB_ID`) or NDJSON (`--json`) on `stdout` and writes redacted reconnect notices (retry count, max retries, backoff delay, cursor, and reason) to `stderr` before each backoff sleep. Transient HTTP `408`, `429`, and retryable `5xx` errors (excluding `501` and `505`) plus transport drops are retried with bounded backoff across `events`, `logs`, and `artifacts`.

One-shot `chef-cli logs <attempt-id>` and `chef-cli logs <attempt-id> --all` emit JSON (with `--all` following `next_cursor` to return one consolidated JSON document). `chef-cli logs <attempt-id> --follow` streams plain-text log lines by default; pass `--json` (`--follow --json`) to stream newline-delimited JSON (JSONL) records containing `offset` and `message`. `--all` and `--follow` cannot be combined.

`chef-cli artifacts list <attempt-id>` returns one page of attempt artifacts as JSON (add `--all` to follow `next_cursor` with retry backoff on transient errors). `chef-cli artifacts download <attempt-id>` downloads either a single artifact (`--path <artifact-path>`) or all attempt artifacts into `--output` (a trailing `/` on `--output` always treats the destination as a directory, even when it does not exist yet). Transient HTTP 429, HTTP 5xx, and transport errors are retried with bounded backoff, and presigned URL query strings are redacted from transport errors. On partial batch failure or `SIGINT`, `chef-cli artifacts download` still writes a JSON checkpoint report to stdout (`attempt_id`, completed `items`, `failed`, `canceled`, and `remaining_paths`) before exiting non-zero.

A non-2xx server response is an error. Authentication and authorization failures are never converted into successful output.

## Job actions, bulk operations, and retry overrides

Single-job `cancel` and `retry` target one job ID, and single-job `retry` accepts optional scheduling and resource override flags:

```sh
chef-cli job cancel <job-id> [--dry-run] [--idempotency-key <key>]
chef-cli job retry <job-id> \
  [--pool-id <pool-id>] \
  [--profile-id <profile-id>] \
  [--priority <n>] \
  [--cpu-millis <n>] \
  [--memory-bytes <n>] \
  [--disk-bytes <n>] \
  [--budget-id <budget-id>] \
  [--expected-dispatch-mode <shadow|canary|live>] \
  [--dry-run] [--idempotency-key <key>]
```

Bulk `cancel` and `retry` target either an explicit `--ids` list or filter flags (`--state`, `--tenant-id`, `--repository-id`, `--pool-id`) with optional `--cursor`, `--limit`, and `--reason`. Filter-based mutations require `--yes` (or `--dry-run` for a read-only preview); single-job retry override flags (`--profile-id`, `--priority`, `--cpu-millis`, `--memory-bytes`, `--disk-bytes`, `--budget-id`) apply only to single-job retry:

```sh
# Preview a filter-based bulk cancel without persisting
chef-cli job cancel --pool-id <pool-id> --state running --limit 50 --dry-run

# Execute a filter-based bulk cancel or retry (requires --yes)
chef-cli job cancel --pool-id <pool-id> --state running --limit 50 --reason "pool incident" --yes
chef-cli job retry --state failed --tenant-id <tenant-id> --limit 25 --reason "fix deployed" --expected-dispatch-mode live --yes

# Explicit job IDs bulk retry (comma-separated or repeatable --ids)
chef-cli job retry --ids job_01,job_02 --reason "rerun after fix"
```

- **Exit codes and stdout/stderr**: Bulk endpoints return HTTP 200 JSON containing a `BulkJobActionReport`. `chef-cli` always writes the raw JSON report to stdout for machine parsers (`jq`, scripts). It exits `0` when `failed == 0` (including when items are `skipped` or `already_inactive`), and exits non-zero with a stderr summary when `failed > 0`, when the HTTP 200 payload is malformed or missing required `BulkJobActionReport` fields, or when `truncated: true` is returned without a `next_cursor`. When `truncated: true` with a non-empty `next_cursor`, `chef-cli` prints a concise stderr resume hint with `--cursor <next_cursor>`.
- **Replay safety (`--idempotency-key`)**: Cancel commands derive deterministic `cli-cancel-*` / `cli-bulk-cancel-*` keys when `--idempotency-key` is omitted, while retry commands generate random `cli-retry-*` / `cli-bulk-retry-*` keys. On non-dry-run transport errors, body-read errors, retryable HTTP statuses (`408`, `429`, and `5xx` except `501` and `505`), malformed or incomplete 200 bulk JSON, truncated bulk reports missing `next_cursor`, or stdout write failures, `chef-cli` prints the generated `--idempotency-key` replay hint on stderr so operators can retry safely without creating duplicate jobs. `--dry-run` requests and non-retryable `4xx` / `501` / `505` responses omit the replay hint.


## Bridge admission smoke

```sh
chef-bridge validate-canary --policy <canary-policy.json>
chef-bridge dispatch-admission --policy <canary-policy.json> --payload <workflow_job.json> --endpoint <control-plane-url>
```

`dispatch-admission` is the real admission path, not a dry-run: it accepts a normalized `workflow_job` admission payload only when action and status are exactly `queued` and positive `workflow_job.id`/`run_id`/`run_attempt` plus exact lowercase `workflow_job.head_sha` identity are present, then posts the selector's explicit canonical entity mapping to `POST /v1/control/jobs`. A bare `CHEF_CONTROL_ENDPOINT` such as `http://127.0.0.1:8080` is canonicalised to that path; an explicit endpoint path is preserved for proxies. `dispatch-dryrun` remains the non-mutating compatibility probe. A 2xx response is accepted as evidence only when it contains a canonical job id; a malformed success response exits nonzero as `admission_response_invalid` because the idempotent admission may already be committed and must be reconciled before it is treated as proven.

Before real admission the bridge reads `GET /v1/control/policy` on the same canonical control-plane path shape and refuses the POST when its active `dispatch_mode` differs from the bridge policy. The admission POST also carries `expected_dispatch_mode`; the control plane checks that value against the active-policy snapshot used for admission and rejects a mismatch before persisting the job. Explicit proxy paths must therefore preserve the canonical `/v1/control/jobs` suffix; otherwise the policy endpoint cannot be proven and admission fails closed. Redirect responses are never followed, so a redirect is an admission rejection rather than a token-bearing request to another origin. The control-plane authorization boundary intentionally accepts an admission `control:write` credential for this single policy GET because the preflight is required for a safe POST; that exception does not authorize the writer to read jobs or other control-plane resources.

## Bridge webhook ingress

```sh
chef-bridge serve-webhook \
  --policy <canary-policy.json> \
  --listen <host:port> \
  --path /github/workflow_job \
  --webhook-secret-file <secret-file> \
  --read-timeout <dur> \
  --write-timeout <dur> \
  --idle-timeout <dur> \
  --control-timeout <dur> \
  --shutdown-timeout <dur> \
  --endpoint <control-plane-url>
```

Optional direct source-event admission for private/internal repositories adds:

```sh
  --direct-trigger \
  --github-api-url <github-api-url> \
  --github-token-file <github-token-file> \
  --route-inventory <ci-runners/inventory/workflow-routing.json> \
  --classifier-command <ci-runners-classifier-wrapper>
```

`serve-webhook` is the verified ingress form of the same admission path: the raw body is authenticated with `X-Hub-Signature-256` before parsing, the delivery id comes only from `X-GitHub-Delivery` and must be an exact lowercase GitHub delivery UUID, and events outside the enabled set are skipped without a control-plane POST. The exact path, listen address and all timers are explicit deployment input. `--read-timeout` bounds request header/body reads, `--control-timeout` bounds the complete upstream admission budget (including direct source ref/tree resolution), and `--write-timeout` is the response-write budget; the server reserves read plus control time inside Go's write deadline so a slow valid upload cannot consume the entire response budget before admission starts. Offline/canary `workflow_job` payload `delivery_id` remains an opaque legacy correlation field rather than transport proof; only signed ingress `X-GitHub-Delivery` headers are UUID-validated. A retry may intentionally repeat the same canonical POST because the stable repo/run/job/attempt or repository-name/exact-repository-id/source/ref-or-pull/execution-head/workflow/job idempotency key, not process memory, is the duplicate barrier; for pull_request admission that execution head is the exact merge commit SHA, not merely the candidate branch head. The policy file is validated at startup and re-read/validated for each delivery so a rollback does not wait for process memory to age out; deploy policy changes with an atomic file replace, because an unreadable or invalid policy fails closed without a control-plane POST. TLS termination, GitHub webhook subscription configuration and fleet placement remain deployment concerns outside this binary contract.

Direct trigger scope is deliberately narrow: schema `1.3` selectors may bind signed `push` events and same-repository `pull_request` actions `opened`/`reopened`/`synchronize`/`ready_for_review`, plus an `edited` action only when exact nonzero `changes.base.ref.from`/`changes.base.sha.from` provenance proves a base retarget, to explicit artifact/cache-free local workloads in private/internal repositories only. Exact lowercase GitHub delivery UUID provenance is required. Exact `OWNER/REPO` source identity, positive repository id, matching outer/nested pull-request numbers, scope-authoritative visibility and boolean privacy provenance are required; visibility/public-private consistency is validated exactly, and public scope is rejected before resolver or control-plane calls. For pull_request payloads the base repository name and id must exactly match the webhook repository, a same-name head repository with a conflicting id is payload-invalid, and forked or missing head metadata remains blocked. A `push` must target an exact branch ref under `refs/heads/` (tag and other non-branch refs are invalid rather than CI branch candidates) and carry exact `before`, `after`, presence-exact `forced`/`deleted` booleans plus `head_commit.tree_id`; a deleted branch push is valid non-executable lifecycle evidence and is skipped rather than admitted. The carried tree is only input evidence. A `pull_request` carries exact pull number, head ref plus head SHA, and presence-exact `draft`/`merged` booleans; root and object numbers must not conflict. Lifecycle booleans must agree with the signed action/state: `ready_for_review` cannot be draft, `converted_to_draft` must be draft, and merged evidence is invalid for non-closed actions. In both cases the bridge first re-reads the current exact branch head through the authenticated GitHub API and rejects a stale source event, then resolves the exact commit tree through the same authenticated API before admission and rejects a mismatch. `pull_request` lifecycle actions are classified before admission: title/body-only edits and non-source actions are ignored; malformed or zero previous-base retarget provenance is payload-invalid; `converted_to_draft` and `closed` are control-plane cancellation signals, never executable admissions. For those two signals Smart scans canonical Jobs whose exact impact carries the same positive GitHub repository id plus pull-number, revision-bound PUTs active `queued`/`dispatching`/`running`/`reconciling` jobs to `cancelled` under If-Match, and reports scanned/matched/cancelled/already-inactive counts without resolving the now possibly absent merge ref. A validated base-retarget `edited` performs the same cancellation first and only then revalidates the new exact merge context for possible readmission. This propagation reuses the existing cancellation obligations for claimed/running attempts, but the bridge scan is not a distributed total-order lock against delayed independent admissions; control-plane-native lifecycle state remains the remaining exact ordering boundary. Direct admissions use the same control-policy preflight and `expected_dispatch_mode` POST evidence as `workflow_job` admission; a dispatch-mode mismatch blocks before commit-tree resolution or job POST. Missing or malformed head/tree/event provenance fails closed without a control-plane POST. The selector must declare an admission mapping with `jit_ephemeral` handoff; external-ci, http-burst and cd are invalid for this local evidence path. The selector declares `workflow_path`, `job_id`, a portable single-line selector command, platform, lockfile digest, dependency closure and scan freshness as Class-C data. Before admission the bridge reads that workflow file at the immutable head through the authenticated GitHub contents API, verifies the returned blob SHA against the pinned classifier output and parses the bounded YAML fail-closed. The selected job must contain exactly one single-line `run` step equal to the selector command. Smart then derives every portable `run` step in that job in YAML order and makes the deterministic isolated shell sequence the canonical impact command. Portable run steps may use only benign `name` plus exact literal shell `run` content without GitHub expressions and without textual shell references to GitHub Actions/runner runtime state (`$GITHUB_*`, `$RUNNER_*`) or script-path identity (`$0`, `$BASH_SOURCE`); even quoted or escaped occurrences fail closed because eval, nested shells and command substitution make quote-safety unproven without full shell semantics, and Smart does not emulate those values. Omitted `shell` follows GitHub's non-Windows default form `bash -e <script-file>` with fallback to `sh -e <script-file>` when bash is absent; exactly `shell: bash` uses `bash --noprofile --norc -eo pipefail <script-file>`; every other shell value fails closed. `working-directory` is supported only as an exact portable checkout-relative path made of non-empty ASCII alphanumeric/`_`/`-`/`.` segments, without absolute paths, dot segments, parent traversal, expressions or whitespace. Workflow, job and step `env` mappings may contain only conventional literal scalar variables; step values override job values and job values override workflow values exactly. Smart supplies the unambiguous portable default `CI=true` for each run step and forbids overriding it. Expressions, non-string scalars, malformed names and overrides of `PATH`, `CI`, GitHub/runner runtime variables or Smart-controlled home/cache/temp/shell state fail closed. `uses` is limited to exactly one exact full-commit pinned `actions/checkout` step which must explicitly set `persist-credentials: false` as its only input, because exact repository materialization already owns checkout and does not persist credentials. That checkout step must precede every portable run step; missing checkout, duplicate checkout or a run step before checkout blocks because Smart otherwise cannot distinguish GitHub's initially empty workspace from its materialized exact checkout. Missing or duplicate selector matches, malformed YAML, aliases, expressions in any run script, non-canonical workflow paths, unsupported job/workflow execution configuration, unsupported step keys, unpinned/non-checkout actions or other `uses` inputs block without a control-plane POST. Smart writes each exact script to a fresh temporary file, executes it from the exact fresh checkout as an ordered independent process in the exact shell form for that step, removes that file after the step and stops at the first failing step. A portable `working-directory` is applied in a subshell before that shell process starts, so the child begins in that directory and the mutation does not leak into later steps. This is exact portable multi-step job execution evidence, not full GitHub Actions workflow graph semantics. `workflow_job` remains the compatibility/parity input for public or post-billing GitHub Actions, not the migration trigger for billing-stopped private repositories. Direct admission additionally requires the ci-runners workflow-routing inventory as read-only deployment input: the repository must have exactly one `active_proven` route and its `trust_class` must equal the selector admission trust tier. No route, an unproven route or multiple active routes block fail-closed. Smart consumes that contract for trust/admission evidence only; ci-runners remains the owner of route/trust inventory and Smart remains the owner of canonical job materialization, leases, dispatch and execution. Direct admission also requires `--classifier-command`, an explicit absolute-path adapter command invoked as `<command> --repository <owner/repo> --head-sha <sha> --tree-sha <sha>`. The wrapper owns execution of the ci-runners exact workflow classifier and must print a bounded `READ_ONLY_EXACT_WORKFLOW_CLASSIFICATION_NO_ADMISSION` report for the same repository/head/tree. Smart validates provenance, OBSERVED status, `admission_ready:false` and downstream control markers; it does not duplicate the classifier logic. The selected workflow/job must exist exactly once, be a static-selector JOB and carry a complete clean lane-independent capabilities object for this artifact/cache-free local scope: exact JOB_EXPLICIT or WORKFLOW_EXPLICIT permission_resolution with permission_scope_unknown false, no write permissions, environment, secret references or inherited secrets, deploy/host-control or sudo/docker language, Actions artifact dependency or provenance attestation. UNKNOWN_REPOSITORY_DEFAULT and INVALID_EXPLICIT_PERMISSIONS are never treated as read-only proof. The original YAML lane is evidence rather than the Smart execution lane, so GITHUB_HOSTED and MISSING_SCALE_SET_GROUP are allowed as informational original-lane markers for a clean migration candidate; every other finding remains fail-closed. The workflow must explicitly carry the concrete source event and homogeneous execution semantics: push requires EXACT_SOURCE_EVENT and same-repository pull_request requires CANDIDATE_MERGE_EVENT; mixed or unknown semantics block. pull_request_target is TRUSTED_BASE_EVENT and is never ordinary candidate execution. A classifier report without that per-job capabilities object is incomplete capability coverage and fails closed. Classification remains input evidence only; freshness, capacity routing, lease fencing, execution and distinct local evidence stay downstream in Smart.


Workflow event, branch and path filters are bound to the same immutable workflow blob before admission. Only unambiguous portable forms are supported: scalar/sequence/mapping `on` for the concrete event, exact branch names in `branches` or `branches-ignore`, and exact file paths or literal recursive `<directory>/**` prefixes in `paths` or `paths-ignore`. Exact documented pull_request activity `types` are evaluated against the signed action; when no `types` filter exists, GitHub's default `opened`/`synchronize`/`reopened` activity set is enforced for webhook events. Because Smart direct-source admission covers executable source context rather than general cleanup workflows, only `opened`, `reopened`, `synchronize`, `ready_for_review` and validated base-retarget `edited` can admit; other activities remain ignored even if a workflow names them. Glob branches or paths, negative path patterns, unsupported activity names, and combined include/ignore path forms fail closed instead of approximating GitHub semantics. GitHub does not evaluate path filters for tag pushes, so a tag-scoped `push` has no compare-file requirement; a tag push with any branch filter does not admit. A paths-filtered signed or normalized `pull_request` requires exact event `base_sha` provenance and uses that base plus immutable head in an authenticated three-dot compare; a paths-filtered `push` requires non-zero exact `before` provenance and uses the authenticated `before...after` compare, with diverged compare relations fail-closed because force-push filter semantics cannot be bound exactly. Polling discovery is a current-state input rather than a historical event, so a pull-request candidate without event `base_sha` may use the authenticated current pull-request file list; default-branch discovery has no exact `before` evidence and therefore fails closed for paths-filtered push workflows. The same current-state input cannot prove which pull_request activity fired, so explicit pull_request `types` filters fail closed for polling; only unfiltered workflows may use the exact current head/tree/base reconciliation input. Missing, malformed, duplicate, renamed, truncated or negative-matching file evidence never produces a control-plane POST. The resolver credential therefore needs repository content read access plus pull-request read access when current-state pull-request file evidence is required; workload execution still receives no resolver credential.

## Polling-discovery admission

```sh
chef-bridge dispatch-discovery   --policy <canary-policy.json>   --discovery <ci-runners-discovery.json|->   --github-api-url <github-api-url>   --github-token-file <github-token-file>   --route-inventory <ci-runners/inventory/workflow-routing.json>   --classifier-command <ci-runners-classifier-wrapper>   --control-timeout <dur>   --endpoint <control-plane-url>
```

ci-runners owns the read-only discovery scan and route inventory. Smart does not implement that scan or duplicate the repository/route SSOT; this command only consumes a supplied `READ_ONLY_SOURCE_DISCOVERY_NO_ADMISSION` report. Contract decision: discovery command exit status is authoritative transport health for admission polling. Even a complete parseable JSON report emitted with a nonzero exit is not consumed; incomplete coverage must fail the cycle rather than silently narrow admission/cancellation visibility. The report is a current-state observation, not proof of a new event: Smart deduplicates inside the report by repository, source type, ref or pull number and exact head SHA, while durable control-plane idempotency keys dedupe repeated polls. A default-branch observation is materialized only as direct push intent and a same-repository pull-request head only as direct pull_request intent; no webhook delivery or opened/reopened/synchronize lifecycle action is fabricated. Incomplete coverage, missing downstream control markers, inconsistent repository/candidate summary evidence, missing exact positive repository/head/base ids, inconsistent repository visibility/privacy metadata, inconsistent `base_repository_exact` evidence, missing exact draft booleans or head refs, unresolved trees, fork or unknown heads fail closed. Every eligible candidate still passes the same authenticated exact-tree readback, route trust match, exact-head workflow trust/capability classification and source-event semantics as signed webhook ingress before any control-plane POST. Freshness is repeated immediately before execution by the runner.

The explicit mesh/archive consumption form uses the same execution binding for one exact envelope:

```sh
chef-bridge dispatch-source-queue   --policy <canary-policy.json>   --queue <direct-source-queue-envelope.json|->   --github-api-url <github-api-url>   --github-token-file <github-token-file>   --route-inventory <ci-runners/inventory/workflow-routing.json>   --classifier-command <ci-runners-classifier-wrapper>   --control-timeout <dur>   --endpoint <control-plane-url>
```

This consumes either the stronger raw-archive envelope or the normalized `github-ingress-v1` edge envelope through the strict decoder, then executes the same authenticated freshness/tree/classification/control-plane admission path as webhook and polling ingress. It is a bounded operator consumption primitive for archived input, not a background queue consumer or production mesh activation.

The supervised activation form repeats that same consumer without overlapping cycles:

```sh
chef-bridge poll-discovery \
  --policy <canary-policy.json> \
  --discovery-command <ci-runners-discovery-wrapper> \
  --github-api-url <github-api-url> \
  --github-token-file <github-token-file> \
  --route-inventory <ci-runners/inventory/workflow-routing.json> \
  --classifier-command <ci-runners-classifier-wrapper> \
  --interval <dur> \
  --discovery-timeout <dur> \
  --control-timeout <dur> \
  --max-consecutive-failures <n> \
  [--max-cycles <n>] \
  --endpoint <control-plane-url>
```

`--discovery-command` must be an exact absolute executable wrapper path and is invoked directly, never through a shell and never with Smart-invented arguments; any ci-runners arguments or credentials remain inside that operator-owned wrapper. The wrapper must emit exactly one discovery report on stdout. Smart bounds that stdout, discards wrapper stderr instead of treating it as evidence or copying it into cycle output, removes inherited credential-like variables (including token, secret, password, key, credential and auth names) from the wrapper environment, and kills the wrapper process group when `--discovery-timeout` expires. Each fresh polling cycle first reconciles pull_request lifecycle absence before admission: Smart scans canonical control-plane jobs and cancels active jobs only when the job carries the same positive exact GitHub repository id as a repository completely observed in that fresh report and the pull request is either absent from that complete coverage or present as an exact draft. Open non-draft pull requests are never cancelled by reconciliation; contradictory or legacy repository identity is recorded as ambiguous evidence and is never cancellation authorization; repositories outside the fresh complete coverage are untouched. Reconciliation evidence is emitted in the machine-readable admission report with exact reason/result per cancelled or already-inactive job, and a reconciliation scan/cancellation failure blocks that cycle admission fail-closed. The polling control-plane credential therefore needs both job-read and admission-write authority; write-only admission credentials cannot scan lifecycle state and fail closed. Each cycle then uses the same admission path as `dispatch-discovery`. Cycles are serialized, so a slow scan cannot overlap the next admission cycle; `--interval` is the nominal start-to-start spacing and an overrun simply starts the next cycle immediately. `--max-cycles` is the bounded rehearsal/supervisor-probe form; zero means continue until SIGTERM/SIGINT. Command, malformed-report or admission failures are emitted as machine-readable `chef.bridge.discovery_poll_cycle` JSONL records and count toward `--max-consecutive-failures`; the command never fabricates a missing report as success. A bounded `--max-cycles` rehearsal exits nonzero if any of its cycles failed; an unbounded run reports those failures in JSONL but still treats a later clean SIGTERM/SIGINT as a clean stop unless the consecutive-failure threshold was reached. This is an activation primitive only: host placement, systemd/supervision and production enablement remain separate deployment authority.

The existing ChefFactory event-mesh edge/queue is a convergence candidate rather than a parallel ingress. `dispatch-source-queue` is the explicit bounded archive/envelope consumption path for those inputs; it is not a background queue consumer and does not claim Cloudflare production activation. Queue/archive direct-source evidence uses the same exact lowercase GitHub delivery UUID boundary as signed ingress. Smart supports two strict input shapes. The strongest is `ci03-direct-source-queue/v1`: exact event type and delivery id, exact push or pull_request provenance, validated edge-HMAC evidence, and a raw archive reference whose digest equals the verified raw-body digest. Smart also recognizes the existing `github-ingress-v1` normalized event emitted by `chefgroep-egress-dispatcher` after the exact direct-source contract expansion: `github.push` carries exact repository/ref/before/after evidence, presence-exact `forced`, positive `repository_id`, exact scope-authoritative `repository_visibility` and boolean `repository_private` provenance, with visibility/privacy consistency required. The edge validates raw `deleted`/`forced` before enqueue and filters deleted branch pushes out of the code-change mesh, so normalized mesh push evidence carries `forced` but no executable deletion intent; raw archived deletion evidence remains a non-executable lifecycle skip. `github.pull_request` additionally carries exact number/action/head SHA/base SHA/head ref/base ref, presence-exact `draft`/`merged`, numeric head/base repository ids that must equal `repository_id` for the same-repository scope, and same-repository equality evidence. Within `github-ingress-v1`, a normalized pull_request `edited` event is itself the edge-validated base-retarget signal even though the normalized payload does not repeat `changes.base`; `converted_to_draft` and `closed` are lifecycle cancellation signals, never executable admissions. Mesh action/boolean consistency is fail-closed even without a normalized `state` field: `ready_for_review` cannot be draft, `converted_to_draft` must be draft, and merged evidence is invalid for non-closed actions. That normalized event is source evidence only, not admission: Smart requires exact envelope/idempotency/correlation consistency, rejects fork or inconsistent repository identity, treats `github.pull_request_target` as trusted-base evidence that is never candidate execution, and still re-reads current branch head plus exact commit tree before admission and repeats freshness before execution. No background queue consumer, Cloudflare mutation or production activation is implemented here.


The bridge does not publish success evidence at admission time. Local CI evidence is projected only after canonical terminal execution by `publish-local-evidence`:

```sh
chef-bridge publish-local-evidence \
  --control-url <control-plane-base-url> \
  --telemetry-url <telemetry-plane-base-url> \
  --github-api-url <github-api-url> \
  --github-token-file <github-checks-token-file> \
  --cursor-file <durable-cursor-file> \
  --lease-key worker:smart-ci-evidence:projection \
  --lease-holder-id <unique-projector-instance-id> \
  --lease-ttl <lease-ttl> \
  --lease-renew-interval <renew-interval> \
  --max-events 500 \
  --http-timeout 10s
```

The projector consumes canonical `attempt.completed` telemetry events with a durable versioned cursor, re-reads the canonical job through the control plane and publishes exactly one `local/smart-ci` check-run per job/attempt through deterministic remote `external_id` dedupe. Canonical event ids are deterministic content hashes rather than insertion-ordered identifiers, so an event-id cursor cannot prove that a later completion was not inserted behind it. A timestamp-only high-water cursor is also inexact because distributed writers can have clock skew. Each pass therefore scans the bounded complete telemetry history from the beginning, orders it deterministically by `created_at` plus id, and stores a JSON cursor containing every canonical event id whose final disposition is known. The cursor is persisted once only after every newly visible event has a final disposition; a crash before persistence replays history and relies on exact remote external-id dedupe. A legacy canonical event-id cursor is conservatively reprocessed once as an empty cursor; malformed cursors, duplicate event ids, noncanonical event evidence and history larger than `--max-events` fail closed before mutation. The projector requires exact direct-source impact plus a valid executor digest, never publishes raw logs, never uses a required-check context and never converts missing/legacy evidence into success. Transport, control-plane, GitHub, duplicate or collision failures stop before the cursor advances; permanent legacy/unpublishable evidence is counted as skipped without mutation. The command is one bounded projection pass, not a scheduler or admission source; production operation requires an explicit deployment supervisor and is outside this repository slice. The complete-history scan and processed-id cursor are correctness-first rather than an atomic cluster snapshot or a scalable long-term history index.

Before scanning telemetry, the projector acquires a control-plane worker lease through `POST /v1/control/exclusive-leases/acquire`. Fence allocation and lock ownership are atomic in Valkey rather than a client-side scan-then-create sequence. The projector renews with `POST .../renew`; renewal failure cancels the batch before further mutation. `--lease-ttl` must exceed `2 * --http-timeout + --lease-renew-interval`: acquisition and the first renewal are each bounded network mutations, so a shorter TTL can expire before the first renewal even when every individual request succeeds. At the end it uses `POST .../release`, which removes the current-state lease entity through the journaled delete path and releases the Redis lock, so the next one-shot reconciliation pass does not need to wait for TTL expiry. Redis retains the monotonic fence independently; the mutation journal/outbox remain the audit evidence. A process crash still fails closed through TTL expiry. The lease cannot recall a GitHub request that is already in flight at the exact loss boundary, so post-create duplicate/collision readback remains mandatory defense-in-depth; the lease does make concurrent projector admission itself fail closed instead of relying on deployment discipline.

Run the projector as a separate control-plane service identity, never inside the workload execution environment. Its control-plane credential must have exactly the evidence projection needs (`control:read control:lease:worker` in this repository’s local scope model) and be distinct from the direct/webhook admission writer credential (`control:write`; `poll-discovery` uses the broader reconciliation credential documented above) and deploy-lease administrator (`control:lease:deploy`); the direct-source rehearsal probes the read-only and write boundaries fail-closed. The lease holder id must be unique for every projector process invocation. The GitHub credential must be a least-privilege Checks-writing installation/token scoped to the intended repositories; it is read only by the projector process and is never part of runner `--exec-env-allow`, workload env, check output or logs. Review output remains COMMENT-only and independent review requirements are unchanged.

## Controlled-repeat shadow measurement admission

```sh
chef-bridge repeat-shadow-measurement \
  --control-url <control-plane-base-url> \
  --job-id <canonical-source-job-id> \
  --measurement-id <stable-lowercase-measurement-id> \
  --repeats <1-10> \
  --http-timeout 10s
```

Use this only as an explicit shadow measurement operation. The command requires the live control-plane policy to be exactly `dispatch_mode=shadow` plus `dedupe_policy=none` (other impact-dedupe policies can merge or supersede queued repeats and silently reduce measurement evidence), re-reads the exact source job, and fail-closed requires schema-v1 canonical direct-source impact evidence plus `jit_ephemeral` handoff before posting bounded repeat copies. Every repeat preserves tenant/pool/source/profile/priority/trust/handoff/estimated-units/resources/budget and the full canonical impact evidence and identity while using deterministic idempotency keys `controlled-repeat:<source-job-id>:<measurement-id>:<index>`; retrying the command therefore converges instead of multiplying measurement admissions. If workflow concurrency admits only one non-terminal holder, a later repeat can fail closed while an earlier repeat is still active; execute or wait for terminal completion and rerun the same command so the stable keys resume convergently. The POST carries `expected_dispatch_mode=shadow`, and the full response is decoded and compared against all source admission fields and the exact full canonical impact. Response truncation, policy mismatch, invalid source evidence, admission rejection and canonical mismatch are terminal machine-readable failures. The local control credential needs both control read and write scopes because the command must validate policy/job evidence and submit admissions; keep it outside workload execution. The command does not execute or wait for jobs: runner execution, terminal telemetry and `project-parity-evidence` remain the only execution/measurement evidence path. It does not weaken normal webhook/direct-source dedupe and is not production activation or incumbent parity evidence.

## Orchestrator parity evidence projection

```sh
chef-bridge project-parity-evidence \
  --control-url <control-plane-base-url> \
  --telemetry-url <telemetry-plane-base-url> \
  --cohort <ci03-shadow-cohort.json> \
  --output <orchestrator.jsonl> \
  --stability-min-runs 2 \
  --window-start 2026-01-01T00:00:00Z \
  --window-end 2026-01-02T00:00:00Z \
  --max-events 10000 \
  --http-timeout 10s
```

This read-only projection pass scans bounded telemetry history, filters it to the required half-open `[--window-start,--window-end)` measurement window before job lookup, re-reads canonical jobs and writes orchestrator JSONL for `parity-report` atomically and never replaces an existing output file; use a fresh evidence path per projection run. It requires exact direct-source terminal duration, budget usage, log completeness and executor/source-event evidence, then validates the projected records against the cohort minimums, required event types, injections and exact per-input required-gate coverage before writing output. Artifact-free jobs project as `artifact_mode=logs-only` with empty hashes, cache state `disabled`, injection `none` and exact `runner_budget_seconds_microunits_v1` budget-second cost micro-units. Stability is `unknown` unless repeated substantive terminal outcomes in the scanned history satisfy the explicit `--stability-min-runs` policy; ordinary admission dedupe means organic repeats are not expected, so controlled-repeat execution evidence must come from the explicit shadow measurement operation above. The telemetry scan is paginated rather than an atomic cluster snapshot, so use a closed or externally quieted measurement window until that control-plane snapshot exists. The projector currently accepts only exact `push` inputs; pull_request and merge_group are not approximated because merge-ref/input freshness is not yet proven. It does not execute workloads, mutate GitHub, publish checks or substitute for the incumbent evidence projector.

## Local direct-source evidence rehearsal

```sh
go test -race -tags=integration ./tests/integration/node \
  -run '^(TestLocalDirectSourceEvidenceEndToEnd|TestLocalPullRequestDirectSourceEvidenceEndToEnd|TestLocalDiscoverySourceEvidenceEndToEnd|TestLocalDiscoveryPullRequestSourceEvidenceEndToEnd)$' -count=1 -v
```

These integration rehearsals use real `chef-server`, `chef-runner` and `chef-bridge` processes with a real ephemeral Valkey. Signed `push` and same-repository `pull_request` webhooks enter the real `chef-bridge serve-webhook --direct-trigger` process in separate scenarios; two further scenarios consume exact ci-runners read-only discovery reports for a default branch and a same-repository pull_request through real `chef-bridge dispatch-discovery` without Smart polling or fabricated webhook delivery identity. Each ingress loads file-based direct-trigger policy and ci-runners route inventory, executes the exact-head classifier wrapper, performs authenticated current-branch/tree readbacks against the bounded fake GitHub API and posts the canonical impact job to the real control plane. Each scenario first proves that a stale source head is fail-closed with no extra control-plane job; the discovery scenarios additionally repeat the same report and prove convergence on the same canonical job/idempotency key. The pull-request polling rehearsal then moves the exact branch and merge refs to a newer head and proves the fresh admission atomically supersedes the stale non-terminal predecessor while preserving the active replacement with exact changed merge/tree provenance. The real runner then materializes and executes the exact git head/tree, canonical terminal evidence with an executor digest appears, and the real publisher projects it into the same bounded fake GitHub API as additive `local/smart-ci` evidence. Resolver, Checks, control-plane admission-write and control-plane evidence-projection credentials are separate test tokens; the rehearsal proves the write credential cannot read jobs, the read-only credential cannot mutate jobs or acquire the worker lease, and the scoped evidence credential can project without job mutation. The second publisher pass proves deterministic external-id convergence without creating duplicate remote evidence. `TestWorkerLeaseControlPlaneConcurrentAcquireEndToEnd` separately proves concurrent atomic acquisition, fail-closed contenders, explicit release and monotonic fence progression against real Valkey. It is artifact/cache-free local end-to-end evidence only: the git remote is a local authenticated TLS smart-HTTP fixture and the Checks API is fake, so it is not a deployed private GitHub chain, not production activation and not artifact/parity completion.

A separate opt-in live rehearsal, `TestLivePrivateGitHubDiscoveryEvidenceEndToEnd`, uses the same real Smart processes against the real private `GroepOnline/chefgroep-auth` GitHub repository and the pinned ci-runners route inventory/classifier. Its harness must supply exact current PR head/tree/workflow-blob identity and a least-privilege token file; the execution installation token used for the proven rehearsal had exactly `contents:read` plus `metadata:read`, while a separate outside-execution resolver token with `metadata:read` plus `pull_requests:read` resolved PR metadata. Evidence publication deliberately remains inside the bounded fake Checks API, so the live rehearsal performs GitHub reads and local execution but no GitHub mutation. It is not production activation, a queue consumer, a polling daemon, artifact support or parity completion.


## System toolchain capability registration

```sh
chef-cli register-toolchains <system-id> \
  --endpoint <control-endpoint> \
  --toolchains node,python,uv \
  --probe-timeout 5s \
  --dry-run

chef-cli register-toolchains <system-id> \
  --endpoint <control-endpoint> \
  --toolchains node,python,rust,go,uv \
  --rust-components clippy,rustfmt \
  --probe-timeout 5s
```

Run this command on the target execution host with the same `PATH` the runner will use. It probes the exact portable toolchain commands (`node --version`, `python --version`, `rustc --version`, `go version`, `uv --version`), accepts only exact numeric `major.minor.patch` readbacks, and stores canonical `toolchain_capabilities` with exact probe output and UTC probe time on the existing System through `GET` + `If-Match` `PUT`. For Rust, `--rust-components` is explicit operator input: each declared `clippy` or `rustfmt` component is probed exactly (`cargo clippy --version` or `rustfmt --version`) and stored as first-line component evidence; omitting the flag registers no component capability rather than assuming one. The command replaces the System toolchain capability set with the explicitly selected probe result: omitting a toolchain withdraws that declaration rather than leaving unprobed evidence behind. Malformed, partial, missing or polluted probe output fails closed before mutation; `--dry-run` exercises the same read-modify-write and control-plane validation without persisting. Registration is provisioning evidence, not execution permission: admission still requires the normal policy and trust path, ILB only matches exact declared requirements and component evidence, and the runner repeats the version and component probes immediately before execution. If the registered host or `PATH` drifts, that runtime readback fails closed instead of executing with the wrong toolchain.

## Runner job-impact derivation

```sh
chef-runner --run-attempt <attempt-id> \
  --derive-job-command \
  --timers-file configs/bootstrap/platform-policy.json \
  --workspace-root <absolute-workspace-root> \
  --git-base-url <https-or-file-remote-base> \
  --git-ca-file <absolute-ca-bundle-for-https> \
  --repo-materialize-timeout-ms <ms> \
  --toolchain-probe-timeout-ms <ms> \
  --exec-env-allow PATH[,VAR...] \
  --node-endpoints <control-endpoints> \
  --system-id <system-id> \
  --token-file <node-jwt-file> \
  --cpu-millis <cpu-millis> \
  --memory-bytes <memory-bytes> \
  --disk-bytes <disk-bytes> \
  --available-slots <slots>
```

For private repositories over HTTPS, the runner no longer accepts a static `--git-token-file`; instead it requests a single-repository, lease-bounded installation token from Plane 2 via `POST /v1/node/attempts/{attId}/credentials` (authorized by `Source.secret_ref` and `ExecutionProfile.allowed_secret_refs`, and revoked on attempt completion or lease expiry). For a private CA or enterprise GitHub TLS root add `--git-ca-file <absolute-ca-bundle-file>`. The minted token and CA path are passed to git only through per-process, exact-remote-scoped environment configuration; the token is never embedded in the remote URL, written to `.git/config`, logged, or treated as evidence, and no caller `GIT_*` state is inherited. The direct-source rehearsal now materializes through an authenticated TLS smart-HTTP fixture with wrong/missing token fail-closed evidence. The same derivation mode is valid for `--run-next` and `--daemon`. Positional argv and `--derive-job-command` are mutually exclusive: positional argv remains the legacy explicit-executor primitive, while derivation binds execution to the claimed lease's canonical job impact.

Derivation is fail-closed. `GET /v1/node/attempts/{attId}/job` returns input provenance only for the live claimed/running holder and carries `job_id`, `source_id`, `profile_id`, trust tier, handoff mode and `Job.impact`; terminal, expired or foreign attempts do not expose it. The runner refuses mismatched job identity, missing impact, invalid impact and a platform other than the runner's exact `GOOS/GOARCH`. For direct-source impacts, `impact.source_event.selectors` is exact static original-lane `runs-on` evidence consumed from ci-runners classification: exactly one selector with non-empty unique labels and an explicit nullable group. Smart validates that evidence fail-closed but does not treat it as a Smart execution lane or permission. When the workflow declares `concurrency`, `impact.source_event.concurrency` carries the exactly evaluated printable-ASCII group and source-event-derived `cancel_in_progress` evidence; only deterministic `github`-context forms Smart can bind from the concrete source event are admitted, while `inputs`, `vars`, other contexts or expressions, `queue`, malformed templates and non-printable/non-ASCII groups fail closed. Evidence keeps the evaluated casing while canonical identity follows GitHub case-insensitive group semantics; control-plane enforcement is conservatively fail-closed: for each exact positive GitHub repository id plus case-insensitively normalized group at most one non-terminal Job holder may exist atomically; the mutable owner/repo display name is not occupancy identity, so same-id repository rename continuity is preserved and same-name conflicting repository ids remain isolated; because the durable occupancy key is now derived from the exact repository id, pre-identity name-keyed occupancy is not implicitly authoritative: nothing id-keyed is dispatched until the cutover drain has run and the activation marker exists (see Workflow-concurrency cutover below); conflicting admission is rejected and terminal state/delete releases the holder in the same mutation. Pending occupants are superseded atomically when a newer exact admission enters the same group; with `cancel_in_progress` the active holder is cancelled through the independent cancellation-obligation path, and without it an active collision blocks admission. `queue: max` and job-level `concurrency` remain unsupported. Distributed ordering outside the single control-plane atomic admission boundary remains an explicit non-claim. It materializes `impact.head_sha` into a fresh per-attempt workspace through the explicit git remote base, checks out that commit and proves `HEAD^{tree}` equals `impact.tree_sha` before starting work. Portable checkout depth is exact impact input: absent legacy impact keeps the depth-one default, an explicit positive `checkout_fetch_depth` bounds the fetch, and zero performs full branch/tag/history materialization. When `impact.freshness_ref` is present, it also performs an exact `git ls-remote` readback immediately before handing the prepared command to the executor; a moved, missing or malformed ref fails closed without execution. `repo-materialize-timeout-ms` and `toolchain-probe-timeout-ms` must be positive and may exceed `running_lease_ttl_ms` because the runner renews the attempt lease and sends heartbeats throughout preparation; preparation is still cancelled by the monotonic self-fence and by canonical cancellation requests, so an expired or cancelled lease cannot continue into execution.

The canonical impact command is executed exactly as `sh -c <impact.command>` in that checkout. For direct-source workflow bindings that impact command is deterministic generated evidence: an outer fail-fast shell sequence that writes each portable workflow `run` script to a fresh temporary file and invokes it as its own process in the exact default or explicit shell form, so step environment and working-directory mutations do not leak into later steps. The portable workflow lane requires `mktemp` in `PATH`; `bash` is required for explicit `shell: bash` steps, while omitted-shell steps use GitHub's bash-or-sh fallback. Execution receives only the explicit `--exec-env-allow` variables plus runner-enforced ephemeral `HOME`, `XDG_CACHE_HOME`, `GOCACHE`, `GOMODCACHE`, `GOFLAGS` (always injected with `-modcacherw` so Go module caches stay writable for cleanup; if `GOFLAGS` is included in `--exec-env-allow`, its host tokens are preserved and `-modcacherw` is appended without duplication), `TMPDIR`, `CHEF_ARTIFACT_DIR` and `GIT_TERMINAL_PROMPT=0`. Cache/home override variables such as `GOCACHE`, `GOMODCACHE`, `GOPATH`, `XDG_CACHE_HOME`, `CARGO_HOME` and `RUSTUP_HOME` are rejected in the allowlist. Direct-source workflow admission evaluates classifier event semantics for the concrete source event rather than the union of every trigger: an orthogonal `workflow_dispatch` trigger does not block a candidate `pull_request` or exact `push`, while `pull_request_target` remains trusted-base evidence only. Portable job-level `if` support is deliberately limited to a fail-closed deterministic subset: boolean/null/string literals, `github.event_name`, `github.repository`, `github.ref`, `github.event.pull_request.draft`, `github.event.pull_request.head.repo.full_name` within the already enforced same-repository boundary, `startsWith`, parentheses, `!`, `==`, `!=`, `&&` and `||`, using GitHub loose equality/truthiness. Numeric literals, indexing, relational operators, other contexts/functions, `vars`, `secrets`, `steps` and missing draft provenance remain fail-closed; an exactly false result skips only that job before portable shape validation. Portable pinned `actions/setup-node`/`actions/setup-python`, `dtolnay/rust-toolchain`, `actions/setup-go` and `astral-sh/setup-uv` steps are declarative toolchain requirements, never action emulation: only full-commit-pinned actions are admitted before the first run step. Node and Python require one exact numeric `node-version`/`python-version` input. Rust requires an exact numeric major.minor.patch `toolchain` input. Go requires either an exact numeric major.minor.patch `go-version` or the exact root `go.mod` through `go-version-file`, with `cache: false`. uv requires an exact numeric major.minor.patch `version` input with explicit `enable-cache: false`; version files, ranges, `latest`, mutable cache modes and extra inputs remain fail-closed. A Rust step may additionally declare exact comma-separated `clippy`/`rustfmt` component names; component order is canonicalized as a set in impact identity. `impact.toolchain_requirements` joins canonical impact identity, ILB rejects Systems without an exactly satisfying probed `toolchain_capabilities` entry including every required component probe, the node API binds exact version/component probe evidence in `toolchain_bindings`, and the runner repeats the exact version and component probes immediately before command start. Missing, extra, mismatched or drifting bindings fail closed. Every attempt uses a fresh workspace and removes it after execution, so artifacts, dependency caches and repository state are not reused between attempts. This is a local execution primitive, not yet a deployed private-repo chain and not commit-status evidence. Portable `timeout-minutes` is exact integer minute input: malformed, fractional, expression, non-positive or timer-range-overflowing values fail closed before admission. When present, `impact.execution_timeout_sec` is part of canonical impact identity and starts when runner-side job preparation begins; preparation/materialization and shell execution share the same monotonic deadline. Expiry completes the attempt with exit code `124` and `outcome_class=timed_out`; it never becomes success or an undifferentiated infra error.

## Workflow-concurrency cutover to the exact repository id

The durable occupancy key no longer derives from the mutable `owner/repo` display name but from the exact positive GitHub repository id:

- id-keyed (authoritative): `{tenant:ctl-job}:conc:<sha256("repository-id:<id>\x00"+lower(group))>`
- pre-identity (drain only): `{tenant:ctl-job}:conc:<sha256(lower(repo)+"\x00"+lower(group))>`

The gate is fail-closed: without the activation marker the control plane dispatches **nothing** that is id-keyed — the reconciler promotes no holder and an admitted Job stays `queued`. Admission itself keeps working. That is what makes a pre-identity name-keyed holder and an id-keyed holder of the same repository/group unable to run side by side.

Drain and activation for the control-job slot:

The preferred activation path is the startup migration boundary in `workflow-concurrency-migration.md`: after the scan proves there is no unmigrated legacy occupancy, `chef-server` atomically writes both `{tenant:ctl-job}:conc-id-migration-complete` and `{tenant:ctl-job}:conc-id-activated`. Use the manual drain procedure below only for the exact identity release before that migration boundary is deployed, or as incident recovery under the same stop-the-writers conditions. Do not treat manual activation as a substitute for stopping old writers.

1. Deploy this release with the gate closed (no marker).
2. Let every pre-identity holder reach a terminal state. Cancel or delete every non-terminal pre-identity Job that must not continue; deleting an already terminal Job is not a substitute because its occupancy has already been released. New admissions may continue: they are id-keyed and stay queued.
3. Prove that no pre-identity occupancy remains:

   ```sh
   valkey-cli --scan --pattern '{tenant:ctl-job}:conc:*' | while read -r key; do
     holder="$(valkey-cli hget "$key" holder)"
     pending="$(valkey-cli hget "$key" pending)"
     [ -n "$holder" ] || [ -n "$pending" ] || continue
     id="$holder"
     if [ -z "$id" ]; then
       id="$(printf '%s' "$pending" | jq -r '.[0].id // empty')"
     fi
     if [ -z "$id" ]; then
       echo "$key UNREADABLE_OCCUPANT"
       continue
     fi
     payload="$(valkey-cli hget "{tenant:ctl-job}:ent:$id" payload)"
     repository_id="$(printf '%s' "$payload" | jq -r '.impact.repository_id // 0')"
     group_lower="$(printf '%s' "$payload" | jq -r '(.impact.source_event.concurrency.group // "") | ascii_downcase')"
     exact_digest="$(printf 'repository-id:%s\0%s' "$repository_id" "$group_lower" | sha256sum | awk '{print $1}')"
     if [ "${key##*:conc:}" != "$exact_digest" ]; then
       echo "$key PREIDENTITY_OR_CORRUPT occupant=$id"
     fi
   done
   ```

   Any `PREIDENTITY_OR_CORRUPT` or `UNREADABLE_OCCUPANT` output blocks activation. Because occupancy keys are digests, a key listing alone is not proof: classify the key from the exact repository id and lowercase group in the occupant Job payload as above. An id-keyed key may contain queued post-cutover admissions and does not block activation. A pre-identity key must be settled through step 2, after which the key is empty.
4. Activate: `valkey-cli set '{tenant:ctl-job}:conc-id-activated' 1`.
5. The reconciler now dispatches the oldest waiting occupant per group; queued Jobs drain in FIFO order.

Rollback: `valkey-cli del '{tenant:ctl-job}:conc-id-activated'` closes the gate again. Running attempts finish through the normal lease and self-fence, and no new id-keyed dispatch starts.

## Workload catalog portable audit

```sh
chef-bridge audit-workload-catalog \
  --catalog docs/ci03/workload-catalog.json \
  --github-api-url <github-api-url> \
  --github-token-file <least-privilege-readonly-token-file> \
  --output <catalog-audit.json>
```

This read-only audit consumes the existing CI-03 workload catalog manifest and its hash-verified workload shards as migration-order input, verifies each selected record's exact source commit tree through the authenticated GitHub API, resolves the exact workflow blob at that immutable commit, and evaluates the same portable workflow execution binding used by direct-source admission. `portable_candidate` means the workflow job fits the executable artifact/cache-free shell subset and has at least one unique exact single-line selector command; the report chooses the first such command in YAML order as deterministic selector evidence. `binding_blocked` carries the first exact unsupported-shape reason, while `resolution_unverified` means exact commit/tree/blob evidence could not be proven. Portable audit rows carry exact `checkout_fetch_depth` evidence so zero/full-history and shallow bindings are distinguishable, plus declarative toolchain requirement evidence including exact Rust components when bound. The audit is not admission authorization: it does not evaluate concrete source-event semantics, trigger path/activity freshness, ci-runners route trust, capability findings, toolchain availability, fleet capacity or execution outcome, and it never mutates GitHub or control-plane state.

## Current discovery cohort audit

```sh
chef-bridge audit-discovery-cohort \
  --discovery <ci-runners-discovery.json|-> \
  --github-api-url <github-api-url> \
  --github-token-file <least-privilege-readonly-token-file> \
  --classifier-command <ci-runners-classifier-wrapper> \
  --output <discovery-cohort-audit.json>
```

This read-only audit measures the current ci-runners polling cohort instead of the stale workload-catalog snapshot. Unlike admission consumption, it accepts `PARTIAL` or `UNKNOWN` repository coverage as explicit measurement evidence, but never treats incomplete coverage as permission. For each resolved same-repository candidate Smart re-resolves exact execution provenance: current branch/tree for push and the immutable `refs/pull/<n>/merge` parent/tree binding for pull requests. It then invokes the existing ci-runners exact-head classifier adapter and evaluates concrete source-event semantics, capability coverage, exact workflow blob identity, portable run-step binding, deterministic job-level `if` evaluation and trigger filters. Same-repository pull-request candidates without exact `base_sha` provenance are invalid input, not silently approximated. `portable_candidate` means the job fits Smart's current executable artifact/cache-free subset for that exact current source state; it still says nothing about canonical runtime-entity registration, lockfile/dependency scanning, route inventory, fleet capacity, admission or execution outcome. Missing push `before` evidence stays `resolution_unverified` for paths-filtered push workflows. The command never posts to the control plane and never mutates GitHub.

## Bootstrap validation

```sh
chef-cli validate-bootstrap --schemas schemas configs/bootstrap
```

This requires an existing bootstrap directory with `platform-policy.json`, `adapter-type.json`, `pool.json`, `system.json` and `execution-profile.json`, validates every bootstrap JSON document against the complete domain schema set, rejects inconsistent policy timing invariants, and validates the cross-entity deployment contract: non-empty runner-safe `control_endpoints`, adapter/pool/profile references and isolation fit. Bootstrap files are also scanned fail-closed for hardcoded credential material; secrets must remain external `SecretRef` values, never literals. The schema directory and bootstrap directory are explicit arguments so the same binary can validate local, staging, and fleet configuration without hardcoded paths.

## ci-runners bootstrap bundle rendering

```sh
chef-cli import-ci-runners --dry-run \
  --at <explicit-utc-rfc3339> \
  --config-bundle-output <new-ci-runners-config-bundle.json> \
  <workflow-routing.json> <dynamic-ci-capacity-policy.json> <bootstrap-mapping.json>
```

This remains an offline dry-run mapper: it never writes to the control plane. The optional output is a canonical `ConfigBundle` containing deterministic adapter-type, pool, system, execution-profile and rule entities in control-plane import order. The output path must be new; the command fails rather than overwriting or following an existing file and writes it mode `0600`. Use the separate `import-config` operation below for any authorized control-plane mutation, after reviewing the exact bundle and revision precondition.

`configs/ci-runners/bootstrap-mapping.json` is the current explicit seed mapping for the ci-runners inventory. Source-proven routes map to their reviewed rollout mode (`active_proven` to `live`, `admitted_unproven` to `canary`, unproven or planned states to `shadow`) only when they resolve to an admitted source pool; every route currently quarantined to `external` has an explicit per-route `shadow` override. Every generated System remains `pending`: ci-runners route proof is evidence about the incumbent GitHub lane, not proof that Smart has a registered online execution system. The isolated `commander-general-ci` route is deliberately quarantined to `external` because the current one-System-per-profile bootstrap model cannot represent the same resource profile in both the generic and commander ARC pools without losing lane labels; do not “fix” that by silently reusing the generic lane. `vault-docker-ci` currently uses the `medium` resource envelope only as shadow-planning input; that does not claim Docker capability, privileged isolation or activation for the planned DinD lane. Runtime registration, capability proof and the separate system-activation path remain mandatory gates.

`import-config` requires an already bootstrapped control plane with an active PlatformPolicy/config revision. The rendered ci-runners bundle deliberately does not carry a PlatformPolicy and is not a first-boot writer.

## First-boot persistence

`chef-server --bootstrap-write` (or `CHEF_BOOTSTRAP_WRITE=true`) is the explicit production first-boot writer. When the control plane has no ConfigRevision, it validates the bootstrap directory, persists the deterministic bootstrap entities, projects the pending System, and initializes ConfigRevision `rev-1` last. It never overwrites an existing ConfigRevision. If a previous writer crashed, a retry may continue only byte-equal partial state; foreign or differing pre-existing entities fail startup closed. Offline-contract environment overrides are part of the effective PlatformPolicy being persisted, so the node runtime and stored control-plane policy cannot diverge at first boot. Once `rev-1` exists, later configuration evolution belongs to the normal reviewed control-plane mutation/import contract, not the bootstrap writer.

## System admission lifecycle

A pending System is admitted or rejected only through the control-plane lifecycle actions on Plane 1 (`CHEF_CONTROL_ENDPOINT`):

```sh
chef-cli system <system-id>
chef-cli system approve <system-id> --if-match rev-<reviewed-revision>
chef-cli system reject <system-id> --if-match rev-<reviewed-revision>
```

These are approval decisions, not ordinary writes: the caller needs the configured approval scope (`control:approve` in the checked-in control-plane config), while `control:write` alone is rejected. Approval transitions only a pending System to `online`; rejection transitions only a pending System to `rejected`. The required `--if-match` binds the decision to the exact reviewed System revision; a missing precondition returns 428 and a stale revision returns 412 before mutation. Both actions generate a replay-safe `Idempotency-Key` (or accept `--idempotency-key <unique-key>`) and fail closed on an illegal lifecycle state. They do not prove that a real host is enrolled, registered, healthy, capability-probed or placed; runtime registration/binding and operational placement remain separate gates. Do not use these endpoints as production activation authority without the owning rollout review.

## Registration-to-System binding

Node enrollment and binding keep strict plane separation: the runner host enrolls on Plane 2 with node credentials using `chef-runner --enroll`, while the operator inspects and approves the registration on Plane 1 (`CHEF_CONTROL_ENDPOINT`) with operator credentials using `chef-cli`.

### 1. Enroll the runner host (Plane 2)

Configure OAuth 2.1 + RFC 9449 DPoP credentials (`CHEF_AUTH_*`) as the primary authentication path (legacy static `--token-file` / `CHEF_RUNNER_TOKEN_FILE` remains supported when `CHEF_AUTH_TOKEN_URL` is unset). When `--cpu-millis`, `--memory-bytes`, or `--disk-bytes` are omitted, `chef-runner --enroll` automatically probes local Linux CPU (respecting cgroup quotas), `/proc/meminfo` (respecting cgroup memory limits), and workspace filesystem capacity while still allowing explicit CLI or `CHEF_RUNNER_*` overrides:

```sh
CHEF_AUTH_TOKEN_URL=https://auth.example.internal/oauth/token \
CHEF_AUTH_CLIENT_ID=chef-runner-host-1 \
CHEF_AUTH_METHOD=private_key_jwt \
CHEF_AUTH_PRIVATE_KEY_FILE=/etc/chef-runner/client-assertion.pem \
CHEF_AUTH_DPOP_KEY_FILE=/etc/chef-runner/dpop-signing.pem \
chef-runner --enroll \
  --node-endpoints <plane2-node-endpoints> \
  --capabilities linux,moby-rootless \
  --workspace-root /var/lib/chef-runner/workspaces \
  --request-timeout 10s \
  --node-max-response-bytes 65536 \
  --wait \
  --poll-interval 2s \
  --wait-timeout 10m \
  --write-env-file /etc/chef-runner/chef-runner.env
```

`chef-runner --enroll` generates a replay-safe `Idempotency-Key` (printed on stderr so transient network failures can be replayed safely with `--idempotency-key <key>`), submits `POST /v1/node/enroll`, and prints the `Registration` JSON to stdout. With `--wait --write-env-file /etc/chef-runner/chef-runner.env`, it polls until an operator approves the registration on Plane 1 and then atomically writes a mode `0640` env file populated with `CHEF_RUNNER_NODE_ENDPOINTS`, the bound `CHEF_RUNNER_SYSTEM_ID`, probed host capacity, and secret file paths (never raw private keys or tokens). Omit `--wait` and `--write-env-file` if you only want to submit the pending registration and print its JSON immediately.

### 2. Inspect and bind the registration (Plane 1)

`chef-runner --enroll` creates only a pending Registration. It never promotes the node or attaches capacity by itself. A reviewer lists pending registrations, inspects the candidate on Plane 1, and binds or rejects it through `chef-cli`:

```sh
chef-cli enrollment list --status pending
chef-cli enrollment <registration-id>
chef-cli enrollment approve <registration-id> --system-id <system-id> --preflight --dry-run
chef-cli enrollment approve <registration-id> --system-id <system-id> --preflight
chef-cli enrollment reject <registration-id> --if-match rev-<reviewed-registration-revision>
```

`--preflight` fetches the Registration, target System, and AdapterType from Plane 1, checks resource, capability, isolation, and `node-daemon` adapter compatibility, prints the verified `cpu_millis`, `memory_bytes`, `disk_bytes`, `capabilities`, `supported_isolation`, and reviewed revisions, and prompts for confirmation. Add `--dry-run` for a read-only check that prints the full preflight evidence and exits `0` without prompting or mutating state, or pass `--yes` for non-interactive approval after printing the reviewed revisions. Operators who already reviewed exact revisions can also approve directly with `--if-match rev-<reviewed-registration-revision> --system-revision <reviewed-system-revision>`.

Once the registration is approved and bound, activate the pending System separately with `chef-cli system approve <system-id> --if-match rev-<reviewed-system-revision>`.

These are approval decisions and require the configured approval scope, not merely `control:write`. Approval is deliberately conservative: the target System must still be `pending`, must use the `node-daemon` adapter, and must match the exact positive `system_revision` reviewed by the caller. The registration must cover the reviewed System resources and prove its capabilities and supported isolation modes. Missing or unknown evidence fails closed before mutation. Approval stores only the immutable System identity on the Registration; it does not mutate or activate the System, widen runner groups, enroll additional capacity or authorize production placement.

Binding validation is exact at decision time but does not claim a distributed cross-entity lock on the System. If the System is concurrently changed or separately approved, that transition still requires its own exact System revision precondition; the node binding itself is never production activation authority. Online scale-out for an already online System is intentionally out of scope and must be a separate contract rather than a silent rebinding or self-promotion path.

### 3. Start the runner daemon (Plane 2)

After `chef-cli system approve <system-id> --if-match rev-<reviewed-system-revision>` transitions the bound System to `online`, validate the Class-C timers policy file on the runner host before launching the daemon:

```sh
chef-runner --validate-timers --timers-file configs/bootstrap/platform-policy.json
```

#### Direct CLI launch

`chef-runner` reads every `CHEF_RUNNER_*` and `CHEF_AUTH_*` variable natively from the process environment, with explicit CLI flags taking precedence. Launch `chef-runner --daemon --derive-job-command` with OAuth 2.1 + DPoP (`CHEF_AUTH_*`) and the validated Class-C timers policy:

```sh
CHEF_AUTH_TOKEN_URL=https://auth.example.internal/oauth/token \
CHEF_AUTH_CLIENT_ID=chef-runner-host-1 \
CHEF_AUTH_METHOD=private_key_jwt \
CHEF_AUTH_PRIVATE_KEY_FILE=/etc/chef-runner/client-assertion.pem \
CHEF_AUTH_DPOP_KEY_FILE=/etc/chef-runner/dpop-signing.pem \
CHEF_RUNNER_TIMERS_FILE=/etc/chef-runner/platform-policy.json \
CHEF_RUNNER_NODE_ENDPOINTS=<plane2-node-endpoints> \
CHEF_RUNNER_SYSTEM_ID=<system-id> \
CHEF_RUNNER_CPU_MILLIS=8000 \
CHEF_RUNNER_MEMORY_BYTES=17179869184 \
CHEF_RUNNER_DISK_BYTES=107374182400 \
CHEF_RUNNER_AVAILABLE_SLOTS=1 \
CHEF_RUNNER_WORKSPACE_ROOT=/var/lib/chef-runner/workspaces \
CHEF_RUNNER_GIT_BASE_URL=<https-or-file-remote-base> \
CHEF_RUNNER_REPO_MATERIALIZE_TIMEOUT_MS=120000 \
CHEF_RUNNER_TOOLCHAIN_PROBE_TIMEOUT_MS=10000 \
CHEF_RUNNER_EXEC_ENV_ALLOW=PATH \
chef-runner --daemon --derive-job-command
```

If any required startup setting is missing or any `CHEF_RUNNER_*` integer, duration, or boolean variable is invalid, `chef-runner` fails fast on stderr (naming the offending variable) and exits with code `2`. Legacy static bearer tokens (`--token-file` / `CHEF_RUNNER_TOKEN_FILE`) continue to work when `CHEF_AUTH_TOKEN_URL` is unset. On `SIGINT` or `SIGTERM`, the daemon stops accepting new offers, drains the active attempt cleanly, and exits `0`; a second signal aborts the active attempt immediately.

#### Managed `systemd` service

For persistent runner hosts, `configs/systemd/chef-runner.service` invokes `/usr/local/bin/chef-runner --daemon --derive-job-command` directly and loads `/etc/chef-runner/chef-runner.env` via `EnvironmentFile=` without shell-expanded `${CHEF_RUNNER_*}` arguments:

1. Copy `configs/bootstrap/platform-policy.json` (or your reviewed environment policy) to `/etc/chef-runner/platform-policy.json` and verify it with `chef-runner --validate-timers --timers-file /etc/chef-runner/platform-policy.json`.
2. Use the mode `0640` `/etc/chef-runner/chef-runner.env` generated by `chef-runner --enroll --wait --write-env-file /etc/chef-runner/chef-runner.env` (or copy `configs/systemd/chef-runner.env.example` to `/etc/chef-runner/chef-runner.env`, owned by `root:chef-runner`, mode `0640`), verify `CHEF_RUNNER_GIT_BASE_URL` and derivation timeouts, and confirm `CHEF_AUTH_*` OAuth 2.1 + DPoP key paths are readable by `chef-runner`.
3. Install `configs/systemd/chef-runner.service` to `/etc/systemd/system/chef-runner.service`, reload `systemd`, and start the daemon:

```sh
sudo install -m 0644 configs/systemd/chef-runner.service /etc/systemd/system/chef-runner.service
sudo systemctl daemon-reload
sudo systemctl enable --now chef-runner.service
sudo systemctl status chef-runner.service
```

## Configuration transfer

```sh
chef-cli export-config
chef-cli import-config --file <file> --if-match rev-<revision>
```

Import remains a control-plane mutation and requires write authorization. Use `--dry-run` to validate without persisting. Host and fleet placement stay external deployment data; this CLI only validates and inspects orchestrator state.

## Local MCP server (`chef-cli mcp`)

`chef-cli mcp` exposes Smart-load-orchestra's Control and Telemetry Plane APIs over newline-delimited JSON-RPC 2.0 stdio using MCP `2025-06-18` (with server `instructions` and per-tool `readOnlyHint`, `destructiveHint`, `idempotentHint`, and `openWorldHint` annotations). Credentials are resolved through the normal CLI precedence chain (`CHEF_AUTH_TOKEN_URL`, `CHEF_AUTH_CREDENTIAL_HELPER`, `CHEF_AUTH_TOKEN`, or stored `chef-cli login` session) and are never printed to stdout or returned in structured error details.

### Preflight diagnostics (`--doctor`)

Verify endpoint reachability, credentials, `/v1/control/whoami` identity/scopes, and Telemetry Plane `/v1/telemetry/overview` connectivity before connecting an MCP host:

```bash
chef-cli mcp --doctor --endpoint https://orchestra.chefgroep.online
# With a split-plane telemetry endpoint:
chef-cli mcp --doctor \
  --endpoint https://orchestra.chefgroep.online \
  --telemetry-endpoint https://telemetry.chefgroep.online
```

`--doctor` prints a JSON report to stdout and exits `0` only when all checks pass. Non-HTTP failures return structured codes (`auth_error`, `timeout`, `network_error`, `response_too_large`, `telemetry_unavailable`, `tool_error`) with `retryable` and `hint` fields.

### Read-only triage mode (`--read-only`)

For production triage or untrusted AI sessions, pass `--read-only` so `tools/list` exposes only `ScopeRead` tools and any mutating or approval `tools/call` is rejected fail-closed with `code: "read_only_mode"`:

```bash
chef-cli mcp --read-only --endpoint https://orchestra.chefgroep.online
```

### Generate MCP host configuration (`--print-config`)

Render a ready-to-paste `mcpServers` JSON snippet without embedding secrets:

```bash
chef-cli mcp --print-config --read-only \
  --endpoint https://orchestra.chefgroep.online
```

Omit `--read-only` only when the operator intentionally authorizes mutating recovery tools (`resume_system`, `drain_system`, `test_system`, `approve_registration`, `reject_registration`, `cancel_job`, `delete_system`, `replay_dlq`, etc.); MCP hosts should prompt for confirmation whenever `destructiveHint: true`.

