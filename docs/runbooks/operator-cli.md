# Operator CLI smoke

`chef-cli` is the headless operator interface for local and fleet-deployed orchestrators. It reads the base URL and bearer credential from explicit configuration; it does not encode fleet placement, hosts, tenants, or secrets.

## Configuration

```bash
export CHEF_CONTROL_ENDPOINT=http://127.0.0.1:8080
read -rs -p 'Operator token: ' CHEF_AUTH_TOKEN
printf '\n'
export CHEF_AUTH_TOKEN
```

`--endpoint` overrides `CHEF_CONTROL_ENDPOINT` for commands that contact a server. Never write the token to shell history, bootstrap files, or committed configuration.

## Server inspection smoke

```sh
chef-cli health
chef-cli ready
chef-cli job <job-id>
chef-cli system <system-id>
chef-cli attempt <attempt-id>
chef-cli logs <attempt-id>
chef-cli enrollment <enrollment-id>
```

A non-2xx server response is an error. Authentication and authorization failures are never converted into successful output.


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

`serve-webhook` is the verified ingress form of the same admission path: the raw body is authenticated with `X-Hub-Signature-256` before parsing, the delivery id comes only from `X-GitHub-Delivery`, and non-`workflow_job` events are skipped without a control-plane POST. The exact path, listen address and all timers are explicit deployment input. `--read-timeout` bounds request header/body reads, `--control-timeout` bounds the upstream admission call, and `--write-timeout` is the response-write budget; the server reserves read plus control time inside Go's write deadline so a slow valid upload cannot consume the entire response budget before admission starts. A retry may intentionally repeat the same canonical POST because the stable repo/run/job/attempt idempotency key, not process memory, is the duplicate barrier. The policy file is validated at startup and re-read/validated for each delivery so a rollback does not wait for process memory to age out; deploy policy changes with an atomic file replace, because an unreadable or invalid policy fails closed without a control-plane POST. TLS termination, GitHub webhook subscription configuration and fleet placement remain deployment concerns outside this binary contract.

## Bootstrap validation

```sh
chef-cli validate-bootstrap --schemas schemas configs/bootstrap
```

This requires an existing bootstrap directory with `platform-policy.json`, `pool.json`, `system.json` and `execution-profile.json`, validates every bootstrap JSON document against the complete domain schema set, rejects inconsistent policy timing invariants, and validates the cross-entity deployment contract: non-empty runner-safe `control_endpoints`, pool/profile references and isolation fit. Bootstrap files are also scanned fail-closed for hardcoded credential material; secrets must remain external `SecretRef` values, never literals. The schema directory and bootstrap directory are explicit arguments so the same binary can validate local, staging, and fleet configuration without hardcoded paths.

## Configuration transfer

```sh
chef-cli export-config
chef-cli import-config --file <file> --if-match rev-<revision>
```

Import remains a control-plane mutation and requires write authorization. Use `--dry-run` to validate without persisting. Host and fleet placement stay external deployment data; this CLI only validates and inspects orchestrator state.
