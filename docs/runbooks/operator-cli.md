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

`dispatch-admission` is the real admission path, not a dry-run: it accepts a normalized `workflow_job` admission payload with action `queued` and stable `run_id`/`workflow_job.id`/`run_attempt` identity, then posts the selector's explicit canonical entity mapping to `POST /v1/control/jobs`. A bare `CHEF_CONTROL_ENDPOINT` such as `http://127.0.0.1:8080` is canonicalised to that path; an explicit endpoint path is preserved for proxies. `dispatch-dryrun` remains the non-mutating compatibility probe. A 2xx response is accepted as evidence only when it contains a canonical job id; a malformed success response exits nonzero as `admission_response_invalid` because the idempotent admission may already be committed and must be reconciled before it is treated as proven.

Before enabling real admission, verify that the control plane's active `dispatch_mode` matches the bridge policy. The bridge checks the handoff against its local policy. It does not transmit that mode with the job, and the control plane uses its own policy when dispatching. Do not send admissions to a control plane with a different mode.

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
