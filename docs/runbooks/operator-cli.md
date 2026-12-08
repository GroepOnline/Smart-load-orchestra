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
