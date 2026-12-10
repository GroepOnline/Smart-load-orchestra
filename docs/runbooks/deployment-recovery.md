# Runbook: deploymentcontract en herstelrepetitie vóór canary

**Severity:** Routine drill · **Owner:** platform on-call · **Scope:** technical pre-canary evidence only. This drill does not deploy to production, mutate fleet hosts, provision secrets, or authorize workload cutover.

## Contract inputs

- Exact release source SHA and version under rehearsal.
- `configs/bootstrap/` as the Class-C non-secret bootstrap example.
- `configs/bootstrap/platform-policy.json` `failover_budget_ms` is the rollback and store-failover budget. The canonical value is 15 000 ms; do not tune it for the drill.
- `configs/canary/chefgroep-status.json` is the checked-in shadow-only 10 percent cohort policy for `GroepOnline/chefgroep-status` on the `chefgroep-ci-oci` lane. It is scoped to workflow `ChefStatus CI` and jobs `test-build`/`migration-postgres-18`; the shared runner label alone is deliberately insufficient because other ChefStatus jobs use the same lane. It is technical rollout data, not authorization to run live traffic; widening the percent, widening the job scope, or changing the mode requires explicit GO outside this runbook.
- Secrets are never literal bootstrap values. Use `SecretRef` documents with provider `vault` and URIs in the `vault://chefgroep/<host>/<workload>/<name>` form when a workload needs one.

## Preflight

```sh
git rev-parse HEAD
git status --porcelain
chef-cli validate-bootstrap --schemas schemas configs/bootstrap
```

The validation must pass before the drill. It checks schema shape, lease timing invariants, cross-entity pool/profile/system references, runner-safe `control_endpoints`, and rejects hardcoded credential material without printing the value.

## Release artifact reproducibility

Run from a clean exact checkout:

```sh
tools/check-release-reproducibility.sh <semver-without-leading-v>
```

The script builds the linux/amd64 and linux/arm64 artifact set twice, smoke-tests the native binaries in each build, compares the two `SHA256SUMS` files byte-for-byte, and prints the exact source SHA. A difference is a release defect, not a drill pass.

## Store recovery evidence

Run the real Valkey recovery drills:

```sh
go test -race -tags=integration -count=1 ./tests/integration \
  -run 'TestM7(ValkeyReplicaTakeover|ClusterScriptFlushAndZombieFence)$' -v
go test -race -tags=integration -count=1 ./tests/integration/node \
  -run 'TestM7ValkeyRestartRecovery$' -v
```

Required outcome:

- the takeover fixture uses `appendonly yes`, `appendfsync always` and `WAITAOF` before killing the primary;
- the exact replica that acknowledged the write becomes owner and accepts new writes;
- script-cache loss reloads fail-closed and a zombie lease cannot renew, append logs, or complete with its old fence;
- restart recovery preserves lease, fence, execution state, logs and completion consistency.

## Canary rollback drill

```sh
go test -race -count=1 ./cmd/chef-bridge \
  -run 'Test(DispatchRollbackToShadowWithinFailoverBudget|CheckedInChefStatusCanaryPolicy)$' -v
```

The drill first proves a selected live dispatch reaches the endpoint in dry-run mode, then rolls the same policy file back to `shadow`. The repeated delivery must not create a second request, must report `dispatch_reason=shadow_mode`, and must complete inside the 15 second failover budget without manual state repair. Workflow/job-scoped selectors fail closed as `job_identity_missing` when the webhook normalization lacks `workflow_job.workflow_name`/`workflow_job.name`, so a shared runner label cannot accidentally admit a sibling job. This proves the bridge rollback mechanism. It does not measure an external fleet configuration rollout; that remains deployment evidence outside this repository until a target exists.

## Receipt

Record the drill receipt in the owning Linear issue and proof store before using it as gate evidence:

- exact source SHA and tree state before/after;
- tool versions (`go version`, Valkey image or binary version);
- validation command output;
- both artifact SHA-256 checksums and the reproducibility result;
- test commands, exact pass/fail output and measured rollback duration;
- explicit statement that the drill is artifact/local-loopback evidence, not production deployment or cutover evidence.

A missing checksum, missing exact SHA, skipped test, dirty post-run tree, or unmeasured rollback duration makes the receipt `INCOMPLETE`.
