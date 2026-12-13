# Runbook: legacy workflow-concurrency occupancy migration

**Severity:** Routine planned migration · **Owner:** platform on-call · **Scope:** control-plane activation boundary only. This runbook does not authorize deployment, production cutover, secret mutation, DNS/Cloudflare mutation, or manual Valkey edits.

## Boundary

Exact repository-ID workflow-concurrency enforcement uses occupancy keys derived from `repository-id:<decimal-id>\x00<lowercase-group>`. Pre-activation writers used `<lowercase-owner/repo>\x00<lowercase-group>`. Those namespaces must never be interpreted online side by side: a holder in only one namespace would not exclude work in the other.

`chef-server` therefore starts the migration whenever any serving plane is enabled and keeps every plane endpoint, readiness, and control/node maintenance closed until it succeeds. Health and metrics remain available for diagnosis. The migration scans active canonical Job admission payloads, recomputes each exact-ID job's legacy key from immutable `impact.repo` plus its concurrency group, scans `{tenant:ctl-job}:conc:*`, atomically merges each owned legacy key set into the exact repository-ID key, and validates any pre-boundary exact-key occupancy against active canonical Job payloads before activation. A migration error is retried under the explicit configured retry interval; it never degrades to serving plane traffic.

## Required activation order

1. Build and verify the exact new control-plane artifact locally; record its source SHA and tree.
2. Stop every old control-plane/admission writer that can create or mutate workflow-concurrency occupancy. Do not run old and new writer binaries concurrently: the migration cannot prevent an old binary that remains active from recreating legacy keys.
3. Drain or cancel active legacy pre-identity jobs that lack a positive exact `impact.repository_id`. The migration deliberately refuses to guess repository identity for them.
4. Start the new `chef-server` process with the exact verified artifact and the explicit positive `workflow_concurrency_migration_scan_batch_size` plus `workflow_concurrency_migration_retry_ms` control-plane config values. Because node-only planes can mutate Job admission/concurrency state, every `chef-server` process participates in this gate even when it does not serve the control API.
5. Treat continuing `workflow_concurrency_migration_incomplete` readiness/plane responses as a stop condition. Do not restart old writers and do not manually edit occupancy hashes as a routine fix.
6. When migration succeeds, record the logged counts (`scanned_jobs`, `occupancy_keys`, `migrated_groups`, `migrated_legacy_keys`) in the activation receipt.
7. Only then restart admission producers/bridges and resume workflow admissions.

## Fail-closed cases

Plane traffic, readiness, and maintenance remain closed when any of these are present:

- an active job with workflow-concurrency evidence but no positive exact repository ID;
- one legacy key whose active job payloads imply contradictory exact repository IDs;
- an occupancy key that no active exact-ID job payload can own;
- occupancy split across the exact key and a legacy key for the same identity;
- duplicate holders or duplicate pending occupants across legacy keys;
- malformed key shape, unknown hash fields, malformed pending JSON, holder/pending overlap, or an existing empty occupancy hash;
- exact-key occupants that are missing, terminal, or inconsistent with their canonical exact repository-ID/group admission payload;
- scan/store failure, including an unavailable Valkey primary.

Terminal-state jobs are not migration owners. Occupancy left behind by a terminal job is corrupt evidence, not a normal migration input; quarantine it through the incident process instead of letting activation guess.

## Migration semantics and limits

- Migration is atomic per exact repository-ID/group identity in one single-slot Lua script. It is not one transaction across all groups.
- A pre-scan consistency failure stops before any group is migrated. A store or script failure partway through the ordered groups can leave earlier groups migrated and later groups untouched; rerunning startup after the cause is fixed is safe because migrated legacy keys have been deleted.
- Multiple legacy keys for the same exact repository ID, for example across a repository rename, may merge when their immutable job payloads agree on that exact ID.
- Pending order inside each legacy key is preserved as input evidence. Across multiple legacy keys there is no recoverable global admission order; the migration uses observed `since_ms` order and deterministic migration input order only as a tie-breaker. This is a one-time activation approximation, not proof of distributed pre-migration FIFO order.
- Exact-key occupancy present before completion is validated in the same per-identity atomic boundary. A validation-only group does not increment `migrated_groups` or `migrated_legacy_keys`; those counts remain evidence of legacy-key migration.
- The migration is not an online compatibility mode. It exists so the exact-ID writer can start from a drained or exactly migrated occupancy namespace.
- Rollback is only `valkey-cli del '{tenant:ctl-job}:conc-id-activated'`. The durable completion marker remains; a restart therefore does not silently reactivate the cutover. Manual reactivation after incident review is an explicit operator decision, not startup automation.

## Verification checklist

- [ ] exact artifact source SHA/tree recorded;
- [ ] all old writers stopped before the new control plane starts;
- [ ] no active legacy pre-identity jobs remain;
- [ ] startup logs include the migration counts and no migration error;
- [ ] admission producers are restarted only after successful startup;
- [ ] activation receipt states that this is control-plane migration evidence, not production workload cutover evidence.
