# Devin consolidation addendum — Smart-load-orchestra (2026-11-25)

**Generated:** `2026-11-25T23:45Z`  
**Scope:** consolidation of the closed/superseded PR residue, active remote branches, zero-hardcode/auth posture, and fleet/outpost residue. This addendum is metadata and code-review evidence only; it does not mutate live Cloudflare, GCP, Kubernetes, runner groups, or production services.

## 1. Branch and closed-PR consolidation

Current remote branch set after the M1 cleanup:

| Branch | Exact head at inspection | State | Consolidation decision |
| --- | --- | --- | --- |
| `main` | `4188c9bf6121b7fc10f59c37dfff6c90e0bec6d9` | default branch | baseline |
| `feat/m4-a42-runtime-runner` | `5c3c294` | open PR `#26`, active | preserve; do not delete or overwrite |
| `chore/ci-sync-hardening` | `9bbc37d` | open PR `#36`, active | preserve; do not delete or overwrite |
| `docs/devin-handoff-2026-11-25` | `360fb0e` before this consolidation | open draft PR `#41` | use as the consolidation/handoff branch |
| `feat/m1-a11-domain` | `b759f3bb2ee1cc5fa46a2d8632ad898a559049ea` | closed PR `#17`, held only for unique diff | selectively consolidated below |

The closed branches listed in `reconcile-2026-11-25.md` were re-checked by ownership rather than copied wholesale. Most were already merged through their superseding repair PRs. The only claimed unique remainder was `feat/m1-a11-domain`.

### `feat/m1-a11-domain` re-evaluation

The handoff said to port three fixes. Direct comparison against current `main` shows that two of the three were already present in equivalent or stronger form:

1. **Canonical entity IDs:** already enforced by `validULIDText` through the uppercase Crockford alphabet, and already covered by `TestCanonicalEntityID`. No duplicate implementation port needed.
2. **Exact large-integer preservation:** already structurally preserved because `stampVersion` decodes into `map[string]json.RawMessage`; unrelated fields are not round-tripped through `float64`. The missing piece was regression coverage, added here as `TestUpgradePreservesLargeIntegers`.
3. **Expired completion must not read as success:** this was the remaining real behavior difference. `Attempt.Complete` still returned plain success after routing an expired lease to reconciliation. This branch now returns `ErrLeaseExpired` after applying the expire transition and updates the regression assertion.

This is the selective consolidation: no stale `validate.go` rewrite was carried over, because that part was explicitly superseded.

## 2. Zero-hardcode and Auth/ACS posture

Source inspection confirms the intended split already exists:

- Trust roots remain Class-B process-edge configuration: `CHEF_BOOTSTRAP_OIDC_ISSUER`, `CHEF_BOOTSTRAP_OIDC_JWKS_URL`, optional `CHEF_AUTH_INTROSPECT_URL`, Redis TLS/ACL and key material references.
- Policy, timing, queue, lease, budget and dispatch values remain Class-C data under `configs/bootstrap/` and schemas, not product constants.
- `cmd/chef-server` explicitly receives runtime knobs through `serverConfig`; generic introspection for planes 1 and 3 is conditional and fail-closed for mutations when the introspection URL is unavailable.
- No live ChefGroep Auth/ACS endpoint is hardcoded in the server implementation. `.env.example` intentionally uses `issuer.example.invalid` placeholders rather than copied production trust roots.
- `https://schemas.chefgroep.online/...` occurrences are schema identifiers, not runtime service endpoints.

There was therefore no safe “reverse” live config to copy into the repository from the current branch alone. The correct next integration step is still explicit environment/config admission, not hardcoding production issuer or introspection URLs.

## 3. Fleet and outpost read-only sweep

A metadata-only Tailscale sweep was run once against the seven admitted hosts at approximately `2026-11-25T23:39Z`: `bc-edge-1`, `bc-scan-1`, `bc-scan-2`, `bc-scan-arm`, `bc-monitor-1`, `jan`, and `weg54`.

Results relevant to this consolidation:

- All seven hosts were reachable over the Tailscale SSH helper and passwordless sudo metadata checks succeeded.
- No `kubectl`/`k3s` runtime was reported by the probe on any of those seven hosts. There is no visible host-local Kubernetes outpost control plane to reuse from this estate snapshot.
- `bc-scan-2` does run the Docker container `devin-outpost-worker` (`public.ecr.aws/e0h8a4b6/devin-cli:stable`, process `devin worker start --outpost=chefgroep-eu`, up for roughly a day). That is an existing Devin outpost worker, not proof of a Kubernetes outpost.
- Auth/Status runtime units and containers are present on `bc-scan-2`; no failed auth/status unit was reported.
- Notable non-blocking failures/residue: `spoor-autodeploy.service` failed on `jan`, `chefgroep-joep-workstation-backup.service` failed on `weg54`, and stale session scopes were reported on `bc-edge-1`/`jan`.
- Disk pressure is material on several hosts: `bc-scan-arm` about 90% used on `/`, `bc-scan-2` about 89%, `jan` about 86%, `bc-edge-1` about 83%.

No service was restarted, no container was inspected for secrets, no host package was installed, and no Kubernetes/outpost resource was created during this sweep.

## 3a. Outpost repair performed after the sweep

The existing worker was not merely stopped: the hand-started `devin-outpost-worker` container had no init process, no restart policy and no systemd unit, and its queue polls repeatedly returned HTTP 502/504 even though the host could reach `api.devin.ai` and the saved worker token still authenticated successfully (`GET /opbeta/outposts` HTTP 200).

The bounded repair replaced that broken runtime with the already staged host-local compose deployment in `/opt/chefgroep/devin-outpost`:

- built `chefgroep/devin-outpost:local` on `bc-scan-2` with Devin CLI `3000.15.14`, checksum-verified from the published manifest;
- migrated the existing valid worker token host-locally into the 0600 compose `.env` without printing it;
- started `chefgroep-devin-outpost-worker-1` with `init: true`, restart policy `unless-stopped`, host networking and the deliberately mounted Docker socket documented by the outpost README;
- verified `Up … (healthy)` plus log lines `Serving outpost chefgroep-eu` and `Waiting for sessions`.

The old container disappeared on stop because it had been created with auto-remove semantics; the previous image and host-local token path remain available for manual rollback if needed, but there is no renamed container to restart. This repair changes the worker runtime only; it does not create a Kubernetes cluster or mutate Devin account settings.

## 4. CI-runner consequence for the open lanes

The active `#36` failure is not a Go test failure: exact job `139564090289` fails before verification because the ephemeral ARC runner has no Docker daemon (`/var/run/docker.sock` absent). This is a workflow-selection/inventory mismatch, not evidence that the source is broken.

`ci-runners` inventory says the generic `chefgroep-ci-ephemeral` / `chefgroep-ci-oci` ARC route intentionally has no Docker daemon. The dedicated `chefgroep-ci-docker` DinD profile is only `planned_not_live` and vault-scoped; it is not an admitted Smart-load-orchestra route. Therefore the correct repair is one of:

1. route only the Docker-requiring verification to an already admitted Docker-capable Smart lane, if one exists or is explicitly admitted;
2. create/admit the planned Docker-capable runner profile through the owning `ci-runners` change process; or
3. keep source-only phases on generic ARC and execute the cluster phase on a proven remote executor, without weakening `make verify`.

Do not “fix” this by skipping the cluster gate or pretending the generic ARC runner has Docker.

## 4a. Current PR-lane admission state

After this consolidation push, the three native verify/hygiene checks on PR `#41` did not execute at all. Their GitHub annotations are identical: the job was not started because recent account payments have failed or the spending limit must be increased. That is an organization billing/admission blocker, not a source or test result. Socket Security checks did execute and passed. This state is independent of the older `#36` Docker-daemon mismatch above and must not be conflated with it.

## 5. Verification in this consolidation

Formatting check on the touched Go files produced no diff. Focused remote-native verification on `bc-scan-arm` passed:

```text
go test -race -count=1 ./internal/domain ./tests
ok github.com/GroepOnline/Smart-load-orchestra/internal/domain
ok github.com/GroepOnline/Smart-load-orchestra/tests
```

The full blast-radius suite also passed on the same native ARM executor:

```text
go test -race -count=1 ./...
ok cmd/chef-bridge
ok cmd/chef-cli
ok cmd/chef-server
ok internal/auth
ok internal/domain
ok internal/github
ok internal/httpapi/control
ok internal/httpapi/node
ok internal/httpapi/telemetry
ok internal/httpclient
ok internal/ilb
ok internal/observability
ok internal/redisstore
ok internal/storage
ok internal/telemetry
ok internal/webhook
ok tests
ok tests/conformance
ok tools/check-coverage
```

`cmd/chef-runner` and `internal/runtime` have no test files in this tree; all packages with tests passed.
