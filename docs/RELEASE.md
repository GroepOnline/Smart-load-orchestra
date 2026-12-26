# Release and deployment policy

This repository now uses immutable Git tags plus GitHub Releases as the canonical
artifact-distribution mechanism for the five Smart Workload Orchestrator
binaries (plus the multi-arch `chef-relay` OCI image). A release is evidence that a tagged source revision built and passed
its artifact smoke checks; it is not deployment evidence and not workload-cutover
readiness evidence.

## Versioning contract

- Tags use `v<MAJOR.MINOR.PATCH>[-<prerelease>]`, for example `v0.1.0-m0`.
- Binary versions omit the leading `v`, for example `0.1.0-m0`, and are injected
  with `-ldflags "-X main.version=<semver>"` at build time.
- Milestone prereleases use the `-m<N>` suffix while SPEC-BUILD-EXEC-01 v2.4
  acceptance or cutover readiness is incomplete.
- A release tag must target a commit reachable from `main` whose exact-head
  required checks are green. Normal releases target the current `main` head;
  exceptional patch releases may target an older green ancestor.
- Except for the historical M0 engineering prerelease, the release workflow must
  also validate the `milestone-evidence` artifact produced by the exact-head
  `Milestone verification` run. A `-m<N>` tag must be satisfied by profile `m<N>` or a higher cumulative profile;
  other tags still require a valid artifact on the same target SHA.
- Tags are immutable. Never delete, move or recreate a tag. A bad release is
  superseded by a new patch or prerelease number.
- Do not infer production readiness from a version number. Production use still
  requires the readiness matrix, end-to-end acceptance evidence and an explicit
  CI-03 cutover decision.

## Artifact contract

Release artifacts are static Linux binaries built with `CGO_ENABLED=0` and
`-trimpath` for `linux/amd64` and `linux/arm64`:

- `chef-server`
- `chef-runner`
- `chef-bridge`
- `chef-cli`
- `chef-relay`

Each tarball contains the binaries, this policy, the README and the default
`configs/relay.json` validated by the host smoke test. The release
contains one `SHA256SUMS` file covering both tarballs. After the GitHub
release is created or completed, the release workflow builds and publishes a
multi-arch (`linux/amd64`, `linux/arm64`) OCI image
(`ghcr.io/groeponline/chef-relay:<version>`) containing `chef-relay` and
`configs/relay.json`. Existing immutable version tags are preserved on reruns,
and `:latest` is updated only when the released tag is the highest stable SemVer
release. OCI tags replace the SemVer build metadata separator
`+` with `_`. Git tags and binary version stamps retain the original value.
The native amd64 artifact is smoke-tested with:

- `chef-cli version`
- `chef-runner --version`
- `chef-bridge version`
- `chef-relay --version`
- non-listening `chef-server --planes=control`

The arm64 binaries are cross-compiled in the release lane. Native arm64 source
verification remains part of the normal `verify` workflow; do not treat artifact
publication as a substitute for that workflow.

## Automated release path

`.github/workflows/auto-tag.yml` runs after a successful `Milestone verification`
workflow run for a `main` push, or manually through `workflow_dispatch` with an
optional `target_sha` and `dry_run`. It waits up to a bounded ten minutes for
still-pending required checks (including `Structural hygiene`) while rejecting
failed checks immediately, then requires a valid `milestone-evidence` artifact
at the active milestone profile dynamically derived from `VERIFY_PROFILE` in
`GNUmakefile` on the target commit. It computes the next tag from the highest
reachable `v*` baseline tag and Conventional Commits via `slo-tool next-semver` (`tools/cmd/slo-tool`).
While the active milestone profile (`VERIFY_PROFILE` in `GNUmakefile`) is in effect it preserves the corresponding `-m<N>` prerelease suffix, including
breaking-change bumps, and fails closed when that suffix or evidence is missing.
After tagging, it creates an immutable annotated tag through the GitHub API and
explicitly dispatches `.github/workflows/release.yml` with `workflow_dispatch`,
because tag refs created with `GITHUB_TOKEN` do not trigger `push` workflows.
Whenever the tagged commit's `.github/workflows/release.yml` is eligible/trusted
(`slo-tool check-release-workflow-eligibility`), `auto-tag.yml` dispatches
`release.yml --ref "$NEXT_TAG"` so GitHub SLSA provenance binds directly to the
immutable tag ref and peeled source commit SHA (`resolvedDependencies[0].digest.gitCommit`).
For legacy tag retries whose tagged commit predates the hardened workflow,
`auto-tag.yml` preserves the immutable tag and artifacts and dispatches the
trusted default-branch workflow (`--ref main -f tag=$NEXT_TAG -f legacy_retry=true`),
which emits and attests an explicit signed target-source receipt binding the
peeled tag SHA and published subjects.
If a tag exists but its GitHub Release is missing or still a draft, expected
archive/checksum assets are missing, GHCR `chef-relay` OCI image tags are
missing, or any release asset or OCI manifest digest lacks a verified SLSA
provenance attestation bound to the expected signer and peeled source SHA
(`slo-tool check-attestations --source-sha "$target"`), a rerun preserves the
tag and retries only the `release.yml` dispatch. API, registry, or
authentication errors fail closed without skipping recovery. `release.yml` peels
annotated tag objects before verifying that the tag still targets the validated
commit and denies wrong-ref manual dispatches before build or publication.

`.github/workflows/release.yml` runs on protected `v*` tag pushes or
`workflow_dispatch` from the autonomous tagger (and explicit reruns for an
existing tag). The workflow keeps top-level `permissions: {}` and splits
execution into four least-privilege jobs:

1. **`validate-and-build`** (`ubuntu-24.04`;
   `actions: read`, `checks: read`, `contents: read`):
   validates the tag shape, `origin/main` ancestry, immutable tag-ref/SHA
   binding (denying wrong-ref manual dispatches before publication, and allowing
   `legacy_retry=true` only on `refs/heads/main` when the tagged workflow is
   ineligible), exact-head required checks, and `milestone-evidence` artifact;
   proves byte-for-byte reproducibility via `tools/check-release-reproducibility.sh`;
   builds the static `linux/amd64` and `linux/arm64` tarballs plus `SHA256SUMS`;
   renders `release-notes.md`; and uploads `dist-release/` and `release-notes.md`
   as a workflow artifact. It holds no write permissions.
2. **`publish-github-release`** (`needs: validate-and-build`;
   `ubuntu-24.04`; `contents: write`, `id-token: write`, `attestations: write`;
   no `packages: write`): re-verifies the immutable tag SHA, downloads the
   workflow artifact, verifies `SHA256SUMS` with `sha256sum -c`, stages the
   GitHub Release/prerelease as a **draft** (`gh release create --draft`; tags
   containing a prerelease suffix produce a GitHub prerelease; reruns look up
   existing drafts via tag and release-list fallback and upload only missing
   assets without overwriting existing ones or publishing prematurely), attaches
   GitHub native SLSA build provenance attestations (`actions/attest-build-provenance`)
   to both `.tar.gz` archives and `SHA256SUMS` (plus `RELEASE_TARGET_SOURCE_RECEIPT.json`
   in legacy retry mode), verifies every artifact attestation against the
   expected signer workflow and peeled source SHA (`gh attestation verify` +
   `slo-tool check-attestations --source-sha "$TARGET"`), and promotes the
   release to published (`gh release edit "$TAG" --draft=false`) only after
   attestation and source-bound verification succeed.
3. **`publish-oci-image`** (`needs: validate-and-build`; self-hosted
   `slo-cluster` runner `["self-hosted", "Linux", "X64", "slo-cluster"]` where a
   native Docker daemon and `buildx` are available; `contents: read`,
   `packages: write`, `id-token: write`, `attestations: write`; no
   `contents: write`): checks out the validated target commit, uses per-run
   isolated `DOCKER_CONFIG` and `buildx` builder cleanup, builds and pushes the
   multi-arch `ghcr.io/groeponline/chef-relay` OCI image with BuildKit
   `--provenance=mode=max` and `--sbom=true` manifests, attaches a GitHub native
   SLSA build provenance attestation (`actions/attest-build-provenance`) whenever
   the workflow built a fresh image (`steps.oci_publish.outputs.built == 'true'`)
   or when an existing manifest digest lacks a verified source-bound SLSA
   attestation (`slo-tool check-attestations --source-sha "$TARGET"`), emits and
   attests `oci-target-source-receipt.json` in legacy retry mode, and verifies
   the published OCI manifest attestation against the expected signer workflow
   and peeled source SHA. On reruns, tag inspection fails closed on unexpected
   registry/auth errors; if one or both immutable version tags already exist,
   the job mirrors the existing manifest digest to any missing version tag (and
   promotes `:latest` only for the highest stable SemVer) via
   `docker buildx imagetools create` without rebuilding (`built=false`), then
   repairs the missing OCI SLSA attestation if absent.
4. **`stage-m4-release`** (`needs: [validate-and-build, publish-github-release, publish-oci-image]`;
   `if: needs.validate-and-build.outputs.milestone_profile == 'm4'`;
   `ubuntu-24.04`; `attestations: read`, `contents: read`, `packages: read`):
   waits for **both** publish jobs in the same workflow run/attempt (never
   relying on a `release:published` event from this `GITHUB_TOKEN` producer),
   consumes the validated tag, peeled source SHA, and OCI digest directly from
   upstream job outputs, re-verifies both archive and OCI provenance against the
   expected signer and peeled source SHA, and uploads `m4-staging-handoff.json`
   with `"production_admission": false`. No production admission is implied.

The workflow is deliberately not a deploy pipeline. See
`docs/MILESTONE-VERIFICATION.md` for the cumulative profile contract.

### Verifying release provenance

Consumers can verify every published tarball, `SHA256SUMS`, and `chef-relay`
OCI image digest against the exact `GroepOnline/Smart-load-orchestra` release
workflow, immutable tag ref, and peeled source commit SHA:

```sh
gh attestation verify chef-orchestrator_<version>_linux_amd64.tar.gz \
  --repo GroepOnline/Smart-load-orchestra \
  --signer-workflow GroepOnline/Smart-load-orchestra/.github/workflows/release.yml \
  --source-ref refs/tags/v<version>

gh attestation verify chef-orchestrator_<version>_linux_arm64.tar.gz \
  --repo GroepOnline/Smart-load-orchestra \
  --signer-workflow GroepOnline/Smart-load-orchestra/.github/workflows/release.yml \
  --source-ref refs/tags/v<version>

gh attestation verify SHA256SUMS \
  --repo GroepOnline/Smart-load-orchestra \
  --signer-workflow GroepOnline/Smart-load-orchestra/.github/workflows/release.yml \
  --source-ref refs/tags/v<version>

gh attestation verify oci://ghcr.io/groeponline/chef-relay@sha256:<digest> \
  --repo GroepOnline/Smart-load-orchestra \
  --signer-workflow GroepOnline/Smart-load-orchestra/.github/workflows/release.yml \
  --source-ref refs/tags/v<version>
```

## Releasechecklist

For every release candidate, record these exact values in the release notes and
in the owning Linear releasepipeline issue before publication is treated as
complete:

1. immutable tag and target SHA;
2. milestone profile required by the tag;
3. exact-head `Milestone verification` run and artifact validation result;
4. release workflow run and published artifact checksums;
5. confirmation that publication is artifact-only and not deployment or cutover.

Do not mark the Linear releasepipeline issue complete with only a version number
or a green branch summary. The evidence must name the exact SHA and workflow
runs. Notion may summarize the outcome, but Linear remains the planning record.

## Manual fallback

Use the same build and notes scripts when the workflow is unavailable or when a
one-off controlled release must be prepared locally:

```sh
tools/release-build.sh 0.1.0-m0 dist-release
tools/release-notes.sh 0.1.0-m0 dist-release release-notes.md
```

Run them from a clean checkout at the exact target commit. Verify the artifact
checksums and binary versions before creating or updating a GitHub release.
Manual publication must follow the same immutable-tag and green-main rules.
`tools/check-release-reproducibility.sh` is the local preflight for repeatable
artifact bytes: it builds the same version twice and fails unless both
`SHA256SUMS` files are byte-identical.

## Deployment boundary

There is currently no approved deployment target, host inventory, systemd or
supervisor contract, Valkey production bootstrap, rollback plan or deploy
pipeline for this orchestrator. Therefore this repository must not claim or
perform a server deployment merely because a release exists. A future deploy
atom must first define:

1. target environment and host inventory;
2. non-secret configuration and secret provisioning path;
3. Valkey topology, ACL users and durability posture;
4. service supervision, health/readiness checks and rollback behavior;
5. evidence that the exact released artifact version is running;
6. an explicit human approval gate for any production rollout.

Until that exists, “deploy where possible” means publishing verifiable release
artifacts only, not installing them on fleet or production hosts.
