---
name: verify-before-pr
description: Run the active verification command on an exact commit and distinguish local, pull request and release evidence.
---

Before starting a PR, follow [pr-lifecycle](../pr-lifecycle/SKILL.md) for duplication checks, scope, independent review and merge confirmation.

## Local verification

Use an isolated, clean checkout. Follow applicable host requirements for work roots, leases, storage and durable execution. Check [prerequisites](../../../README.md#prerequisites), including the Python environment and Docker. Use a sufficiently large temporary volume outside the checkout. Clean only your own temporary files.

Run `tools/verify-candidate.sh` from the repository root. It records the checkout, commit, tree, toolchain, disk space, active profile, commands, timestamps and exit codes. The build and all five verification phases must succeed. The script prints the evidence directory. Keep it with the supervisor ID and copy it to approved durable storage when needed. A missing final status, a dirty tree or a changed HEAD makes the receipt incomplete.

The [makefile](../../../GNUmakefile) defines the build and verification profile. [CI](../../../.github/workflows/verify.yml) defines the required jobs. Resolve any conflict with [AGENTS.md](../../../AGENTS.md) at the source. Fix environmental failures and rerun. Respect the escalation limit. Never relax a gate.

## Remote verification

Read the remote ref before pushing. Check it again after publication and before approval. Record the PR head, target, required check URLs and the actual tested SHA. A pull request may test a synthetic merge commit. Compare trees and verify any changed candidate again. Record the final merge SHA separately if a merge was authorized.

Check all required jobs, including hygiene and both native and cluster architectures. For forks, confirm disposable runners for the four jobs and skipped coverage publication. Confirm organization runner restrictions independently. A workflow change in a fork can bypass its own routing expression. Record missing access or untested isolation explicitly.

## Delivery

For authorized issue updates, resolve the owning issue and schema, attach evidence and read it back. Keep missing checks and waivers explicit. For an authorized release, also verify the active release workflow, immutable tag, ancestry, artifact checksums, smoke tests and published evidence. A local receipt covers only the local candidate.
