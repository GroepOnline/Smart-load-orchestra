---
name: verify-before-pr
description: Resolve and run the active Smart-load-orchestra build, verification, CI, and evidence gates on the exact candidate. Use before opening or updating a PR, before merge or release evidence writes, or when verifying changes in the evolving runner/backend control plane.
---

# Verify Before PR

This repository is evolving into the runner/backend control plane. Do not freeze the current milestone, runner topology, workflow shape, check names, or test harness into this skill. Resolve the active contract from the repository immediately before use. If current canonical sources disagree, stop with `CONTRACT_CONFLICT` and report the differing values instead of selecting the convenient one.

## Evidence units and SHA identity

Record SHA identities separately:

- `worktree_head`: the exact local commit whose files were verified.
- `pr_head`: the exact remote branch head after push.
- `ci_tested_sha`: the SHA the CI event actually tested, including a merge-result SHA when the event uses one.
- `merge_sha`: the post-merge commit on the target branch, when applicable.

A verification claim must state which SHA and tree it covers. Any edit, commit, rebase, retarget, or cleanliness change invalidates prior evidence and requires verification of the new exact tree.

## Preflight

1. Read the host contract/status when available, then search host memory with short broad subject terms before installing or debugging tooling.
2. Use an isolated writable worktree or clone under the host-contract-designated work root when such a contract exists, otherwise any isolated worktree. Never mutate a host-designated canonical checkout.
3. Print the worktree path, branch, and exact `HEAD` as the first verification unit. Require empty `git status --porcelain` before verification. Untracked or modified files make the result `INCOMPLETE` because they are not evidence for the recorded `worktree_head`.
4. Determine from the active contract whether a repo lease is required. Do not invent a deployment lease when no approved deployment contract exists. When a lease is required, claim or confirm it as its own command and record key, scope, owner, TTL/expiry, renewal, release, or transfer evidence with readback.
5. Set environment variables in a separate verification unit. Prefer payload-scoped `VAR=value command` for one command. If an export is needed, export it separately and scope or unset it deliberately. Never mix prerequisite `&&` chains with `;` before the payload.
6. Before building, prove the intended native toolchain. For Go verification record at least `command -v go`, `go version`, `go env GOHOSTARCH GOVERSION CGO_ENABLED CC GOCACHE GOTMPDIR`, the compiler version when cgo or race verification is required, and free space on the temporary/cache filesystems.
7. Choose temporary and cache locations deliberately. Measure filesystem type and free space, use a per-run directory on a filesystem with enough capacity for the repository's documented cold tool build, and clean only that per-run directory afterward. Treat quota/no-space failures as environmental setup failures; correct the location and rerun once from a clean per-run directory instead of counting them as code failures.
8. Resolve the build entrypoint, verification profile, required checks, and evidence contract from canonical current repo sources such as `AGENTS.md`, the active makefile, verify workflows, and current milestone/evidence documentation. Never copy a historical `m<N>` value, assume a makefile name, or use a historical plan or handoff as the active contract.

## Exact-candidate verification

Before opening a PR, run the resolved build entrypoint and the resolved active verification command from the exact candidate tree. Require empty `git status --porcelain` after the run as well as before it. Preserve output and exit codes. Run every verification gate required by the resolved contract; current categories and check names are examples, not the contract.

A pre-open receipt is local evidence only. After opening or updating the PR, exact-head required CI is separate post-open evidence. Do not represent one as the other.

For every verification run, write a receipt containing at least:

- command and resolved profile or contract version;
- worktree path, branch, `worktree_head`, and pre/post cleanliness result;
- environment and toolchain fields from preflight;
- start/end timestamps, exit code, and log path;
- supervisor identity when run in rex or another durable supervisor;
- artifact locations and whether they are durable or session-local.

For long-running verification, use a durable rex pane or equivalent supervisor. Write the exit code atomically. Missing rc, shell hangup, truncated logs, a dirty post-run tree, or an absent end timestamp means `INCOMPLETE`, never green. Do not open a PR as verified, report completion, or switch delivery context until the required receipt exists.

## Post-open and pre-merge evidence

After pushing, read back the remote branch and record `pr_head`. Require every currently required exact-head check, not only the aggregate verification check; current names such as verification, hygiene, security, or architecture checks are examples only. When a CI event tests a merge-result SHA, record both `pr_head` and `ci_tested_sha` and compare them according to the event semantics instead of treating them as interchangeable.

Before merge, release evidence, or a completion claim, re-read the PR head and target branch. If the head changed, prior local and CI evidence is stale and must be refreshed for the new head. Never use green checks from an older SHA as proof for a newer patch.

## Release evidence mode

Normal build and verification receipts are not release evidence. When used before release evidence writes, additionally resolve the active release contract from the release documentation and release workflow. Require the currently mandated immutable tag/ancestor proof, exact artifact builds, smoke checks, checksums, evidence artifacts, and validation readbacks. Report missing release requirements as `INCOMPLETE` rather than treating normal verification as a substitute.

## Evidence and gates

- Before Linear, Notion, or other app evidence writes, use the configured app router and schema discovery; do not invent identifiers or write shapes. If no owning issue exists, create or explicitly choose one before writing evidence.
- Attach exact SHA identities, resolved contract/profile, CI links, durable artifact paths, and acceptance evidence to the owning issue after write-then-readback. Session-local paths must be copied or uploaded to durable storage when the evidence must outlive the session or host.
- Green tests alone are not proof of shared-resource isolation; verify the invariant directly with probes/readback where the candidate depends on it.
- Never weaken or bypass a gate. If a correctness or resource-hygiene issue is discovered, fix it before the gate. A draft PR may document an unresolved risk, but merge, release evidence, and completion claims are prohibited until the risk is resolved or a human explicitly accepts a documented exception.
- After the repository's escalation threshold is reached on the same gate, stop and escalate with exact output. Never reduce scope or loosen a gate to make the run pass.

## Public repository runners

Check PR head repository identity before interpreting verification receipts. For a fork, confirm both native jobs and both Docker jobs ran on disposable GitHub-hosted runners and coverage publication was skipped. Verify organization restrictions independently. A workflow condition alone cannot prevent an altered workflow from requesting another label. Record missing access or unavailable capacity as incomplete.
