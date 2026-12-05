---
name: verify-before-pr
description: Run the active Smart-load-orchestra release/verification build and evidence gates on the exact candidate. Use before opening or merging a PR, before release evidence writes, or when verifying changes in the evolving runner/backend control plane.
---

# Verify Before PR

This repository is evolving into the runner/backend control plane. Do not freeze the current milestone, runner topology, workflow shape, or test harness into this skill. Resolve the active contract from the repository immediately before use.

## Preflight

1. Read the host contract/status when available, then search host memory with short broad subject terms before installing or debugging tooling.
2. Work in a dedicated worktree under `~/sys/work`; never edit the canonical checkout under `~/sys/repos`.
3. Print the worktree path, branch, and exact `HEAD` as the first verification unit.
4. Claim or confirm the required repo/deployment lease as its own command. Do not combine lease setup, environment setup, and payload into one shell chain.
5. Export or pass environment variables in a separate unit. Never mix prerequisite `&&` chains with `;` before the payload.
6. Before building, prove the intended native toolchain: `command -v go`, `go version`, `go env GOHOSTARCH GOVERSION`, and the effective temporary/build cache settings. Choose temporary and cache locations deliberately: measure filesystem type and free space, use a per-run directory on a filesystem with enough capacity for the repository's documented cold tool build, and clean only that per-run directory afterward. Treat quota/no-space failures as environmental setup failures; correct the location and rerun once from a clean per-run directory instead of counting them as code failures.
7. Resolve the build entrypoint and verification profile from canonical repo sources such as `AGENTS.md`, `GNUmakefile`/`Makefile`, verify workflows, and current milestone/evidence documentation. Never copy a historical `m<N>` value or assume a makefile name.

## Exact-candidate verification

Run the resolved build command and the resolved active verification command from the exact candidate tree. Preserve output and exit codes. Require the currently mandated unit/race/coverage, OpenAPI/codegen, lint, integration/cluster, security, and exact-head CI evidence for the currently required aggregate verification check.

For long-running verification:

- run in a durable rex pane or equivalent supervisor;
- record command, exact commit, start/end, exit code, and log path;
- missing rc, shell hangup, or truncated logs mean `INCOMPLETE`, never green;
- do not open a PR, merge, report completion, or switch delivery context until the receipt exists.

## Evidence and gates

- Before Linear, Notion, or other app evidence writes, use the configured app router and schema discovery; do not invent identifiers or write shapes.
- Attach exact SHA, resolved profile, CI links, raw artifact paths, and acceptance evidence to the owning issue after readback.
- Green tests alone are not proof of shared-resource isolation; verify the invariant directly with probes/readback where the candidate depends on it.
- Never weaken or bypass a gate. If a correctness or resource-hygiene issue is discovered, fix it before the gate or explicitly report the unresolved risk; do not skip it merely to avoid rerunning verification.
- After repeated failures on the same gate, stop and escalate with exact output as the repository contract requires.
