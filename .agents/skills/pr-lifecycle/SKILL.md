---
name: pr-lifecycle
description: >-
  Manage GitHub pull requests for GroepOnline from intake through verified merge
  and cleanup. Use when planning Stitch work, consolidating branches, preparing
  a PR, delegating review, or following up on CI.
---

## Intake and ownership

Read the repository instructions, scope, review contract, and branch protection
rules from the current base commit. Record the base commit and the initial list
of open PRs and branches. Run `sh scripts/snapshot.sh OWNER/REPO [NUMBER]` for
a compact read-only snapshot; never echo credentials, tokens, or raw logs.

Keep one observable outcome and one independent rollback per proposal. Inspect
open, closed, and merged PRs alongside branch-only changes. Compare actual
behavior and tests on the current base before reviving a closed proposal. Put
one stable tracking line such as `Task-Key: 1GR-1234/registration-read` in the
PR body, and compare older work by issue ID, touched paths, and intended
behavior rather than branch name alone.

Reserve a single active writer per repository and task in the controller before
editing. Refresh the repository inventory under the claim immediately before
publishing. Reuse an existing owned PR instead of opening a duplicate, and
never overwrite another writer's work. Keep independent behavioral changes,
mechanical file moves, and tooling or CI updates in separate proposals.

## Execution and token budget

Use small shell scripts for snapshots, diff counts, check polling, and waits so
repeated polling does not burn model tokens. Keep raw build and test logs
outside the checkout. Run exploratory or parallel verification in isolated
worktrees while keeping a single designated publisher.

Reproduce the issue first, add a failing regression or boundary test, and then
fix the root cause. Keep generated output and tests together with the contract
change that produces them. Report additions, deletions, and net lines
separately for tests, generated files, and production code.

Run the repository verification suite on the final clean tree and preserve the
exact receipts. Never forge or emit a `PASS` manifest or receipt from skipped,
failed, missing, or stale checks.

## Publication and completion

Read the remote target and head refs again before pushing. Integrate upstream
updates with ordinary fast-forward or merge commits without force-pushing or
bypassing local hooks.

Require an independent reviewer, all current required checks green on the exact
head revision, verified mergeability, and resolved blockers before merge. Never
approve your own change through a second identity.

Never report enabled auto-merge or a pending merge queue as merged. After
merging, verify that GitHub reports `MERGED` and that the resulting merge or
squash commit is reachable from the refreshed target branch. Record the
replacement PR URL and account for any omitted unique changes before closing
superseded work. Remove only authorized, unchanged branches with no remaining
consumers.

For the full Dutch operator procedure and controller acceptance checks, read
[the operator guide](references/stitch.md).
