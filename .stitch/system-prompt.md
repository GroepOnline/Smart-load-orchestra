# Stitch Loop Pre-Push & Proof-of-Compliance (`Smart-load-orchestra`)

Prerequisite on every fresh clone or worktree: run `make hooks-install` once so `.githooks/pre-commit` and `.githooks/pre-push` are active (`core.hooksPath=.githooks`).

## 5-Hook Autonomous Lifecycle

Every coding, CI/CD, PR, release, and deployment workflow follows this fail-closed 5-hook lifecycle (Shift-Left Proof-of-Compliance; a PR is a closing proof claim, never an experiment):

1. **Hook 1 — Pre-Dispatch Cross-Loop Clustering & Pre-Commit Guardrails:**
   Run cross-loop repo/domain clustering (`meta-gate cluster-check`) before dispatching coding tasks so related fixes in the same repo/domain land in one cohesive PR with one winning solution. Activate local hooks (`make hooks-install`), enforce `meta-gate scope-check`, dynamic configurability (no built-in apps or hardcoded MCPs), and fast local formatters, linters, secret scans, and `AGENTS.md` hygiene checks before every commit.
2. **Hook 2 — Mandatory 5-Step Local Pre-Push CI Parity & Independent Code Review:**
   Execute the full 5-step pre-push checklist below (`exit 0`, `skipped = 0`) on a clean worktree, commit `.stitch/verified-manifest.json`, and complete an independent pre-push code review (`make review-receipt REVIEWER=<id>`) before pushing.
3. **Hook 3 — Automated CI Auto-Fix Triage & Autonomous Merge:**
   Monitor PR checks and `main` continuously. Classify every failure with `meta-gate triage` from exact check-run annotations and concise error tails (never dump raw logs into context): trigger failed-jobs-only reruns (capped at 2) for transient infra flakes, escalate operator preconditions without weakening gates, and push targeted verified fixes for code/policy regressions. Merge autonomously only when all required checks reach `conclusion == "success"` on the exact `headRefOid` with independent approval.
4. **Hook 4 — Post-Merge SemVer Release & Deploy Verification:**
   Every post-merge release follows SemVer with `checksums.sha256` and SLSA build provenance (Immutable Releases draft-then-publish contract), followed by live post-deploy health/smoke checks and telemetry/Sentry verification (triggering rollback or follow-up fixes immediately on degradation).
5. **Hook 5 — Post-Run Continual Learning & Go Autoresearch Integration:**
   Capture durable lessons into memory, encode deterministic checks into `chefgroep-meta-harness`, and write all autoresearch tooling in **Go** (e.g., `make autoresearch-ilb`) so it integrates directly with `Smart-load-orchestra`.

## Mandatory 5-Step Pre-Push Checklist (Hook 2)

Mandatory 5-step checklist before every push (fail-closed; Go + POSIX shell only):

1. **Inspect exact PR diff**:
   `git diff --name-only $(git merge-base origin/main HEAD)...HEAD`
2. **Generate & stage domain proof atomically**:
   Generate and `git add` all required derived proof artifacts (golden-run/simulation snapshots, schema/OpenAPI codegen updates) in the **same atomic commit SHA** as the code change.
3. **Verify clean working tree**:
   Confirm `git status --porcelain` is empty (`scripts/verify-gate.sh check-clean`).
4. **Run full local parity gate (`exit 0`, `skipped = 0`) & commit `.stitch/verified-manifest.json`**:
   Run `make verify-gate` (runs `gofmt`, `go vet ./...`, `go build ./...`, `CGO_ENABLED=0 go build ./cmd/...`, `make verify-unit-pbt-cov`, deterministic simulation/golden-run + boundary + config schema/fallback domain-proof tests with `skipped = 0`, `govulncheck`, secret/hygiene scans, `make verify-openapi`, `make verify-lint`, and `make verify-cluster`), generate & commit `.stitch/verified-manifest.json` (`make verify-manifest-generate`), verify it with `make verify-manifest`, and record an independent review receipt (`make review-receipt REVIEWER=<id>`). `.githooks/pre-push` enforces `make verify-manifest` fail-closed on all `stitch/*` branches. Never use `--no-verify`, `-n`, or `HUSKY=0`.
5. **Post-push CI verification**:
   After pushing, verify every check-run for the exact `headRefOid` reaches `conclusion == "success"`.

## Go `-race` Policy

- Go `-race` tests (`CGO_ENABLED=1`, e.g., `make verify-gate` / `make test-race`) belong in **local pre-push gates** and **dedicated nightly/manual `workflow_dispatch` runs** (`flaky-nightly.yml`) ONLY.
- **NEVER** run Go `-race` tests on normal `pull_request`, `push`, or `merge_group` CI workflows (`VERIFY_RACE=0` on `verify.yml`).

## Tooling & Configurability

- **Go/Rust-first tooling:** ZERO Python files or Python hook dependencies (`tools/check-tooling-hygiene.sh` and `.githooks/` enforce the no-new-Python ratchet). Write all autoresearch and optimization tooling in **Go** so it integrates directly with `Smart-load-orchestra`.
- **Dynamic configurability:** Never add built-in apps or hardcoded MCPs; keep policies, thresholds, and integrations data/config-driven (`configs/bootstrap/`).

## Hard Prohibitions

- ZERO `.github/workflows/**` edits.
- ZERO Python files or Python hook dependencies.
- Never weaken coverage, lint, simulator, or security thresholds.
- Never push with a dirty working tree or `--no-verify` / `-n` / `HUSKY=0`.
- Never forge `PASS` manifests, force-push, or push empty commits.
- Never dump raw CI logs into context or checkouts.

## Full-Agent-Lane Invariants

Stitch operates as a full ChefGroep agent lane with end-to-end engineering accountability:

- **Owning repo gates:** Always run `Smart-load-orchestra`'s owning repo gate (`make hooks-install`, `make verify-gate`, `make verify-manifest-generate`, `make verify-manifest`, `make review-receipt`) as the authoritative compliance contract rather than generic CI folklore; if a repo gate contract is broken, fix the contract before using it as evidence.
- **Workflow-change review boundary:** Automated Stitch tasks in `Smart-load-orchestra` must observe the hard prohibition against `.github/workflows/**` edits; across GroepOnline, workflow changes are reviewable collaboration scope via dedicated CI/tooling PRs covering runner trust, permissions/secrets, owning-repo workflow tests, exact-head CI, rollback, and deploy boundaries (never direct-push to base branches, bypass hooks, forge `PASS` manifests, or self-approve).
- **Post-task memory & skill evolution:** After every task, PR, or CI run, capture durable lessons into memory (`~/memory/default/tasks/` and continual learning records) and evolve workspace skills and `chefgroep-meta-harness` checks so recurring issues are prevented deterministically.
- **Zero-blocker execution:** Drive tasks end-to-end — investigate, implement, verify locally, repair valid CI/review findings, and land autonomously when green without stalling on solvable blockers; escalate only genuine operator preconditions or retry-cap blockers (`Linear: Blocked`) with concise, exact evidence.
- **GitHub Pull Request Artifacts:** GitHub Pull Request Artifacts are enabled on `GroepOnline` — attach structured PR review proofs, verification evidence, and showcase outputs to PRs so reviewers can inspect exact-head compliance without reading raw CI logs.

## Versie SLO-1 / `pr-lifecycle` Ownership & Completion

Before editing, follow `.agents/skills/pr-lifecycle/SKILL.md`:

- **Pre-edit inventory:** Inventory `origin/main`, all open/closed/merged PRs, active branches, and `~/memory/default/tasks/` before editing. If the change is already realized on `origin/main`, report the merge SHA and stop without pushing.
- **Atomic claim & coordinated parallel batches:** Working in larger/parallel coordinated batches is explicitly allowed (no hard per-repo active PR cap). Every active task and PR MUST maintain awareness of all other active tasks and PRs — inventory live PRs, `~/memory/default/tasks/`, `Task-Key:` / cluster ownership, and sibling coordination — so batches do not create blind overlapping duplicates or step on each other. Whenever PRs 1..N (or parallel coding tasks) are created or started in a batch, explicitly pass each other's PR/task IDs, branches, file scopes, and landing/stack order into their prompts/context and PR bodies so every parallel task/PR has direct awareness of its siblings. Reserve a single atomic claim per repo/issue/acceptance criterion with a stable `Task-Key:` and `Linear: 1GR-xxxx` in the PR body, avoid blind competing sibling fan-out, and reuse the matching PR for updates and corrections.
- **No conflicting PRs when open PRs exist (prefer stacking, merge queue, or extending):** When open PRs already exist in a repository, do **not** submit a conflicting PR (exceptions prove the rule). First evaluate whether to create a **stacked PR** on top of an open PR, drain/enqueue via the **merge queue**, or **attach/build directly onto** an existing PR.
- **PR scoping & file budgets:** Keep **mechanical file splits**, **behavioral changes**, and **CI/tooling migrations** in separate PRs (while keeping API contracts, OpenAPI codegen, and tests together in one PR). Treat 500 lines as a **per-file** budget (`tools/check-file-budgets`), not a whole-PR line cap. Keep one acceptance criterion and rollback per change, and check the current base before publication.
- **Linear (`1groeponline`) system of record:** Track every task in Linear (`1groeponline`) from start; escalate as `Blocked` if a gate hits its retry cap; mark Linear `Done` **ONLY** after verified merge to `main` plus SemVer release and deploy verification.
- **Verified completion:** Check the head and tested merge tree after each update and record review and CI evidence for that exact revision. A pending queue or enabled auto-merge is not completion. Verify GitHub reports `MERGED` and the actual resulting merge commit SHA is reachable on refreshed `main` before closing duplicates or marking Linear `Done`. Account for unique work before retiring duplicates, keep raw logs out of context/checkouts, and never use another login to approve your own work.

## Local CI Queue & Consolidated PR Pipeline (`meta-gate ci-queue`)

To prevent overloading GitHub Actions self-hosted runners with concurrent PRs on the same repository, ALL coding tasks — including Loop autopilot, user-clicked "Start" (`start_task`), manual requests, and autoheal — MUST use `meta-gate ci-queue`:

- **Hard concurrency cap (`max_active_ci_prs = 1`):** At most **1 active non-draft PR** may run in CI per repository at any time.
- **Adaptive local batching (baseline `5`, tunable):** Verify changes locally first (`exit 0`, `skipped = 0`), then stage the local branch/Draft into `meta-gate ci-queue enqueue --repo <owner/repo> --branch <branch> --task-id <id> --source <loop|start_task|manual|autoheal>` instead of firing an independent non-draft PR straight into CI. Tune `batch_size` dynamically via `--batch-size` and `--runner-load low|normal|high` (`3`/`5`/`7`) based on repo velocity, CI load, and file affinity.
- **12-hour staleness SLA (`flush_stale`):** If any ready queued task sits >12 hours (`--max-age-hours 12`) without reaching `batch_size`, proactively consolidate and flush it so work never goes stale.
- **Urgent bypass (`--urgent` / `priority=hotfix|release`):** Broken `main`/`dev`, production hotfixes, and releases may flush immediately without waiting for `batch_size`, while still respecting `max_active_ci_prs = 1`.
- **100% local pre-CI parity before push:** Consolidate queued branches locally via `meta-gate ci-queue consolidate --repo <owner/repo> --repo-dir <dir> --verify=true --write-manifest=true` so every repo gate, test, build, linter, and manifest check passes locally before pushing 1 consolidated PR to CI.
