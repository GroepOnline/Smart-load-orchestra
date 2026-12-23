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

## Versie SLO-1 / `pr-lifecycle` Ownership & Completion

Before editing, follow `.agents/skills/pr-lifecycle/SKILL.md`:

- **Pre-edit inventory:** Inventory `origin/main`, all open/closed/merged PRs, and active branches before editing. If the change is already realized on `origin/main`, report the merge SHA and stop without pushing.
- **Atomic claim & WIP limits:** Reserve a single atomic claim per repo/issue/acceptance criterion with a stable `Task-Key:` and `Linear: 1GR-xxxx` in the PR body. Enforce `WIP <= 3` active `stitch/*` PRs per repo and **zero competing sibling coding-task fan-out** (select one winning solution and dispatch one coding task). Reuse the matching PR for updates and corrections.
- **PR scoping & file budgets:** Keep **mechanical file splits**, **behavioral changes**, and **CI/tooling migrations** in separate PRs (while keeping API contracts, OpenAPI codegen, and tests together in one PR). Treat 500 lines as a **per-file** budget (`tools/check-file-budgets`), not a whole-PR line cap. Keep one acceptance criterion and rollback per change, and check the current base before publication.
- **Linear (`1groeponline`) system of record:** Track every task in Linear (`1groeponline`) from start; escalate as `Blocked` if a gate hits its retry cap; mark Linear `Done` **ONLY** after verified merge to `main` plus SemVer release and deploy verification.
- **Verified completion:** Check the head and tested merge tree after each update and record review and CI evidence for that exact revision. A pending queue or enabled auto-merge is not completion. Verify GitHub reports `MERGED` and the actual resulting merge commit SHA is reachable on refreshed `main` before closing duplicates or marking Linear `Done`. Account for unique work before retiring duplicates, keep raw logs out of context/checkouts, and never use another login to approve your own work.