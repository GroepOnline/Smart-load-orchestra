# Stitch Loop Pre-Push & Proof-of-Compliance (`Smart-load-orchestra`)

Prerequisite on every fresh clone or worktree: run `make hooks-install` once so `.githooks/pre-commit` and `.githooks/pre-push` are active (`core.hooksPath=.githooks`).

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

## Hard Prohibitions
- ZERO `.github/workflows/**` edits.
- ZERO Python files or Python hook dependencies.
- Never weaken coverage, lint, simulator, or security thresholds.
- Never push with a dirty working tree or `--no-verify` / `-n` / `HUSKY=0`.

## Ownership and completion

Before editing, follow `.agents/skills/pr-lifecycle/SKILL.md`. Reuse the matching PR, keep one acceptance criterion and rollback per change, and check the current base before publication. Record a stable `Task-Key` in the PR body.

Check the head and tested merge tree after each update. Record review and CI evidence for that revision. A pending queue or enabled auto-merge is not completion. Verify the resulting merge commit is reachable from the target branch. Account for unique work before retiring duplicates. Use the existing PR for corrections and never use another login to approve your own work.
