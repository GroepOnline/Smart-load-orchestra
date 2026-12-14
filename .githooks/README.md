# Git Hooks (`.githooks/`)

Install and activate the repository hooks once per clone:

```bash
make hooks-install
```

This sets `git config core.hooksPath .githooks` and verifies that both hooks are executable (`0755`).

## Fail-Closed Local CI Parity

- **`pre-commit`**: strictly fail-closed (no bypass). Blocks direct commits to `main`, enforces `AGENTS.md <= 12 KiB` on the staged blob, checks whitespace and unresolved merge conflict markers (`git diff --cached --check`), enforces `gofmt -l` on staged non-generated Go files, blocks banned imports, bare `//nolint`, and hardcoded secret patterns, and runs `go vet ./...`.
- **`pre-push`**: strictly fail-closed (no bypass). Blocks direct pushes to `refs/heads/main`, fails closed if `git status --porcelain` is non-empty (code and derived proof artifacts must be in the same atomic commit SHA), verifies that **both** a tree-bound verification receipt (`verify.receipt`) and an independent pre-push review receipt (`review.receipt`) under `.git/slo-gate/` match the exact pushed commit tree SHA (`git rev-parse <sha>^{tree}`), and on `stitch/*` branches also enforces `.stitch/verified-manifest.json` (`make verify-manifest`) against the exact git diff vs `origin/main` and every changed file's SHA-256 hash.

`make verify-gate` enforces full local CI parity plus `Smart-load-orchestra` domain proof (deterministic ILB simulation & bootstrap golden-run tests, numeric/timer/byte boundary checks, and config schema/fallback parity with `skipped = 0`). See `.stitch/system-prompt.md` for the 5-step pre-push compliance checklist.

## Generating Tree-Bound Receipts & `.stitch/verified-manifest.json`

From a clean commit on your feature branch:

```bash
# 1. Run full local CI parity gate and emit .git/slo-gate/verify.receipt
make verify-gate

# 2. (Required for stitch/* branches) Generate & commit deterministic .stitch/verified-manifest.json,
#    then verify it with `make verify-manifest` and refresh receipts on the final commit
make verify-manifest-generate
make verify-manifest

# 3. Complete an independent pre-push review of `git diff origin/main...HEAD`
#    per REVIEW.md, then record .git/slo-gate/review.receipt for this exact tree
make review-receipt REVIEWER="independent-reviewer" REVIEW_SUMMARY="verified diff and tests"
```

Any subsequent commit that changes the git tree invalidates both receipts until re-verified and re-reviewed. Set `SLO_PREPUSH_RUN_GATE=1` if you want `pre-push` to invoke `scripts/verify-gate.sh run` automatically when pushing a clean `HEAD` without a verification receipt (the independent `review.receipt` is still always required).
