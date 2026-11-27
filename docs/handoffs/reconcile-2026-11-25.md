# Repository Reconciliation Report — `GroepOnline/Smart-load-orchestra` (2026-11-25)

**Generated:** `2026-11-25T06:22Z` (`07:22 CET`)  
**Repository:** `https://github.com/GroepOnline/Smart-load-orchestra`  
**Local Checkout:** `/home/joep/Code/GroepOnline/Smart-load-orchestra` (`main @ 4188c9bf6121b7fc10f59c37dfff6c90e0bec6d9`)  
**Scope:** M1 GitHub & Local Repository Cleanup + Verification (strictly zero mutations to live Cloudflare, GCP, Linear, or Notion).

---

## 1. Live GitHub Verification & CI Billing Block

- **Pre-flight & Post-cleanup Live State (`gh api repos/GroepOnline/Smart-load-orchestra`):**
  - `default_branch`: `main` (`4188c9bf6121b7fc10f59c37dfff6c90e0bec6d9`, PR `#40`)
  - `pushed_at`: `2026-11-24T23:35:06Z` (no overnight pushes after `#26` commit `b68aac96b7` and `devin-ai-integration` comment at `2026-11-25T00:55:56Z`)
  - `open_issues_count`: `2` (`0` GitHub Issues; `2` open PRs)
  - Org rulesets active: `23941565` (`default-branch-block-force-and-delete` on `~DEFAULT_BRANCH`) and `23941567` (`release-tags-v-immutable` on `refs/tags/v*`).
- **Open PRs (strictly preserved & untouched):**
  1. **PR `#26`** (`feat/m4-a42-runtime-runner`, head `b68aac96b794d579f9697da82d87a90d41a53cde`, updated `2026-11-25T00:55:56Z`): `MERGEABLE` / `UNSTABLE` / `CHANGES_REQUESTED` (`chefgroep-bot[bot]` cited CI failure caused by org billing block; `devin-ai-integration` confirmed zero-step infra block). Tracks `1GR-1123` (A4.2).
  2. **PR `#36`** (`chore/ci-sync-hardening`, head `9407815d436ab3a55d5e04d043f78eebd8cbd3fc`, updated `2026-11-24T21:35:41Z`): `MERGEABLE` / `CLEAN` / `APPROVED`.
- **GitHub Actions Org Billing Block Evidence:**
  - Latest runs on PR `#26` (`45517785784` Hygiene Gates, `45517785710` M0 verification, `45517778894` Sync Linear & Notion at `2026-11-25T00:24:03Z–00:24:06Z`) and `main @ 4188c9bf61` (`45511216960`, `45511216978`, `45511216982` at `2026-11-24T23:35:10Z`) all failed with 0 steps executed.
  - Verbatim check-run annotation on `138881604187` (PR `#26`) and `138859104136` (`main`):
    > `"The job was not started because recent account payments have failed or your spending limit needs to be increased. Please check the 'Billing & plans' section in your settings"`

---

## 2. Remote Branch Cleanup (`35 -> 4` Remote Branches)

### 2.1 Retained Remote Branches (4)
| Branch | Head SHA | Reason Retained |
| --- | --- | --- |
| `main` | `4188c9bf6121b7fc10f59c37dfff6c90e0bec6d9` | Default branch (PR `#40`) |
| `feat/m4-a42-runtime-runner` | `b68aac96b794d579f9697da82d87a90d41a53cde` | Open PR `#26` (`1GR-1123`) |
| `chore/ci-sync-hardening` | `9407815d436ab3a55d5e04d043f78eebd8cbd3fc` | Open PR `#36` (approved, clean) |
| `feat/m1-a11-domain` | `b759f3bb2ee1cc5fa46a2d8632ad898a559049ea` | **HOLD_UNIQUE_DIFF** — post-close commit (`2026-11-24T14:53:43Z`, after PR `#17` closed & PR `#31` merged) contains 3 unmerged fixes absent on `main` |

### 2.2 `1GR-1104` Follow-Up Note for `feat/m1-a11-domain` (`b759f3bb2e`)
Commit `b759f3bb2e` (`fix(domain): strict canonical ids, exact 64-bit upgrade payloads, explicit expiry`) was branched from PR `#17` (`e710f30d96`) rather than PR `#31` (`0ce905703c`). Its `validate.go` cyclop refactor was superseded by PR `#34` (`80896d4a10`), and its older `ulid.go`/`fsm.go` context predates PR `#31`'s `g.mu.Lock()`, `AttemptStart`, `checkUTC`, and `ErrValidation` fixes. **M2 / `1GR-1104` follow-up** must selectively port ONLY these 3 fixes (+ tests) onto `main`:
1. `internal/domain/ulid.go` + `ulid_test.go`: `ulidCanonical` table in `validULIDText` rejecting lowercase and `O`/`I`/`L` aliases in `ValidateEntityID` (keeping `ParseULID` lenient).
2. `internal/domain/upgrader.go` + `upgrader_test.go`: `stampVersion` using `json.NewDecoder` + `dec.UseNumber()` to preserve exact >`2^53` 64-bit integers.
3. `internal/domain/fsm.go` + `fsm_test.go`: `Attempt.Complete` returning `fmt.Errorf("%w: attempt moved to %s instead of %s", ErrLeaseExpired, a.State, outcome)` when an expired lease routes to `AttemptReconciling`.

### 2.3 Deleted Remote Branches (31)
Every SHA was verified against the remote ref immediately before `gh api -X DELETE`:
1. `chore/contributor-templates` (`a703a1595ab43f079f8c9ee589e2b3905145449d`, PR `#9` merged)
2. `chore/dependency-policy` (`0be7759a4fc599bc27c1498a616b5403b66510ff`, PR `#8` merged)
3. `ci/hygiene-gates` (`5ad64f8edce763f3835d6fad18cd5e55c35a5599`, PR `#6` merged)
4. `ci/quality-gates` (`09554a60b67b76c5b61f51dc7fdc3b8a7558733d`, PR `#18` merged)
5. `devin/1795503524-m0-foundation` (`e9f3237bfcebaa1227b7d02ed143dbfcc5799f1a`, PR `#4` merged)
6. `docs/local-dev-experience` (`1fabd55d414ee4a8c5c3eb4a603486a2ac8520c7`, PR `#7` merged)
7. `docs/verify-orchestrator-skill` (`bb5129f6b8c02bf80a1e4673dcc294eddf9b9a9a`, PR `#23` closed; superseded by `#33` + `#35`)
8. `feat/m1-a13-redisstore` (`9b499936be0dd473be33ebd3eedff98104124a29`, PR `#20` closed; superseded by `#32` + `#39`)
9. `feat/m2-a21-auth` (`d513b78494952b433427724d37cd03ed7440c070`, PR `#16` merged; post-merge `QF1008` in `#34`)
10. `feat/m3-ilb-simulator` (`af8a3211726e5fcf20ffdb18f424f7939b5ae352`, PR `#19` merged)
11. `feat/m4-a43-storage` (`5d32ffdfbdd6474ccd837b5b38a9eab6a32ca42a`, PR `#25` merged)
12. `feat/m4-a44-github` (`d78516501d091fa678d3f65398ed9bd69074b16d`, PR `#21` merged)
13. `feat/m4-a45-bridge` (`dc9670b415e3b160554d20a456609afadbf5a335`, PR `#28` merged; post-merge `errcheck` superseded by `#34`)
14. `feat/m5-a51-telemetry` (`bf32b312b3e7f4571b5a9b9042a9b9ce68ed4117`, PR `#22` merged)
15. `feat/m5-a52-webhook` (`ccd28f000757fb58d15cac320e4771907dd6f1ff`, PR `#27` merged)
16. `feat/m6-a62-cli` (`1cdb871f17e695688eade05a34358c273265f10f`, PR `#24` merged)
17. `feat/m7-a71-conformance-runbooks` (`47a0605b46deca76b5b7b1f38e855512a77bd412`, PR `#30` merged)
18. `feat/observability` (`7562c186cedd293f24d60c50483261ca3619815e`, PR `#15` merged; post-merge `reflect.Pointer` in `#34`)
19. `fix/conformance-domain-lint` (`5ea3484ba94a25bb0bfc34a338640c646f768af8`, PR `#37` closed; superseded by `#34`)
20. `fix/githooks-codeowners-hygiene` (`1ec4fde055f6fea5b58e25da76fa1fb87f764367`, PR `#38` merged)
21. `fix/lint-debt` (`07c481772c9c043fa68ce05f73ac019a5f41fc9a`, PR `#34` merged)
22. `fix/m0-review-hardening` (`93c5fdf03bcc38ab3c93cfb931d58f9628be30c6`, PR `#5` merged)
23. `fix/pr17-domain-repair` (`3881d445b65d092a1856c5d4d17fa93e09b88a0b`, PR `#31` merged)
24. `fix/pr18-nightly-gates` (`09554a60b67b76c5b61f51dc7fdc3b8a7558733d`, duplicate of `ci/quality-gates`)
25. `fix/pr20-redisstore-repair` (`a8c46cfed7fd2f24a34e47ec913a4e4995759e81`, PR `#32` merged)
26. `fix/pr23-verification-skill` (`fe259398fc41d9620fae3d39e21cb33ec8612cf7`, PR `#33` merged)
27. `fix/precommit-gofmt-list-fail-closed` (`8d5754621b107bc0d32196bd38b31758de196dc`, PR `#40` merged)
28. `fix/redisstore-reap-keys` (`bc667fccb7f6216f68df44c6e11c327fa894ca9a`, PR `#39` merged)
29. `fix/verify-skill-bridge` (`ad3c03a815413932ff72e316889cee17daa78456`, PR `#35` merged)
30. `revert/coderabbit-config` (`64d245bbc8bcedbf058e1f4bcd59d7cbe54888e9`, PR `#14` merged)
31. `revert/worker-source` (`17c005e952ff2f698f0e276609914cce42a4f31c`, PR `#13` merged)

---

## 3. Local Repository & Worktree Cleanup (`/home/joep/Code/GroepOnline/Smart-load-orchestra`)

- **Primary Checkout Synced:** Fast-forwarded `main` from `80896d4a10` → `4188c9bf61` via `git fetch --all --prune && git merge --ff-only origin/main`.
- **Hooks Configured:** `git config core.hooksPath .githooks` (enforces PR `#38`/`#40` pre-commit and pre-push protections).
- **Tooling & Cache Cleanup:**
  - Copied `worktrees/cli-import-lint-verify/.bin/golangci-lint-2.15.0` → `.bin/golangci-lint-2.15.0` (gitignored) before worktree removal.
  - Removed `runtime/cache/` (`6.2 GiB`, including `runtime/cache/go-mod/` which broke Go `./...` traversal) while strictly preserving `runtime/reports/` and all `runtime/*.md` / `runtime/*.json` files.
  - Removed typo directory `/home/joep/Code/GroupeOnline/` (contained only obsolete pre-PR-#27 draft `dlq.go`).
- **Worktrees (`63 -> 5`) & Local Branches (`56 -> 5`):**
  - Removed **58** stale/redundant worktrees (including `/home/joep/.zcode/worktrees/e63c/Smart-load-orchestra`, `worktrees/swarm-a12`, and `worktrees/swarm-a45` via `--force`) and ran `git worktree prune`.
  - Deleted **51** obsolete local branches, including **`feat/m1-a12-bootstrap` (`566252b87c`) deleted locally only and NEVER pushed** (contained unpublished private `ci-runners` inventory/hostnames).

### 3.1 Preserved Stranded Local Worktrees & Branches (4 + `main`)
| Worktree Path | Branch | Head SHA | Linear Issue | Clean & Verified Status |
| --- | --- | --- | --- | --- |
| `/home/joep/Code/GroepOnline/Smart-load-orchestra` | `main` | `4188c9bf61` | — | Clean; all local gates pass (except Docker-only `verify-cluster` & intentional pins in `check-unused-deps.sh`) |
| `worktrees/a12-publish` | `feat/m1-a12-bootstrap-publish` | `10fa63a613` | `1GR-1106` (A1.2) | Clean (`git status` empty); sanitized A1.2 (`example-org/*`); `go vet ./internal/bootstrap/... ./tests/...` + `go test -race -count=1 ./internal/bootstrap/... ./tests/ -run TestBootstrap` PASS (`1.161s`, `1.174s`); needs rebase onto `4188c9bf61` before PR |
| `worktrees/cli-migrate-config` | `feat/cli-migrate-config-dry-run` | `b4725864d9` | `1GR-1125` (A6.2) | Clean (`git status` empty); standalone `migrate-config --dry-run`; `go vet ./cmd/chef-cli/...` + `go test -race -count=1 ./cmd/chef-cli/...` PASS (`2.420s`); needs rebase onto `4188c9bf61` before PR |
| `worktrees/cli-1125` | `feat/cli-migrate-import-1125` | `5bd9d74471` | `1GR-1125` + `1GR-1106` | Clean (`git status` empty); stacks `migrate-config` + `10fa63a` + `import-ci-runners`; `go vet` + `go test -race -count=1 ./cmd/chef-cli/... ./internal/bootstrap/...` PASS (`2.636s`, `2.662s`); extract `import-ci-runners` after `1GR-1106` lands |
| `worktrees/a14-lint-verify` | `local/a14-lint-verify` | `b7e0de5287` | `1GR-1107` (A1.4) | Clean (`git status` empty); `go vet -tags=integration ./tests/integration/...` + `go test -tags=integration -c ./tests/integration/... -o /dev/null` PASS; blocked on Docker host + undefined 5-ACL matrix |

---

## 4. Full Local Verification on `main @ 4188c9bf61`

| Command | Result | Key Output / Evidence |
| --- | --- | --- |
| `CGO_ENABLED=0 go build ./cmd/...` | **PASS** | Exit 0; builds `cmd/chef-{bridge,cli,runner,server}` |
| `CGO_ENABLED=1 go test -race -count=1 ./...` | **PASS** | All 18 packages with tests pass (`cmd/{chef-bridge,chef-cli,chef-server}`, `internal/{auth,domain,github,httpapi/{control,node,telemetry},httpclient,ilb,observability,redisstore,storage,telemetry,webhook}`, `tests`, `tests/conformance`, `tools/check-coverage`); 2 `[no test files]` (`cmd/chef-runner`, `internal/runtime`) |
| `go vet ./...` | **PASS** | Exit 0 |
| `make verify-openapi` | **PASS** | `vacuum lint`: 0 errors across `control-v1.yaml` (380w/272i), `node-v1.yaml` (92w/28i), `telemetry-v1.yaml` (70w/14i); `go generate ./internal/httpapi/...` + `make verify-codegen-clean` clean |
| `make verify-lint` | **PASS** | `.bin/golangci-lint-2.15.0 run ./...`: `0 issues.`; `--build-tags integration ./tests/integration/...`: `0 issues.`; `go tool revive -config revive.toml -set_exit_status ./...`: exit 0 |
| `make verify-unit-pbt-cov` | **PASS** | Core >=85%: `domain` 91.6%, `ilb` 96.9%, `redisstore` 87.9%. Other pkgs >=80%: `chef-bridge` 93.1%, `chef-cli` 90.9%, `chef-server` 91.4%, `auth` 89.1%, `github` 94.1%, `httpapi/control` 83.8%, `httpapi/node` 84.2%, `httpapi/telemetry` 83.2%, `httpclient` 100.0%, `observability` 93.7%, `storage` 99.5%, `telemetry` 97.1%, `webhook` 92.8%, `conformance` 87.0%, `check-coverage` 94.1%. Temporary `coverage.out` removed afterwards. |
| `make verify-security` | **PASS** | `go tool govulncheck ./...`: `No vulnerabilities found.` |
| `tools/check-agents-md.sh` | **PASS** | `OK: AGENTS.md (7827 bytes <= 12288; sections 1-6 and invariants present)` |
| `tools/check-large-files.sh` | **PASS** | `OK: no files exceed 524288 bytes` |
| `tools/check-todo-debt.sh` | **PASS** | `OK: all TODO/FIXME markers reference a 1GR issue` |
| `tools/check-unused-deps.sh` | **INFO (EXIT 1 — expected intentional pins)** | `go mod tidy -diff` flags intentional future-milestone pins documented in `docs/M0-VERIFICATION.md:18` (`github.com/actions/scaleset v0.5.0`, `github.com/containerd/cgroups/v3 v3.1.3`, `github.com/golang-jwt/jwt/v5 v5.3.1`) plus indirect/direct `require` grouping. `go.mod`/`go.sum` kept untouched. |
| `gitleaks detect --source . --no-banner --redact --log-opts="80896d4a10..4188c9bf61"` | **PASS** | `4 commits scanned. scanned ~38071 bytes (38.07 KB) in 34.2ms. no leaks found` |
| `make verify-cluster` | **SKIPPED** | `docker unavailable on host` (`command -v docker` non-zero) |
| `git status --short` | **CLEAN** | Empty output (working tree completely clean on `main @ 4188c9bf61`) |
