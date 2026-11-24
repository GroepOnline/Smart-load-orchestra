# Architecture gates

`make verify` is the release gate: five phases (`verify-openapi`, `verify-lint`, `verify-unit-pbt-cov`, `verify-cluster`, `verify-security`) that must all exit 0 before any PR. CI runs it as `VERIFY_PROFILE=m0 make verify` on amd64 and arm64 runners; the aggregate `verify` job fails unless both arches pass. These gates enforce the AGENTS.md invariants — zero-hardcode, depguard bans, race-enabled tests, coverage floors — and are themselves protected files.

## Sub-features

- `verify-openapi` — vacuum lint ×3 + `go generate ./internal/httpapi/...` + clean-diff check (see `openapi-contract.md`).
- `verify-lint` — pinned `golangci-lint` v2.15.0 (sha256-verified download into gitignored `.bin/`) with `CGO_ENABLED=1`, same for `./tests/integration/...` under the `integration` tag, with `.golangci.yml` enforcing `forbidigo` (no `time.Now()` in `internal/{domain,ilb,redisstore}`) and `depguard` (banned imports), plus `go tool revive -config revive.toml -set_exit_status ./...`.
- `verify-unit-pbt-cov` — `CGO_ENABLED=1 go test -race -count=1 -coverpkg=./... -coverprofile=coverage.out ./...` then `go run ./tools/check-coverage --profile=coverage.out --core-min=85 --pkg-min=80 --skip-empty`.
- `verify-cluster` — `CGO_ENABLED=1 go test -v -race -count=1 -tags=integration ./tests/integration/...`; at M0 this is the three-node Valkey Cluster smoke (testcontainers, pinned image digest) asserting PING, `cluster_known_nodes:3` and a CROSSSLOT negative. Requires Docker.
- `verify-security` — `go tool govulncheck ./...` against the live vulnerability DB (needs network).
- `ast-scanners` — `tests/architecture_test.go` audits non-test, non-generated Go files: `TestZeroHardcodeCompliance` and `TestUserAgentEnforcement` scan `cmd/` and `internal/` for hardcode annotations and HTTP/WebSocket transport rules; `TestNoopOnlyInterfaces` checks `internal/domain/` for port purity.
- `structural-hygiene` — separate CI check from `.github/workflows/hygiene.yml`: history secret scan, three repository hygiene scripts, and YAML parsing.
- `native-matrix` — CI `verify` job requires BOTH `ubuntu-24.04` (amd64) and `ubuntu-24.04-arm` (arm64) `native` jobs to succeed; a single-arch pass is not a pass.

## How to get to it (user POV)

- A developer runs `make verify` (or `VERIFY_PROFILE=m0 make verify`) from a clean checkout before opening a PR — the `verify-before-pr` agent skill says the same.
- CI triggers on `pull_request`, `push` to `main`, `merge_group` and `workflow_dispatch` (`.github/workflows/verify.yml`).
- A reviewer checks the `verify` check is green on the exact head SHA, on both architectures.

## Driving it with shell

Preconditions: repo root as cwd; Go 1.27.x; `make`; network for the first golangci-lint download and govulncheck; Docker for `verify-cluster`.

- **all five phases** — `VERIFY_PROFILE=m0 make verify` → exit 0; each phase prints its own command line. Capture the whole transcript — a failure names the phase.
- **compile check only** — `make build` → exit 0 (see `cli-binaries.md` gotcha: produces no binaries).
- **one phase at a time** — `make verify-openapi`, `make verify-lint`, `make verify-unit-pbt-cov`, `make verify-cluster`, `make verify-security` → each exits 0 independently; faster iteration than the full run.
- **cluster smoke verbosely** — `CGO_ENABLED=1 go test -v -race -count=1 -tags=integration ./tests/integration/...` → `TestM0ValkeyCluster` passes; logs `three-node Valkey Cluster: PING succeeded and a cross-slot request failed with CROSSSLOT`.
- **coverage detail** — after `verify-unit-pbt-cov`, `coverage.out` exists (gitignored); `go run ./tools/check-coverage --profile=coverage.out --core-min=85 --pkg-min=80 --skip-empty` prints per-package percentages.
- **AST scanner subset** — `CGO_ENABLED=1 go test -race -count=1 ./tests/ -run '^(TestZeroHardcodeCompliance|TestNoopOnlyInterfaces|TestUserAgentEnforcement)$'` → `ok`; without the filter the package also runs bootstrap and control-contract tests.
- **Structural hygiene** — run `tools/check-agents-md.sh`, `tools/check-large-files.sh`, and `tools/check-todo-debt.sh` from the repo root. With gitleaks installed and full history present, run `gitleaks detect --source . --no-banner --redact`. With PyYAML installed, run `python3 -c 'import pathlib, yaml; [yaml.safe_load(pathlib.Path(p).read_text(encoding="utf-8")) for p in (".pre-commit-config.yaml", ".github/workflows/hygiene.yml")]'`. All commands must exit 0 for local parity; report unavailable tools separately.

## Gotchas

- `verify-cluster` fails fast without Docker (`docker: command not found` / testcontainers cannot start). That is an environment skip, not a code failure — report the attempted command and move on; never substitute a mocked Redis.
- The golangci-lint binary is downloaded once into `.bin/golangci-lint-2.15.0` with a pinned sha256 per arch; first run needs network, later runs are offline. `.bin/` is gitignored.
- Race tests require `CGO_ENABLED=1` (the Makefile sets it); building race instrumentation with CGO off fails — don't "optimize" it away.
- `verify-unit-pbt-cov` writes `coverage.out` at repo root (gitignored). It is input to `check-coverage`, not evidence — copy percentages into your proof log if they matter.
- `VERIFY_PROFILE` only accepts `m0` today; any other value exits 1 with `verify profile '<x>' is not implemented`. There is no `m1` gate yet.
- Anti-gate-gaming is enforced: `.golangci.yml`, `tests/architecture_test.go`, `AGENTS.md`, `REVIEW.md` and simulator gates are CODEOWNERS-protected — a PR that weakens a gate to pass is itself a violation (AGENTS.md §5). After 5 failed attempts on a gate, stop and escalate with exact output; never shrink scope or loosen a gate.
- `govulncheck` needs the vulnerability DB — offline runs fail; that is environmental, report it as such.
- The `verify` aggregate job uses `if: always()` + `needs: [native]` — both arch jobs must be `success`; a cancelled or skipped native job fails the check.
