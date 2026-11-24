# Chef orchestrator verification map

This directory is the maintained source for verifying the user-facing behavior of Smart-load-orchestra at milestone M0. Read the index before driving, then use the matching feature file as the recipe.

## Baseline preconditions

- Work from a checkout of this repo (`git rev-parse --show-toplevel` = repo root). Worktrees are fine.
- Go 1.27.x and GNU make on `PATH`. `GOCACHE`/`GOMODCACHE` may point into the main checkout's `runtime/cache/` if prewarmed there; otherwise use normal Go cache locations.
- Build the four binaries into a fresh dir: `BIN_DIR="$(mktemp -d /tmp/chef-verify-bin.XXXXXX)"; CGO_ENABLED=0 go build -o "$BIN_DIR" ./cmd/...`
- `make build` alone does NOT produce runnable binaries — `go build ./cmd/...` without `-o` discards executables for multiple main packages. It is a compile check only.
- M0 binds no ports and starts no daemons. There is no server to health-check; readiness is an exit code.
- Evidence goes to `runtime/verify-evidence/` at the repo root (override with `VERIFY_EVIDENCE_DIR`). Never drive binaries from a directory this run did not create.

## Driving conventions

- Start every recipe from the baseline state unless its preconditions say otherwise.
- Treat every command as literal. Quote flags and values exactly — plane names are case-sensitive and whitespace is significant.
- Run CLI drives through the built binaries in `$BIN_DIR`, not `go run` (build stamps `vcs.revision`, which `go run` also does but slower and without the isolated artifact).
- Run gate drives through `make` targets or the exact `go tool` invocations shown; do not substitute similar-looking commands.
- The fast path for everything at once is `.cursor/skills/verify-chef-orchestrator/scripts/verify-smoke.sh`.
- Restore mutated state after a drive. `verify-openapi` regenerates `internal/httpapi/` in place — a clean `git diff` afterwards is itself part of the proof.

## Proof and skip reporting

- Capture the command, stdout, stderr and exit code for every drive — not just the final result.
- CLI proof includes the exact argv and the full stderr text (e.g. `unknown plane "bogus"`).
- Gate proof includes the gate's own output plus repo cleanliness where the gate asserts it (`verify-codegen-clean` = `git diff --exit-code internal/httpapi/`).
- Record `go version -m "$BIN_DIR/chef-server"` provenance (CGO_ENABLED, GOARCH, vcs.revision) once per run.
- Report an unreachable gate with the attempted command and the unmet precondition (e.g. no Docker for `verify-cluster`, no network for the golangci-lint download or govulncheck DB).
- Do not report a skipped gate or feature as verified through a different path.
- M0 has no HTTP surface: never claim endpoint behavior. Contract coverage lives in generated transport tests and `tests/`.

## Feature entry contract

Each feature file starts with an H1 title and one paragraph describing the user-visible behavior. It then uses exactly four H2 sections in this order.

1. `Sub-features` lists short IDs with one line for each behavior.
2. `How to get to it (user POV)` lists every user entry point.
3. `Driving it with <harness>` starts with `Preconditions:` and uses labeled bullets that pair each user action with an exact command and observable result.
4. `Gotchas` lists traps that can waste or invalidate a verification run.

Keep implementation details out of the map. Name only user paths, stable handles, required state, commands, and observable proof.

## Features

- [CLI binaries](./cli-binaries.md) covers building and driving all four `cmd/` binaries, including the reserved `chef-runner` no-op and the `chef-bridge`/`chef-cli` bare-usage exits.
- [Server planes](./server-planes.md) covers the `chef-server --planes` validation contract and the optional health/metrics listener — the only runtime behavior at M0.
- [OpenAPI contract](./openapi-contract.md) covers the three specs, vacuum lint, codegen cleanliness and contract tests.
- [Architecture gates](./architecture-gates.md) covers the five `make verify` phases, coverage floors and the native CI matrix.
