---
name: verify-chef-orchestrator
description: Drive and prove the Smart-load-orchestra M0 surface — the four chef-* binaries, chef-server --planes validation, the three OpenAPI contracts, and the five make verify gates. Use when verifying a change end-to-end in this repo, reproducing a gate failure, or checking a candidate before a PR.
---

# verify-chef-orchestrator

Project-local verification skill for `GroepOnline/Smart-load-orchestra` (SPEC-BUILD-EXEC-01 v2.4, milestone M0). Grounded in the landed tree on 2026-11-24.

**M0 truth:** there is no HTTP listener, no daemon and no port yet. `internal/{auth,github,ilb,redisstore,runtime,storage,webhook}` are `doc.go` placeholders and `cmd/chef-server` only validates `--planes` before exiting. "Running the app" at M0 means building the four binaries into an isolated directory and invoking them as one-shot processes, plus running the `make verify` gates. Do not invent endpoints, ports or readiness probes — node-plane HTTP conformance is post-M0 work (A4.2).

## Launch

Prerequisites: Go 1.27.x (`go version`), GNU make, a checkout of this repo. Docker is only needed for the `verify-cluster` gate; `go tool` builds vacuum/revive/oapi-codegen/govulncheck from `go.mod` on first use (one-time compile, can take minutes — reuse prewarmed `GOMODCACHE`/`GOCACHE` under `runtime/cache/` if available).

M0 has no server to keep alive. Launch = one isolated build, then one-shot invocations.

1. Build the four binaries into a per-run directory (CGO off, per AGENTS.md §2):

   ```bash
   REPO_ROOT="$(git rev-parse --show-toplevel)"
   BIN_DIR="$(mktemp -d /tmp/chef-verify-bin.XXXXXX)"
   CGO_ENABLED=0 go build -o "$BIN_DIR" ./cmd/...
   ```

   `make build` is **not** sufficient for driving: it runs `CGO_ENABLED=0 go build ./cmd/...` without `-o`, and the Go tool discards executables when a pattern matches multiple main packages — it is a compile check only and leaves no `chef-*` files behind.

2. "Readiness" for a one-shot binary is its exit code plus the stderr contract (see Drive). There is no port probe: nothing in M0 binds a socket.

3. Teardown: `rm -rf "$BIN_DIR"` — only the directory this run created. Evidence lives outside it (see Evidence) and must survive.

## Doctor

Read-only checks; run first whenever anything looks off. A healthy M0 build answers all of these:

```bash
BIN_DIR=/tmp/chef-verify-bin.XXXXXX   # the dir from Launch

# 1. All four binaries exist and are executable
test -x "$BIN_DIR/chef-server" && test -x "$BIN_DIR/chef-runner" \
  && test -x "$BIN_DIR/chef-bridge" && test -x "$BIN_DIR/chef-cli"

# 2. Provenance: static build stamped with this checkout's HEAD
go version -m "$BIN_DIR/chef-server" | grep -E 'CGO_ENABLED=0|GOARCH=|vcs\.revision'
git -C "$REPO_ROOT" rev-parse HEAD    # vcs.revision must equal this SHA

# 3. Behaviour probes (no side effects, CHEF_LISTEN_ADDR unset):
#    valid planes exit 0, bare chef-cli prints usage and exits 1
"$BIN_DIR/chef-server" --planes=control; echo "rc=$?"
"$BIN_DIR/chef-cli"; echo "rc=$?"
```

These probes leave `--listen` and `CHEF_LISTEN_ADDR` unset, so nothing binds. `chef-server` only listens (serving `/healthz`, `/readyz` and `/metrics`) when one of them supplies an address; a port that answers during the probes is not from this build, so do not drive it.

## Drive

Pick a feature file under `features/` and follow its recipe. The harness is the shell plus the built binaries and `go tool`/`make` gates — no browser, PTY or HTTP client is needed at M0. Each feature file lists its own sub-features, user entry points, exact commands and observable end states.

- `features/cli-binaries.md` — all four `cmd/` binaries: the build contract, the silent `chef-runner` no-op, the `chef-bridge`/`chef-cli` bare-usage exit 1, `chef-server` flag parsing, the `--help` quirk.
- `features/server-planes.md` — the `--planes` validation matrix and the optional `/healthz`, `/readyz`, `/metrics` listener (the only runtime behaviour `chef-server` has at M0).
- `features/openapi-contract.md` — the three OpenAPI 3.1.2 specs, vacuum lint, `go generate` codegen cleanliness, generated transport tests.
- `features/architecture-gates.md` — the five `make verify` phases, AST scanners, coverage floors, the Valkey cluster smoke (needs Docker), govulncheck.

Fastest full smoke (build + doctor + CLI matrix + race tests + vacuum lint + local hygiene scripts):

```bash
.cursor/skills/verify-chef-orchestrator/scripts/verify-smoke.sh
```

Environment overrides: `VERIFY_EVIDENCE_DIR` (default `<repo>/runtime/verify-evidence`), `VERIFY_BIN_DIR` (default a fresh `mktemp -d`, removed on exit), `VERIFY_SMOKE_UNIT=0` to skip the `go test -race` slice, `VERIFY_SMOKE_VACUUM=0` to skip the spec lints, `VERIFY_SMOKE_HYGIENE=0` to skip the three local hygiene scripts, `KEEP_BIN=1` to keep the binaries for debugging.

Full gate run — what CI's `verify` check does on each native arch:

```bash
make build && VERIFY_PROFILE=m0 make verify
```

Requires Docker for `verify-cluster` (testcontainers Valkey cluster). On a host without Docker, run the other four phases and report the cluster gate as skipped with the attempted command — never count it as verified.

The separate `Structural hygiene` CI job (`.github/workflows/hygiene.yml`) runs `tools/check-agents-md.sh`, `tools/check-large-files.sh`, and `tools/check-todo-debt.sh`, plus `gitleaks detect --source . --no-banner --redact` and YAML validation. The smoke runs only the three scripts; see `features/architecture-gates.md` for the full local commands.

## Evidence

Proof artifacts go to `runtime/verify-evidence/` at the repo root (untracked scratch space; the main checkout already keeps `runtime/reports/` and siblings there). Per-run layout:

```
runtime/verify-evidence/
  smoke-proof.log            # transcript written by verify-smoke.sh
  <feature>/<case>.log       # optional per-case captures for manual drives
```

`verify-smoke.sh` writes `smoke-proof.log` inside `VERIFY_EVIDENCE_DIR`. Manual drives append captures with `date -u`, the exact command line, stdout, stderr and exit code. Proof standards:

- Exercise the real entry point — the built binaries and the `make`/`go tool` gates — never internal setters or test-only hooks (there are none at M0 anyway).
- Capture the action and the resulting state: for CLI drives that is stdout + stderr + exit code; for gates it is the gate's own output plus `git status`/`git diff` cleanliness where relevant (e.g. `verify-codegen-clean` requires a clean `internal/httpapi/` diff).
- Record provenance (`go version -m` output) with each run so the binary can be tied to a SHA.
- A skipped gate is reported with the attempted command and the unmet precondition (e.g. `docker: command not found`), never counted as verified. M0 has no HTTP surface, so never claim endpoint behaviour — contract coverage lives in `internal/httpapi/*/transport_gen_test.go` and `tests/`.

## Cleanup

- Remove only what the run created: `rm -rf "$BIN_DIR"` (the `mktemp -d` directory). `verify-smoke.sh` does this via trap on exit; `KEEP_BIN=1` disables it for debugging.
- M0 starts no daemons and binds no ports, so there is normally nothing to kill. If a future milestone adds listeners, track this run's PIDs in a run-owned file (`$VERIFY_EVIDENCE_DIR/pids-$RUN_ID`) and kill only those PIDs — never `pkill -f chef-` or kill by process name, which can hit binaries belonging to other lanes on a shared machine.
- Never delete `runtime/verify-evidence/` — proof artifacts survive teardown by design.
- `coverage.out` and `.bin/` are gitignored build residue from the gates; removing them is optional and safe.
- After cleanup, confirm: the evidence file still exists, `pgrep -f 'chef-(server|runner|bridge|cli)'` shows no processes started by this run, and no listener was ever bound.

## Helpers

`scripts/verify-smoke.sh` — executable, self-contained smoke proof:

```bash
# from any checkout/worktree of this repo
.cursor/skills/verify-chef-orchestrator/scripts/verify-smoke.sh

# with overrides
VERIFY_EVIDENCE_DIR=/abs/path/to/evidence \
VERIFY_BIN_DIR=/abs/path/to/bin \
VERIFY_SMOKE_UNIT=0 \
  .cursor/skills/verify-chef-orchestrator/scripts/verify-smoke.sh
```

It builds all four binaries into a fresh `mktemp -d` (or `VERIFY_BIN_DIR`), runs the doctor probes, drives the `--planes`/stub contract matrix, runs the vacuum lint slice over the three specs, optionally runs `go test -race -count=1` over `./...` and runs the three local hygiene scripts by default, appends every command's stdout/stderr/exit code to `smoke-proof.log`, and removes only a bin dir it created on exit. Exit code 0 means every assertion passed; a non-zero exit means at least one contract check failed and the log names which.
