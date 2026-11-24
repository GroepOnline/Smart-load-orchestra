# CLI binaries

The four `cmd/` entrypoints: `chef-server` validates the `--planes` flag and exits successfully without listening only if neither `--listen` nor `CHEF_LISTEN_ADDR` supplies an address. `chef-runner` is still a reserved no-op stub that exits 0 silently, and `chef-bridge`/`chef-cli` expose command surfaces that print usage and exit 1 when called bare. All four must build as static binaries and behave per this contract.

## Sub-features

- `build-all` — `CGO_ENABLED=0 go build -o <dir> ./cmd/...` produces exactly four executables.
- `chef-server-flag` — `--planes` accepts a comma-separated subset of `control,node,telemetry`; anything else exits 1 with a stderr message.
- `chef-server-args` — positional arguments are rejected with `unexpected arguments: [...]`.
- `stubs-noop` — `chef-runner` still produces no output and exits 0; `chef-bridge` and `chef-cli` print usage to stderr and exit 1 without a subcommand.
- `make-build-check` — `make build` compiles all packages but writes no binaries (compile check only).

## How to get to it (user POV)

- A developer or agent in the repo root runs `make build` (compile check) or `CGO_ENABLED=0 go build -o "$BIN_DIR" ./cmd/...` (real binaries).
- CI `.github/workflows/verify.yml` runs `make build` on `ubuntu-24.04` (amd64) and `ubuntu-24.04-arm` (arm64) before `VERIFY_PROFILE=m0 make verify`.
- A user invokes `./chef-server --planes=control,node` (or `-planes`, or `--planes a,b`) to select planes; `chef-runner` currently does nothing and exits 0, while `chef-bridge` and `chef-cli` need a subcommand and print their usage block when run bare.

## Driving it with shell

Preconditions: `$BIN_DIR` holds the four binaries from the Launch recipe; `REPO_ROOT` is the repo root.
For the `chef-server` smoke examples that expect exit 0, leave `CHEF_LISTEN_ADDR` unset or empty and omit `--listen`.

- **Build produces four binaries** — `ls "$BIN_DIR"` → exactly `chef-server chef-runner chef-bridge chef-cli`, each executable. `CGO_ENABLED=0 go build -o "$BIN_DIR" ./cmd/...` exits 0.
- **chef-server accepts the default** — `"$BIN_DIR/chef-server"` → exit 0, no output (defaults to `control,node,telemetry`).
- **chef-server accepts subsets and reorderings** — `"$BIN_DIR/chef-server" --planes=control`, `--planes=node,telemetry`, `--planes=telemetry,control,node` → all exit 0.
- **chef-server rejects a bad plane** — `"$BIN_DIR/chef-server" --planes=bogus` → exit 1, stderr `unknown plane "bogus"`.
- **chef-server rejects duplicates** — `--planes=control,control` → exit 1, stderr `duplicate plane "control"`.
- **chef-server rejects positional args** — `"$BIN_DIR/chef-server" extra` → exit 1, stderr `unexpected arguments: [extra]`.
- **chef-runner is a silent no-op** — `"$BIN_DIR/chef-runner"` → exit 0 with empty stdout and stderr.
- **chef-bridge and chef-cli need a subcommand** — `"$BIN_DIR/chef-bridge"` and `"$BIN_DIR/chef-cli"` → exit 1, stderr carries the usage block.
- **make build is a check, not an install** — `make -C "$REPO_ROOT" build` exits 0 and leaves no new `chef-*` files in the repo root.
- **provenance** — `go version -m "$BIN_DIR/chef-server"` shows `CGO_ENABLED=0`, host `GOARCH`, and `vcs.revision` equal to `git -C "$REPO_ROOT" rev-parse HEAD`.

## Gotchas

- `make build` discards the executables: `go build` with a multi-package pattern and no `-o` only checks that packages compile. Do not look for `chef-server` in the repo root afterwards — build with `-o` into your own dir.
- `--help` exits **1**, not 0: the flag package prints usage plus `flag: help requested` to stderr and `main` treats any parse result as failure. Do not assert help-as-success.
- zsh does not word-split unquoted variables: `"$BIN_DIR/chef-server" $ARGS` passes `$ARGS` as ONE argv element. Pass flags literally or use an array (`"${(@s:,:)ARGS}")` is fragile — just write the flags out).
- Plane values are exact lowercase and untrimmed: `--planes="control, node"` fails with `unknown plane " node"`; `--planes=CONTROL` fails; `--planes=` and `--planes control,,node` fail with `unknown plane ""`.
- Repeating the flag is silently last-wins: `--planes control --planes node` validates only `node` and exits 0 if no listen address is configured. Do not treat it as an error.
- `chef-runner` exiting 0 silently is the contract, not a broken build — it has no `--version` or `--help` output to check. Likewise, `chef-bridge` and `chef-cli` exiting 1 with usage on stderr when called without a subcommand is the contract, not a crash.
- `go run ./cmd/chef-server --planes=bogus` works for quick checks but rebuilds each time; prefer the isolated `$BIN_DIR` binaries for proof runs.
