# Server planes

`chef-server --planes` is the only runtime behavior at M0: it parses a comma-separated plane list and validates it against the domain contract in `internal/domain/planes.go` (`control`, `node`, `telemetry` — non-empty, unique, exact match). Any violation exits 1 with a precise stderr message. Without a listen address (`--listen` or `CHEF_LISTEN_ADDR`), validation success exits 0; with one, the server stays up and serves only `/healthz`, `/readyz` and `/metrics`. No plane API is started yet.

## Sub-features

- `default-planes` — no flag → `control,node,telemetry`, exit 0.
- `subset-selection` — any non-empty subset of the three planes, any order, exit 0.
- `single-dash-and-equals` — `-planes=x` and `--planes x` and `--planes=x` all parse (Go flag package).
- `last-flag-wins` — repeated `--planes` keeps only the last value.
- `reject-unknown` — any value outside the three names → `unknown plane "<v>"`, exit 1.
- `reject-duplicate` — repeated plane in one list → `duplicate plane "<v>"`, exit 1.
- `reject-empty-element` — `--planes=`, `--planes control,,node` → `unknown plane ""`, exit 1.
- `reject-trailing-args` — positional args after flags → `unexpected arguments: [...]`, exit 1.

## How to get to it (user POV)

- A user runs `./chef-server` (all planes), `./chef-server --planes=control`, `./chef-server --planes control,node`, or `./chef-server -planes=telemetry`.
- The flag's own usage line reads `-planes string   comma-separated planes (default "control,node,telemetry")`.
- In later milestones the same flag is expected to select which planes the server process runs; at M0 it only proves the selection parses.

## Driving it with shell

Preconditions: `$BIN_DIR/chef-server` built per the Launch recipe; run from anywhere (the binary takes no path arguments). Leave `CHEF_LISTEN_ADDR` unset or empty and omit `--listen`, otherwise every "exit 0" case below starts the health listener and keeps running instead of exiting.

- **default is all three planes** — `"$BIN_DIR/chef-server"` → exit 0, empty stdout/stderr.
- **explicit full set** — `--planes=control,node,telemetry` → exit 0.
- **subset, any order** — `--planes=telemetry,control` and `--planes=node` → exit 0.
- **space-separated flag value** — `--planes control` (two argv words) → exit 0.
- **single-dash long-ish form** — `-planes=telemetry` → exit 0.
- **repeated flag, last wins** — `--planes control --planes node` → exit 0 (validates `node` only; earlier value discarded silently).
- **unknown plane** — `--planes=worker` → exit 1, stderr exactly `unknown plane "worker"`.
- **case sensitivity** — `--planes=Control` → exit 1, `unknown plane "Control"`.
- **embedded whitespace** — `--planes="control, node"` → exit 1, `unknown plane " node"`.
- **duplicate** — `--planes=control,control` and `--planes=node,telemetry,node` → exit 1, `duplicate plane "..."`.
- **empty list element** — `--planes=` and `--planes control,,node` → exit 1, `unknown plane ""`.
- **trailing positional arg** — `--planes control node` → exit 1, `unexpected arguments: [node]`.
- **help is a failure exit** — `--help` or `-h` → usage on stderr, `flag: help requested`, exit 1.

## Gotchas

- There is no "at least one plane is required" path reachable via the flag: `--planes=` splits to `[""]` which fails as `unknown plane ""` before emptiness is considered. The `len(planes)==0` branch in `ValidatePlanes` is only reachable from Go callers passing an empty slice, not from the CLI.
- `strings.Split` does no trimming: spaces, tabs and case all become part of the plane name and fail as `unknown plane`. Quote values tightly.
- Flag parsing stops at the first non-flag arg, so `--planes control node` treats `node` as positional → `unexpected arguments`, not a second plane.
- Without a listen address, exit code is the only success signal — stdout and stderr are empty on success. A silent exit 0 is correct, not suspicious.
- The validation lives in `internal/domain/planes.go` (`ValidatePlanes`, `Plane` constants); `cmd/chef-server/main.go` only wires the flag. If the plane set changes, both the constants and this map must be updated together.
- Do not infer plane runtime behavior (plane endpoints, JWT scopes) from this flag at M0 — the plane APIs do not exist yet and their HTTP surface is contract-only, see `openapi-contract.md`. The only listener is the optional `/healthz`, `/readyz` and `/metrics` endpoint behind `--listen`/`CHEF_LISTEN_ADDR`.
