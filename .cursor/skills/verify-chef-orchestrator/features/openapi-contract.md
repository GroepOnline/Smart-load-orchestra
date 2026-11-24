# OpenAPI contract

Three OpenAPI 3.1.2 contracts define the whole API surface: `control-v1.yaml` (47 paths / 89 operations — management plane), `node-v1.yaml` (11 paths / 11 operations — node enroll, leases, WebSocket channel) and `telemetry-v1.yaml` (10 paths / 10 operations — read-mostly observability plus explicit mutations). `make verify-openapi` lints them with vacuum, regenerates the Go stubs and fails if the generated tree drifts.

## Sub-features

- `spec-lint` — `go tool vacuum lint -d -e -r api/vacuum-ruleset.yaml <spec>` per spec; ruleset extends `spectral:oas` recommended plus pinned `openapi-version` = 3.1.2, required `operationId` and required operation `description`.
- `codegen` — `go generate ./internal/httpapi/...` runs `oapi-codegen` (types + std-http-server + strict-server) into `server.gen.go` per plane, then `tools/generate-httpapi-tests.py` into `transport_gen_test.go`.
- `codegen-clean` — `git diff --exit-code internal/httpapi/` (and `--cached`, plus an untracked-files check) must pass: generated output must match the specs exactly.
- `transport-tests` — each plane's generated `TestStrictTransportResponses` / `TestStrictTransportRejectsInvalidRequests` exercises every route's response types over `httptest`.
- `contract-tests` — `tests/control_contract_test.go` pins transport details the generator can't (e.g. `If-Match`/`If-None-Match` declared-but-optional on `PutSchema`, SyncProposal follow-up chain) and `tests/bootstrap_test.go` validates `configs/bootstrap/platform-policy.json` against the 20 Draft 2020-12 entity schemas.

## How to get to it (user POV)

- An API designer edits `api/openapi/<plane>-v1.yaml`, then runs `make verify-openapi` (or the per-spec vacuum command for a fast lint).
- A consumer reads the generated strict-server interfaces in `internal/httpapi/<plane>/server.gen.go` — never hand-edited.
- CI runs `make verify-openapi` as phase 1 of `VERIFY_PROFILE=m0 make verify` on both native arches.

## Driving it with shell

Preconditions: repo root as cwd; `go` on PATH. First `go tool` invocation compiles the tool into the shared build cache — expect minutes once, seconds afterwards.

- **lint one spec** — `go tool vacuum lint -d -e -r api/vacuum-ruleset.yaml api/openapi/node-v1.yaml` → exit 0, no findings (repeat per spec; `make verify-openapi` loops `api/openapi/*-v1.yaml`).
- **full contract gate** — `make verify-openapi` → exit 0; internally: vacuum lint ×3, `go generate ./internal/httpapi/...`, then the three cleanliness checks on `internal/httpapi/`.
- **generated transport tests** — `go test -count=1 ./internal/httpapi/...` → `ok` for `control`, `node`, `telemetry`; includes `TestStrictTransportResponses` and `TestStrictTransportRejectsInvalidRequests` per plane.
- **repo contract tests** — `go test -count=1 ./tests/` → `ok`; covers schema validation of bootstrap config, control-contract pins and the AST architecture scanners.
- **drift detection (negative proof)** — after `go generate ./internal/httpapi/...`, `git status --porcelain internal/httpapi/` must be empty on a clean tree; a non-empty diff means specs and stubs disagree.

## Gotchas

- The exact lint invocation matters: the Makefile uses `vacuum lint -d -e -r api/vacuum-ruleset.yaml`. Dropping `-d`/`-e` or the ruleset changes which rules run — copy the Makefile line, don't improvise.
- `verify-codegen-clean` fails on *untracked* files under `internal/httpapi/` too, not just diffs — a stale `server.gen.go` left behind counts as drift.
- Never edit `server.gen.go` or `transport_gen_test.go` by hand; change the YAML (or `tools/generate-httpapi-tests.py` for test shape) and regenerate.
- Specs must stay OpenAPI 3.1.2 and entity schemas Draft 2020-12 (`schemas/*.schema.json`); the ruleset errors on any other `openapi:` version.
- Node-plane auth is contract-pinned: local JWKS JWT only, `jwt.sub == path.sysId`, TTL ≤ `node_jwt_max_ttl_sec`, and `System.status == online` for claim/renew. A spec change that weakens this fails review even if lint passes.
- `go generate` needs `python3` on PATH for the test generator and `oapi-codegen` via `go tool` — both are repo-pinned, no manual install.
- There is no running server behind these contracts at M0; a green `verify-openapi` proves the *contract artifacts*, not live endpoint behavior.
