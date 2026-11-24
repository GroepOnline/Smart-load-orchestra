## Summary

<!-- What does this PR change and why? Keep it short; detail belongs in the diff. -->

**Linear Issue:** `1GR-XXXX` — <!-- issue title -->
**Spec:** Notion `SPEC-BUILD-EXEC-01` v2.4 · **Project:** Linear `P-1GR-36`
<!-- Linear (P-1GR-36) is leading for issues/planning; Notion for the spec; this repo for code/PRs (AGENTS.md §1). -->

## Exact Head SHA & Scope Check

- **Head SHA:** `<paste full 40-char SHA of the pushed head>`
- **Base:** `main` @ `<merge-base SHA>`
- **Milestone/atom:** <!-- e.g. M0 / the Linear issue's assigned package -->

### Scope checklist (REVIEW.md Laag A · AGENTS.md §1)

v1 is **headless, 100% API-first** for **ephemeral workloads** only. Confirm none of the following is introduced:

- [ ] No UI code (`chefgroep-status` stays a separate surface)
- [ ] No `POST /mcp`, `modelcontextprotocol/go-sdk`, or any MCP endpoint
- [ ] No `Agent`/`Experiment` entities (`/agents`, `/experiments`, `origin_chain`, `llm_tokens`)
- [ ] No long-running services (`chefgroep-fleet`) or `PLT-AUT-01` Automations
- [ ] No external decision-models added as a v1 dependency
- [ ] The diff stays inside the Linear issue's assigned atom/milestone

## Zero-Hardcode Checklist (AGENTS.md §3)

- [ ] **Klasse A** (protocol/RFC constants) lives only in `internal/{runtime,github,storage,webhook}` and every constant carries a `source:` URL + `checked:` `YYYY-MM-DD` comment (enforced by `TestZeroHardcodeCompliance`)
- [ ] **Klasse B** (trust roots) comes only from env-vars / read-only secret-files in `cmd/*/main.go`
- [ ] **Klasse C** (policy, ILB thresholds, PSI limits, timers, `limits[]`, `runner_image_max_age_days`, `CacheStore`, `control_endpoints[]`, `dispatch_mode`, `dedupe_policy`) is data/config — bootstrap defaults in `configs/bootstrap/`
- [ ] No literal `cgat_`-prefix, provider limits, or timers hardcoded in non-test Go
- [ ] No `time.Now()` in `internal/{domain,ilb,redisstore}` (`forbidigo`)
- [ ] Lua/Go boundary respected: all floating-point ILB math (`detmath`, `score_micro`, top-K, EWMA/UCB1) in Go; Lua only O(1) atomic transitions + integer counters via `ARGV` `now_ms`
- [ ] Depguard respected: no `github.com/docker/docker`, `github.com/gorilla/websocket`, `github.com/modelcontextprotocol/go-sdk`

## `make verify` Evidence — all 5 phases, exit code 0

| Phase | What it runs | Result | Evidence (CI run / pasted output) |
|---|---|---|---|
| `verify-openapi` | `vacuum lint -r api/vacuum-ruleset.yaml` (0 errors) + `go generate ./internal/httpapi/...` + `git diff --exit-code internal/httpapi/` | ⬜ pass ⬜ fail ⬜ n/a | |
| `verify-lint` | `golangci-lint run ./...` + `revive -config revive.toml ./...` | ⬜ pass ⬜ fail ⬜ n/a | |
| `verify-unit-pbt-cov` | `go test -race -count=1 ./...` (CGO enabled) + `tools/check-coverage` + `tests/architecture_test.go` | ⬜ pass ⬜ fail ⬜ n/a | coverage ≥85% `domain`/`ilb`/`redisstore`, ≥80% rest |
| `verify-cluster` | `go test -race -tags=integration ./tests/integration/...` | ⬜ pass ⬜ fail ⬜ n/a | |
| `verify-security` | `govulncheck ./...` | ⬜ pass ⬜ fail ⬜ n/a | |

> **Note on `n/a`:** Only for docs/governance-only PRs (or before `GNUmakefile` lands in M0), with a brief justification in the Evidence column. All code/schema/config PRs require exit code `0` across all 5 phases (`AGENTS.md` §5, `REVIEW.md` §2 Laag C).

<!--
Paste real command output or link the CI run for each phase. Per REVIEW.md §2 Laag C,
a claimed pass without evidence is a [BLOCKER]. `n/a` is only valid for docs/governance-only
PRs (or before `GNUmakefile` lands in M0) and must carry a brief justification.
Run `go test -race` with CGO_ENABLED=1; release binaries build with CGO_ENABLED=0 (AGENTS.md §2).
-->

## Security & Review Notes

- [ ] No plaintext secrets, tokens, or credentials in code, Valkey payloads, logs, or this PR
- [ ] Every outbound Go HTTP client sends `User-Agent: chefgroep-exec-<component>/<version>`
- [ ] Plane 2 (`/v1/node/*`) accepts only local JWKS JWTs (`jwt.sub == path.sysId`, TTL ≤ `node_jwt_max_ttl_sec`); planes 1 & 3 introspection stays conditional and fail-closed (`503` on mutations)
- [ ] Fencing preserved: fence mismatch → `409 ERR_FENCE_MISMATCH`; expired leases on `jit_ephemeral`/`external-ci`/`http-burst`/`cd` go to `reconciling`, never blindly back to `queued`
- [ ] ETag semantics intact: `If-None-Match: *` for create-only PUT (`412`); `If-Match: "rev-<n>"` for updates/deletes (`428`/`412`)
- [ ] Version pins respected: `oapi-codegen >= v2.8.1` (GHSA-qf68-jmvg-6fww), Valkey `9.0`/`9.1` (no Redis `8.0`), Go `1.27.x`
- [ ] CODEOWNERS-protected files (`.github/`, `AGENTS.md`, `REVIEW.md`, `.golangci.yml`, `revive.toml`, `GNUmakefile`, `tests/architecture_test.go`, `internal/ilb/*sim*`, `tools/check-coverage*`, `api/vacuum-ruleset.yaml`) changed only inside this PR's own atom — no gate-gaming
- [ ] No unfounded `//nolint`, disabled linters, or weakened gates

## Review protocol

Per `REVIEW.md`: the reviewer reads `AGENTS.md` → `REVIEW.md` (§4 learned patterns, §5 log) → the Linear issue + Notion spec → the **full diff plus real `make verify` output** (never the builder's summary alone). Verdict is one of `APPROVE` / `REQUEST_CHANGES` / `BLOCK_SCOPE_DRIFT` with findings tagged `[BLOCKER]` / `[SHOULD_FIX]` / `[NIT]`.
