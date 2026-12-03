# Label Taxonomy — `GroepOnline/Smart-load-orchestra`

Canonical label set for issues and PRs in this repository. Linear project `P-1GR-36` remains the leading tracker for planning (`AGENTS.md` §1); these labels classify the GitHub-side mirror.

## Usage rules

- Apply **exactly one** `type:*` and **at most one** `priority:*` per issue/PR.
- Apply **any number** of `area:*` labels — one per affected plane/component.
- `insight:auto` is reserved for the error-to-insight workflow and is never a
  substitute for a `type:*` label; generated issues still carry `type:bug`.
- Label names are case-sensitive and use the `<group>:<value>` convention. Do not create aliases.
- These labels are managed as code-adjacent infrastructure: changes to this file and the live labels land via PR + `chef-gh label create ... --force` (never delete or rename labels; converge color/description only for taxonomy labels).

## Priority

| Label | Color | Description |
|---|---|---|
| `priority:p0` | `B60205` | Drop everything — production-blocking defect, security incident, or spec-critical gate failure. |
| `priority:p1` | `D93F0B` | High — required for the current milestone/atom to land. |
| `priority:p2` | `FBCA04` | Normal — planned work, next in queue after p0/p1. |
| `priority:p3` | `0E8A16` | Low — nice-to-have, cleanup, or post-v1 candidate. |

## Type

| Label | Color | Description |
|---|---|---|
| `type:bug` | `D73A4A` | Defect report or fix — unexpected behavior against SPEC v2.4. |
| `type:feature` | `0075CA` | New capability inside v1 scope (headless, API-first, ephemeral workloads). |
| `type:chore` | `BFD4F2` | Maintenance, tooling, templates, governance, dependency hygiene. |
| `type:security` | `EE0701` | Security fix, hardening, vulnerability response, or secret-handling change. |
| `type:docs` | `0075CA` | Documentation-only change (AGENTS.md, REVIEW.md, specs, runbooks). |

## Area

| Label | Color | Description |
|---|---|---|
| `area:control` | `5319E7` | Control plane — `chef-server --planes=control`, Vlak 1/3 APIs, job/attempt lifecycle. |
| `area:node` | `1D76DB` | Node plane — `/v1/node/*`, `chef-runner`, leases, fencing, self-fencing. |
| `area:telemetry` | `006B75` | Telemetry plane — metrics, events, observability surfaces. |
| `area:ilb` | `C2E0C6` | ILB scoring & scheduling — `internal/ilb`, `detmath`, `score_micro`, EWMA/UCB1, `DecisionTrace`. |
| `area:storage` | `F9D0C4` | Valkey/Redis store — Lua scripts, `DurabilityPin` (`internal/redisstore`). |
| `area:ci` | `FEF2C0` | CI workflows, `make verify` gates, coverage/architecture scanners, release tooling. |
| `area:deps` | `0366D6` | Dependency updates and version pins — Go modules, `go tool` pins, Valkey/Redis compatibility. |

## Automation

| Label | Color | Description |
|---|---|---|
| `insight:auto` | `5319E7` | Created or updated by the error-to-insight workflow; dedupe markers in the body are machine-owned. |

`insight:auto` labels an issue, not a person or a priority. The workflow lists
open issues with this label to decide between creating, commenting and
skipping; removing it detaches an issue from automatic dedupe.

## Recreate / converge (idempotent)

```sh
# Example — run once per label; --force converges color/description if it already exists.
chef-gh label create 'priority:p0' --color B60205 --description 'Drop everything — production-blocking defect, security incident, or spec-critical gate failure.' --force
```

Pre-existing GitHub default labels (`bug`, `enhancement`, `documentation`, `duplicate`, `good first issue`, `help wanted`, `invalid`, `question`, `wontfix`) are left untouched — the taxonomy above is additive.
