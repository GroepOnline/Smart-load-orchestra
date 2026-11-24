# Plane-2 conformance suite (A4.2)

Black-box HTTP/WS conformance checks for the node plane contract in
[`api/openapi/node-v1.yaml`](../../api/openapi/node-v1.yaml), per `AGENTS.md`
v2.4 §4 (Rust-door open). Any conforming Go **or future Rust** runner/server
implementing `/v1/node/*` must pass this suite unchanged.

## Running

```sh
# default: in-memory reference Plane-2 server, fully deterministic
go test -race -count=1 ./tests/conformance/

# against a live server (any conforming implementation)
CHEF_CONFORMANCE_TARGET_URL=http://127.0.0.1:8080 go test -race -count=1 ./tests/conformance/
```

`CHEF_CONFORMANCE_TARGET_URL` swaps the target only; every check, fixture
contract and assertion stays identical. Stateful checks skip (with a logged
reason) when the operator has not provisioned the fixtures below.

## What is verified

| Check | Contract invariant | Expected |
| --- | --- | --- |
| `UserAgent` | `User-Agent: chefgroep-exec-<component>/<version>` on every request | missing/malformed → `403` problem+json |
| `Authentication` | local JWKS JWT only: signature, `alg != none`, expiry, audience `node`, `exp-iat <= node_jwt_max_ttl_sec` (600 s), non-empty `sub` | any failure → `401` |
| `SubjectBinding` | `jwt.sub == path.sysId`; attempt/registration lookups bind `sub` to the owning system | mismatch → `403` |
| `SystemStatusGate` | `System.status == "online"` (exact match) for claim **and** renew; `draining`, `offline`, `paused`, non-canonical `active` all reject | `403` |
| `Fencing` | `X-Fence-Token` required; missing/malformed/`<1`/stale → Lua nil-check semantics | `409` + `code: ERR_FENCE_MISMATCH` |
| `Idempotency` | `Idempotency-Key` required on every mutation; same key+body replays stored response; key reuse with different body conflicts | `400` / replay / `409` |
| `EnrollFlow` | `POST /enroll` → `202 Registration`; `GET .../status`; `ws-ticket`; `heartbeat` — full schema validation | `202`/`200`/`202` |
| `ClaimFlow` | `offered → claimed → running → succeeded`; fence ≥ 1, monotonic `revision`, idempotent claim replay, terminal-state rejection | per contract |
| `AttemptMutations` | credentials, presign, logs, complete; zombie takeover: expired lease → re-claim increments fence → stale fence `409 ERR_FENCE_MISMATCH` | per contract |
| `Channel` | `GET .../channel` WS upgrade → `101`; `NodeFrame` shape `{type, sequence, payload}`; monotonic server sequence; negatives → `401`/`403`/`404`/`400` | per contract |
| `NotFound` | unknown `regId`/`sysId`/`attId`, unknown route, wrong method | `404` / `405` problem+json |
| `Validation` | malformed JSON → `400`; schema violations (missing fields, `additionalProperties`, enum/range) → `422` | `400`/`422` |
| `ProblemShape` | every error is `application/problem+json` with `type`, `title`, `status` (echoing the HTTP code), optional `detail`/`instance`/`code`, `additionalProperties: false` | RFC 9457 |

### Status-code interpretation notes

The OpenAPI document enumerates statuses but not every mapping; the
reference server (`mock.go`) fixes these interpretations, which the suite
asserts verbatim:

- UA/authN failures are admission rejections → `403`/`401` (not `400`).
- `System.status != online` on claim/renew → `403` (node admission), checked
  **after** subject binding and resource existence.
- Missing/malformed/zero/negative/stale `X-Fence-Token` → `409
  ERR_FENCE_MISMATCH` (mirrors `tonumber(ARGV[fence]) ~= current` in the Lua
  scripts; a missing header is treated as nil).
- Missing `Idempotency-Key` → `400`; key reuse with different payload →
  `409`; replay returns the byte-identical stored response.
- Syntactically invalid JSON → `400`; well-formed JSON violating the schema
  (`additionalProperties: false`, enums, minima) → `422`.
- Non-online system spellings are rejected by **exact**
  `status == "online"` comparison — never a deny-list. `offline`/`active`
  are non-canonical and must fail just like `draining`/`paused`.

`If-Match`/`If-None-Match` (`412`/`428`) are control-plane entity-write
semantics (`control-v1.yaml`); Plane-2 mutations express concurrency via
`Idempotency-Key` replay, fence tokens and monotonic `revision` — all covered
above.

## Live-target environment contract

| Variable | Purpose |
| --- | --- |
| `CHEF_CONFORMANCE_TARGET_URL` | Base URL of the server under test (required for live mode) |
| `CHEF_CONFORMANCE_SYS_ID` | `sys_` ULID of an **online** system you control |
| `CHEF_CONFORMANCE_TOKEN` | Valid node JWT for `SYS_ID` |
| `CHEF_CONFORMANCE_TOKEN_WRONG_SUBJECT` / `_EXPIRED` / `_OVERSIZED_TTL` / `_WRONG_AUDIENCE` / `_MISSING_SUBJECT` | Scenario JWTs (optional; missing → those subtests skip) |
| `CHEF_CONFORMANCE_TOKEN_CMD` | Fallback minter: `sh -c '<cmd>' chef-token <sysId> <kind>` printing a JWT on stdout; covers foreign-system tokens (`$1`=sysId, `$2`=kind) |
| `CHEF_CONFORMANCE_REG_ID` | An existing registration bound to `SYS_ID` (optional) |
| `CHEF_CONFORMANCE_ATTEMPT_OFFERED` | CSV of `att_` ids in `offered` state on the online system |
| `CHEF_CONFORMANCE_ATTEMPT_RUNNING` + `_FENCE` | `att_` id in `claimed`/`running` + its current fence token |
| `CHEF_CONFORMANCE_ATTEMPT_EXPIRED` + `_FENCE` | Running attempt whose lease already expired (zombie takeover) |
| `CHEF_CONFORMANCE_ATTEMPT_CLAIM_REJECT` | CSV of `sysId/attId` — offered attempts on **non-online** systems |
| `CHEF_CONFORMANCE_ATTEMPT_RENEW_REJECT` | CSV of `sysId/attId:fence` — running attempts on non-online systems |
| `CHEF_CONFORMANCE_ATTEMPT_CLAIM_FOREIGN` | Offered attempt bound to a *different* online system |
| `CHEF_CONFORMANCE_ATTEMPT_FOREIGN` + `_FENCE` | Running attempt bound to a different online system |
| `CHEF_CONFORMANCE_ATTEMPT_RECONCILING` + `_FENCE` | Attempt in `reconciling` state |

`bad-signature` tokens are derived client-side by corrupting the signature
segment of the valid token; `alg=none` and malformed JWTs are constructed
inline — no extra variables needed.

## Porting to Rust (A4.2 target)

The suite is deliberately black-box: `Suite` (`suite.go`) only needs an HTTP
client, a token minter and the fixture map. A Rust port reproduces:

1. The 13 check groups above, in the same order (list fixtures are consumed
   sequentially).
2. `TokenKind` scenarios as JWT claim mutations (`sub`, `aud`, `iat`/`exp`,
   bad signature, missing `sub`).
3. The `reqOpts`/`resp` request shape: mandatory UA, `Authorization: Bearer`,
   `Idempotency-Key`, `X-Fence-Token`, raw/JSON bodies.
4. The entity validators (`validateRegistration`, `validateAttempt`,
   `validateTicket`, `validateNodeFrame`) and `expectProblem` shape rules.

The mock server is the executable reference for every ambiguous mapping;
where this README and the mock disagree, the mock wins until the production
server exists and the contract is amended.
