# AGENTS.md — ChefGroep Smart Workload Orchestrator (SPEC v2.4)

Single source of truth voor ontwikkelaars en coding-agents (Devin, Antigravity, Claude, Codex) in `GroepOnline/Smart-load-orchestra`. Houd dit bestand `<= 12 KiB` (`wc -c AGENTS.md`).

## 1. Precedence, Scope & 20 Schema's

* **Precedence:** Bij elk conflict tussen oudere v2.2-tekst in Notion en v2.3/v2.4 wint altijd **v2.4** (en dit bestand). **Linear (`P-1GR-36`)** is leidend voor issues/planning; **Notion (`SPEC-BUILD-EXEC-01`)** voor de spec; **`GroepOnline/Smart-load-orchestra`** voor code/PR's.
* **In scope (Laag 1):** Headless, 100% API-first, 100% zero-hardcode Smart Workload Orchestrator voor **ephemeral workloads** (CI, build, test, gecontroleerde CD).
* **Buiten scope v1 (nooit toevoegen):** UI-code (`chefgroep-status`), long-running services (`chefgroep-fleet`), MCP (`POST /mcp`, `modelcontextprotocol/go-sdk`), `Agent`/`Experiment`-entiteiten (`/agents`, `/experiments`, `origin_chain`, `llm_tokens`), `PLT-AUT-01` Automations en externe decision-models (optioneel post-v1).
* **20 JSON Schema Draft 2020-12 bestanden (`schemas/`):** 17 domein-entiteiten (`PlatformPolicy`, `AdapterType`, `Pool`, `System`, `Registration`, `ExecutionProfile`, `CacheStore`, `SecretRef`, `Source`, `Rule`, `Job`, `Attempt`, `DecisionTrace`, `Budget`, `RateCard`, `TenantQuota`, `Approval`) + 3 aparte schema's (`ExclusiveLease` voor `deploy:<env>:<service>`, `WebhookDestination`, `Event`). Alle entiteiten gebruiken ULID met vaste prefix, `schema_version`, monotoon `revision` (`ETag: "rev-<n>"`) en RFC 3339 UTC.

## 2. Stack, Binaries & CGO-Scheiding

* **Taal & Binaries:** 100% Go `1.27.x`. Eén server-binary **`cmd/chef-server`** (met `--planes=control,node,telemetry` vlag/config zodat vlakken later los inzetbaar zijn), plus `cmd/chef-runner`, `cmd/chef-bridge`, `cmd/chef-cli`.
* **CGO-scheiding (kritiek):** Gebruik `CGO_ENABLED=0` **uitsluitend bij `go build`** voor statische release-binaries. Draai `go test -race` altijd met cgo ingeschakeld (`CGO_ENABLED=1`).
* **Primary Store:** Valkey `9.0` (min) / `9.1` (doel), compatibel met Redis `7.2+` / `8.2+` (vermijd Redis `8.0` i.v.m. EOL 1 dec 2026). Geen propriëtaire modules. Productie v1 start standalone met 100% cluster-veilige sleutels via een `DurabilityPin`-port (`standalone` + `cluster` met `MasterForKey` + `WaitAOF`).
* **OpenAPI & Libraries:** `oapi-codegen >= v2.8.1` (GHSA-qf68-jmvg-6fww), `vacuum`, `jsonschema/v6 >= v6.0.3`, `jwx/v4 >= v4.6.0`, `go-redis/v9` (nieuwste stabiel bij M0), `coder/websocket`, `standard-webhooks`, `moby/moby/client`, `cgroups/v3`, `actions/scaleset`, `aws-sdk-go-v2/service/s3`. Gebruik `go tool` voor codegen, Revive, Vacuum en govulncheck; gebruik de checksummed upstream-binary voor golangci-lint.
* **Verboden via `depguard`:** `github.com/docker/docker` (GO-2026-4883), `github.com/gorilla/websocket`, `github.com/modelcontextprotocol/go-sdk`.
* **Rust-deur open:** Taal-agnostische HTTP/WS conformance-suite (`A4.2`) tegen `/v1/node/*`.

## 3. Zero-Hardcode (Klasse A / B / C)

* **Klasse A (Protocol/RFC):** Alleen in `internal/{runtime,github,storage,webhook}` (Redis 16.384 slots, S3 5 MiB / 10.000 parts grenzen, Standard Webhooks 300 s, GitHub Checks 65.000 B / 50 annotaties). **Elke A-constante heeft verplicht een commentaar met `source:` (URL) en `checked:` (`YYYY-MM-DD`)**, afgedwongen door `TestZeroHardcodeCompliance`.
* **Klasse B (Trust roots):** Alleen env-vars of read-only secret-files in `cmd/*/main.go` (`CHEF_BOOTSTRAP_OIDC_ISSUER`, `CHEF_BOOTSTRAP_OIDC_JWKS_URL`, optioneel `CHEF_AUTH_INTROSPECT_URL`, Redis TLS/ACL, KEK/Vault).
* **Klasse C (100% Data):** Alle beleid, ILB-drempels, PSI-grenzen, timers (`heartbeat_interval_ms=5000`, `accept_ttl_ms=20000`, `running_lease_ttl_ms=45000`, `reaper_interval_ms=5000`, `failover_budget_ms=15000`, `self_fence_margin_ms=5000`, `node_jwt_max_ttl_sec=600`), `limits[]` (incl. 100 MiB burst-body via `SyncProposal`), `runner_image_max_age_days`, `CacheStore`, `control_endpoints[]`, `dispatch_mode`, `dedupe_policy` en burst-aanloop. Bootstrap-defaults (gedeeld met M3-simulator) staan in `configs/bootstrap/`.

## 4. Harde Technische Invarianten

1. **Lua/Go-grens (single-slot per pool):**
   * **Go** doet alle floating-point ILB-scoring (`ScorePool`), `DecisionTrace`, top-K per `budget_ref`-groep en CAS/per-pool geordende EWMA/UCB1-updates. Gebruik `detmath`: expliciete `float64(a * b)` FMA-guards + directe kwantisatie van `gamma` en `mu` naar vaste-punt micro-eenheden + `score_micro := int64(math.Round(score * 1_000_000))` zodat `amd64` en `arm64` bit-identieke `score_micro` en ranking geven.
   * **Lua** doet alleen O(1) atomaire overgangen + integer-tellers (`err_streak`, `inflight`) met `now_ms` via `ARGV`: `claim_attempt.lua`, `renew_lease.lua`, `complete_attempt.lua`, `reap_expired_leases.lua` op `{pool:<pid>}` (checkt `System.status == online` op `claim` & `renew`, en nil-check op `fence_token`), plus volledig budget-pakket `budget_reserve.lua` (valideert `est > 0`), `budget_release.lua`, `budget_settle.lua` (idempotent via `settled`-hash) en `reap_expired_reservations.lua` (`resv_exp`) op `{bud:<bid>}`.
   * **DurabilityPin:** Kritieke writes lopen via `DurabilityPin` (standalone: directe execute + `WaitAOF`; cluster: `MasterForKey` → `master.Conn()` → Lua + `conn.WaitAOF`). Geen `EVALSHA` in pipelines.
2. **Strikte Fencing & Offline Contract:**
   * `tonumber(ARGV[fence]) ~= tonumber(current_fence)` → `409 ERR_FENCE_MISMATCH`.
   * Policy-invariant: `running_lease_ttl_ms >= 3 * heartbeat_interval_ms + failover_budget_ms` en `accept_ttl_ms >= failover_budget_ms + heartbeat_interval_ms`.
   * `chef-runner` gebruikt een monotone klok voor self-fencing; na lease-expiry gaan `jit_ephemeral`, `external-ci`, `http-burst` en `cd` naar `reconciling` (nooit blind terug naar `queued`).
3. **HTTP, Auth & WAF:**
   * `If-None-Match: *` voor create-only PUT (`412`); `If-Match: "rev-<n>"` voor updates/deletes (`428`/`412`).
   * Vlak 2 (`/v1/node/*`): uitsluitend lokale JWKS JWT's (`jwt.sub == path.sysId`, max TTL `node_jwt_max_ttl_sec`, `System.status`-check in Lua). Vlak 1 & 3: generieke introspectie conditioneel op `CHEF_AUTH_INTROSPECT_URL` (fail-closed `503` voor mutaties, geen letterlijke `cgat_`-prefix in code).
   * Verplichte `User-Agent: chefgroep-exec-<component>/<version>` op elke uitgaande HTTP/WS-client via `internal/httpclient`. Geen `time.Now()` in `internal/{domain,ilb,redisstore}` (`forbidigo`).

## 5. Verificatie (`make verify`), Gate-Hygiëne & Escalatie

Alle 5 fasen moeten exit-code `0` geven vóór elke PR (nooit ongefundeerde `//nolint`):
1. `verify-openapi`: `vacuum lint -r api/vacuum-ruleset.yaml` (0 errors) + `go generate ./internal/httpapi/...` + `git diff --exit-code internal/httpapi/`.
2. `verify-lint`: `golangci-lint run ./...` + `revive -config revive.toml ./...`.
3. `verify-unit-pbt-cov`: `go test -race -count=1 ./...` + `tools/check-coverage` (`>= 85%` `domain`/`ilb`/`redisstore`, `>= 80%` rest) + AST-scanners in `tests/architecture_test.go`.
4. `verify-cluster`: `go test -race -tags=integration ./tests/integration/...` (M0-profiel: slaagt met smoke-testcontainers check; vanaf M1 volledige Cluster + 5-ACL tests).
5. `verify-security`: `govulncheck ./...`.

* **Anti-gate-gaming:** Wijzig `.golangci.yml`, `tests/architecture_test.go`, `AGENTS.md`, `REVIEW.md` of simulator-gates alleen binnen het eigen atoom (beschermd via `.github/CODEOWNERS`).
* **Escalatieregel:** Na **5 mislukte pogingen** op een gate of test: **stoppen**, zet het Linear-issue op `Blocked` met de exacte foutoutput, en **verklein nooit de scope of versoepel nooit een gate**.

## 6. Playbooks (`.agents/skills/*/SKILL.md`)

`openapi-contract` | `redis-lua-atomic` | `ilb-sim-verify` | `verify-before-pr` |
`continual-learn` (`.agents/learn/`, `scripts/cloud-agent-learn.py`)
