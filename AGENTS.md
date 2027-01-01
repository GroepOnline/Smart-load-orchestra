# Smart-load-orchestra · SPEC-BUILD-EXEC-01 v2.4

## 1. Opdracht en gezag

Lees [SPEC.md](SPEC.md) voor de productgrenzen. v2.4 heeft voorrang op oudere specificaties. Linear (P-1GR-36) bepaalt planning, Notion de specificatie en deze repository de implementatie. Historische mijlpalen en overdrachten beschrijven het verleden.

- Bouw de headless API voor tijdelijke CI-, build-, test- en gecontroleerde CD-workloads. UI, langdurige fleet-services, MCP, agent- en experimententiteiten, externe beslismodellen en PLT-AUT-01 vallen buiten v1.
- Controleer bij aanvang `git status -sb` en de relevante tests. Behoud andermans werk. Gebruik voor parallelle wijzigingen aparte worktrees. Lees de remote branch opnieuw vóór een push. Integreer een nieuwe commit zonder geforceerde push en verifieer de nieuwe versie.
- Beperk wijzigingen aan beschermde bestanden tot de bijbehorende taak. Zie [.github/CODEOWNERS](.github/CODEOWNERS). Houd dit bestand binnen 12 KiB.

## 2. Uitvoering en bronnen

- [README.md](README.md) beschrijft de vier programma's, lokale afhankelijkheden en Python-omgeving. [go.mod](go.mod) bepaalt Go en modules. Gebruik de vastgelegde tools en checksums uit [GNUmakefile](GNUmakefile). Behoud depguard en de minima voor oapi-codegen (v2.8.1), jsonschema/v6 (v6.0.3) en jwx/v4 (v4.6.0).
- `cmd/chef-server` bedient control, node en telemetry. `cmd/chef-bridge` valideert ingress. De control-plane beslist over dispatch. Houd nodeconformiteit taalneutraal in `tests/conformance`. Releasebuilds gebruiken `CGO_ENABLED=0`, racetests `CGO_ENABLED=1`.
- De drie contracten in `api/openapi/` en twintig JSON-schema's in `schemas/` bepalen de wireformaten. Behoud geprefixte ULID's, revisies en UTC-tijdstempels. Genereer handlers uit de bronnen.
- Valkey 9.0 of hoger, doel 9.1. Behoud compatibiliteit met Redis 7.2 en 8.2, vermijd 8.0 en propriëtaire modules. Test standalone en cluster.

## 3. Configuratie

- Klasse A omvat protocollimieten in `internal/{runtime,github,storage,webhook}`. Vermeld bij elke constante `source:` met URL en `checked:` met datum YYYY-MM-DD. Zie `TestZeroHardcodeCompliance`.
- Klasse B omvat trust roots. Lees ze aan de commandorand uit de omgeving of alleen-lezen secretbestanden. Houd sleutels, sessies en tokens buiten Git en logs.
- Klasse C omvat beleid, timers, limieten, cache, leveranciersgrenzen, dispatch en deduplicatie. Gebruik [configs/bootstrap/](configs/bootstrap/) en dezelfde gegevens voor simulaties. Kopieer standaardwaarden niet naar code of skills.

## 4. Technische invarianten

### 4.1 Plaatsing en opslag

- Go berekent ILB-scores, DecisionTrace, top-K per budgetgroep en geordende EWMA/UCB1-updates met CAS per pool. Behoud de FMA-grens `float64(a * b)`, microkwantisatie van gamma en mu en `int64(math.Round(score * 1_000_000))`. Scores en rangorde moeten bitgelijk zijn op amd64 en arm64.
- Lua voert atomaire O(1)-overgangen met gehele tellers uit binnen één slot. Geef tijd via ARGV door. Houd pool- en budgetsleutels gescheiden. Reserveer positieve eenheden, bescherm lopende reserveringen en maak afrekening idempotent.
- Gebruik DurabilityPin voor kritieke writes. Voer de write en WAITAOF op dezelfde verbinding uit, bij een cluster op de primaire node voor die key. Gebruik geen EVALSHA in pipelines.

### 4.2 Leases en herstel

- Eis een aanwezige, actuele fence-token. Geef bij een mismatch `409 ERR_FENCE_MISMATCH`. Controleer in Lua bij claim en renewal dat het systeem online is.
- Behoud `running_lease_ttl_ms >= 3 * heartbeat_interval_ms + failover_budget_ms` en `accept_ttl_ms >= failover_budget_ms + heartbeat_interval_ms`.
- De runner gebruikt een monotone klok voor self-fencing. Bij leaseverlies gaan `jit_ephemeral`, `external-ci`, `http-burst` en `cd` naar `reconciling`. Voorkom dubbel werk bij herstel.

### 4.3 HTTP en authenticatie

- Gebruik `If-None-Match: *` bij create-only PUT (412 bij bestaand object) en `If-Match: "rev-<n>"` voor updates en deletes (428 of 412).
- Valideer node-JWT's lokaal via JWKS, inclusief `jwt.sub == path.sysId` en `node_jwt_max_ttl_sec`. Op control en telemetry geeft onbereikbare geconfigureerde introspectie via `CHEF_AUTH_INTROSPECT_URL` een 503 bij mutaties. Hardcode geen tokenprefix.
- Gebruik `pkg/httpclient` en de User-Agent `chefgroep-exec-<component>/<version>` bij elke uitgaande HTTP- en WS-client. Injecteer tijd in domain, ilb en redisstore.

## 5. Verificatie en overdracht

Activeer bij een verse clone of worktree eerst de repository-hooks met `make hooks-install` (stelt `core.hooksPath` in op `.githooks`). Voer vóór elke PR of update `tools/verify-candidate.sh` uit vanuit een schone commit. Het script voert `make build` en `make verify` uit. Het standaardprofiel komt uit GNUmakefile. Alle vijf fasen moeten slagen.

| Fase | Bewijs |
| --- | --- |
| verify-openapi | Geen Vacuum-fouten of gewijzigde, gestagede of nieuwe codegen-output |
| verify-lint | Skillcontroles, beide golangci-lint-runs, `go fix -diff` en Revive (incl. `third_party/auth-go`) |
| verify-unit-pbt-cov | Racetests, architectuur, Python en dekking van minimaal 85% voor domain, ilb en redisstore, 80% elders (incl. `third_party/auth-go`) |
| verify-cluster | Actieve cumulatieve suite met echte Valkey-containers |
| verify-security | `govulncheck` op root `./...` en nested module `-C third_party/auth-go ./...` |

Geneste lokale `replace`-modules (zoals `third_party/auth-go`) worden expliciet meegetest door `make verify-lint verify-security`, `scripts/verify-gate.sh run`, `.githooks/pre-commit` en `go test ./tools/cmd/slo-tool/...` (module-discovery contracttest); PR CI (`verify.yml`) houdt `VERIFY_RACE=0` en draait `-race` alleen lokaal en in `flaky-nightly.yml`.

Voor lokale pre-push CI-pariteit draait `make verify-gate` (`slo-tool verify-gate run`) naast deze fasen ook deterministische `ilb-autoresearch` (`go run ./tools/ilb-autoresearch --deterministic-only --baseline configs/ilb-autoresearch-baseline.jsonl`), `make verify-ts-sdk` en alle vijf hygiënescripts fail-closed (ontbrekende uitvoeringsrechten blokkeren met `chmod +x`) voordat `verify.receipt` wordt geschreven.

`tools/verify-cluster-profile.sh` bouwt `./cmd/{chef-server,chef-runner,chef-cli,chef-bridge}` eenmalig met `CGO_ENABLED=0` onder `${TMPDIR:-/tmp}` en exporteert `SLO_INTEGRATION_BIN_DIR` (hergebruikt bestaande uitvoerbare binaries wanneer gezet; faalt direct bij ontbrekende of niet-uitvoerbare binaries). Voor directe `go test -tags=integration`-runs gebruikt de harness-fallback standaard `SLO_INTEGRATION_BUILD_TIMEOUT=8m` (`time.ParseDuration`, strikt positief).

Controleer voor oplevering de huidige PR-commit, geteste Git-tree en vereiste GitHub-checks op beide architecturen. Een lokale test is geen vrijgave voor merge of deploy. Volg [REVIEW.md](REVIEW.md) voor onafhankelijke beoordeling.

Verzwak geen gate, drempel, simulator of lintregel. Onderbouw elke `//nolint`. Na vijf mislukte pogingen op dezelfde test of gate stop je die taak en escaleer je met de exacte fout zonder geheimen. Gebruik de status Blocked op het bevoegde Linear-issue wanneer schrijven is toegestaan.

## 6. Kies de relevante skill

- [openapi-contract](.agents/skills/openapi-contract/SKILL.md) voor HTTP en schema's
- [redis-lua-atomic](.agents/skills/redis-lua-atomic/SKILL.md) voor opslag, leases en budgetten
- [ilb-sim-verify](.agents/skills/ilb-sim-verify/SKILL.md) voor plaatsing en determinisme
- [pr-lifecycle](.agents/skills/pr-lifecycle/SKILL.md) voor taakverdeling, PR-hergebruik en mergecontrole
- [verify-before-pr](.agents/skills/verify-before-pr/SKILL.md) voor de volledige controle
- [verify-chef-orchestrator](.cursor/skills/verify-chef-orchestrator/SKILL.md) voor snelle diagnose
- [continual-learn](.agents/skills/continual-learn/SKILL.md) voor reproduceerbare lessen
