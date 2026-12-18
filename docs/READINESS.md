# Readiness- en capabilitymatrix

Broncontrole M6: 18 december 2026 UTC op `main` `1d67a3ec637015a11960acce388143a6a2fce1fb` (`1d67a3e`, [#202](https://github.com/GroepOnline/Smart-load-orchestra/pull/202)). Sinds de eerdere M4-broncontrole (5 december 2026, `358000d`, [#93](https://github.com/GroepOnline/Smart-load-orchestra/pull/93)) is de volgende voortgang op `main` gemerged:

- **M4.4** ([1GR-1382](https://linear.app/1groeponline/issue/1GR-1382), Done 8 dec): geïntegreerde clustered-Valkey workload- en ACL-bewijsvoering en settlement op `main`.
- **M5** ([1GR-1503](https://linear.app/1groeponline/issue/1GR-1503), Done 10 dec): telemetry-, outbox- en relay-levering op `main`, gevolgd door opschoning van ongebruikte telemetry-hulplagen ([#198](https://github.com/GroepOnline/Smart-load-orchestra/pull/198)).
- **M6 CLI/bootstrap** ([1GR-1502](https://linear.app/1groeponline/issue/1GR-1502), Done 16 dec): `chef-cli` bootstrap-/config- en lifecycle-subcommands inclusief idempotente job-cancel/retry ([#188](https://github.com/GroepOnline/Smart-load-orchestra/pull/188), [#197](https://github.com/GroepOnline/Smart-load-orchestra/pull/197)).
- **`chef-relay` multi-arch OCI + two-phase drain** ([#181](https://github.com/GroepOnline/Smart-load-orchestra/pull/181), 16 dec): multi-arch OCI-publicatie, Prometheus-alerts en two-phase worker drain.
- **Valkey same-slot secondary indexes** ([#190](https://github.com/GroepOnline/Smart-load-orchestra/pull/190), [#201](https://github.com/GroepOnline/Smart-load-orchestra/pull/201)): same-slot secundaire indexen in Valkey voor job-lookups inclusief opgeloste reviewbevindingen.
- **Encrypted Redis revocation ledger** ([1GR-2052](https://linear.app/1groeponline/issue/1GR-2052) / [#195](https://github.com/GroepOnline/Smart-load-orchestra/pull/195)): versleutelde revocation ledger in Redis/Valkey met non-secret idempotency.
- **OAuth client auth + gedeelde Go `TokenSource`** ([1GR-2098](https://linear.app/1groeponline/issue/1GR-2098) / [#202](https://github.com/GroepOnline/Smart-load-orchestra/pull/202)): OAuth client-authenticatie voor token-introspectie en gedeelde `TokenSource` over `auth`, `runner`, `bridge` en `cli`.

**Productieplaatsing en CI-03 O4–O7 blijven `Nee`.** De overgang naar productie is geblokkeerd door:
1. [1GR-1501](https://linear.app/1groeponline/issue/1GR-1501) (deploymentcontract en recovery drill) staat nog in `Backlog`.
2. `docs/ci03/shadow-cohort.json` staat nog op `live_branch_protection: "not-verified"` op de baseline van 20 november 2026.
3. CI-03 O5–O7 (canary, gecontroleerde CD en org-brede cutover) zijn nog niet gestart of bewezen.

Historische baselines: M4-broncontrole 5 december 2026 op `358000de7c0fd99e178cb30c155f55a7783f65f0` ([#93](https://github.com/GroepOnline/Smart-load-orchestra/pull/93), [push-run 47505544649](https://github.com/GroepOnline/Smart-load-orchestra/actions/runs/47505544649), profiel `m4`, [milestone-evidence 15926930953](https://github.com/GroepOnline/Smart-load-orchestra/actions/runs/47505544649/artifacts/15926930953)) en componentbaseline 2 december 2026 op `aba5107cbba1981b9f6182c0c2e170fc3bd4e875` (`aba5107`, run `46978658843`, 7/7 groen). Deze matrix voorkomt dat een gemerged component ten onrechte als een gedeployede orchestrator of cutover-ready capability wordt gelezen. Linear blijft leidend voor planning; dit bestand legt alleen de technische betekenis van “klaar” vast.

## Niveaus

| Niveau | Betekenis |
| --- | --- |
| Contract | OpenAPI/JSON-schema en gegenereerde types/transport bestaan en zijn reproduceerbaar. |
| Component | Er is geteste implementatiecode voor het subsystem op `main`. |
| Wired | `chef-server`, `chef-runner`, `chef-bridge` of `chef-cli` gebruiken het component in het echte runtime-pad. |
| Integratie | De capability is tegen de bedoelde afhankelijkheid bewezen, bijvoorbeeld Valkey, object storage, GitHub of de gegenereerde HTTP-contracten. |
| E2E/acceptatie | Een complete gebruikers- of workloadflow is bewezen, inclusief failure modes waar de spec die eist. |
| Cutover-ready | Er is voldoende shadow/parity-, rollback- en operationeel bewijs om een bestaande workload autoritair over te nemen. |

`n.v.t.` betekent dat het niveau geen zelfstandige betekenis heeft voor die capability. `Nee` betekent: niet op `main` bewezen, ook al bestaat er componentcode of een gemigreerde branch.

## Capabilitymatrix

| Capability | Contract | Component | Wired | Integratie | E2E/acceptatie | Cutover-ready | Huidige evidence en grootste gat |
| --- | --- | --- | --- | --- | --- | --- | --- |
| M0 observability surface (`/healthz`, `/readyz`, `/metrics`, opt-in pprof admin listener) | n.v.t. | Ja | Ja | M0-smoke | Nee | Nee | `cmd/chef-server` serveert deze surface; de pprof-listener is opt-in via `CHEF_PPROF_LISTEN_ADDR` en staat nooit op de publieke API-mux. Dit is geen `/v1`-plane. |
| Domeinmodel, schema-validatie, ULID/revisions/FSM's | Ja | Ja | Ja | Unit/PBT + real-Valkey/JWKS control-suite (#68) | Nee | Nee | `internal/domain` is sterk getest; #58 wiret `bootstrap.Validator.Validate` (20 schema's) en de ULID-generator in de control-plane service, en #68 bewijst A2.5 tegen echte Valkey/JWKS. |
| OpenAPI control/node/telemetry transport | Ja | Ja | Ja | Codegen + M4/M5-procesproeven | Nee | Nee | Control, Node en Telemetry bedienen het geteste runtime- en logpad; productieacceptatie en deploymentcontract (`1GR-1501`) blijven open. |
| Auth: JWKS JWT, introspectie, SecretRef, revocation ledger, OAuth `TokenSource` | Ja | Ja | Ja voor Control/Node/Relay/Bridge/CLI | A2.5 + M4-procesproef + dynamic broker + encrypted revocation ledger (#195) + OAuth `TokenSource` (#202) | Nee | Nee | Control gebruikt JWKS/introspectie met OAuth client-auth (`1GR-2098` / #202), versleutelde Redis revocation ledger met non-secret idempotency (`1GR-2052` / #195) en `DynamicCredentialBroker`; `runner`, `bridge` en `cli` delen dezelfde Go `TokenSource`. Productieacceptatie blijft open. |
| Valkey keys, Lua-single-slot primitives, secondary indexes, DurabilityPin | Ja | Ja | Ja voor control/relay-stores | Echte Valkey-cluster + ACL-matrix (#54/#57) + same-slot secondary indexes (#190/#201) | Nee | Nee | Same-slot Valkey secondary indexes voor job-lookups zijn gemerged en opgeschoond (#190/#201). Productie-/cutovervariant en `DurabilityPin` + recovery drill (`1GR-1501`) op productie blijven open. |
| ILB-scoring en simulator | Ja | Ja | Ja voor M4-dispatch | Simulator/unit + procesproef | Nee | Nee | De echte Control-dispatch gebruikt ILB op het geteste pad; `TestM7DeterministicPlacementTieBreak` bewijst deterministische plaatsing in de fixture, geen volledige productie-acceptatie. |
| Control plane CRUD, ETag, idempotency, dry-run, SyncProposal | Ja | Ja | Ja | Real Valkey + JWKS/introspection (A2.5, #68/#72) + cancel/retry (#188/#197) | Nee | Nee | A2.2/A2.3/A2.5 en idempotente job-cancel/retry endpoints (#188/#197) zijn op `main` gemerged. Productiedeploy en cutover blijven open. |
| Control mutation-journal exactly-once recovery | n.v.t. | Ja | Ja | Echte Valkey-cluster + lifecycle/crashmatrix (#61/#71) | Nee | Nee | D3 (#61) en lifecycle-incarnation binding (#71) zijn op `main` gemerged met atomische entity/job+journal Lua, replay-recovery en 404-delete semantics; productie recovery drill (`1GR-1501`) blijft open. |
| Server plane lifecycle (`--planes=control,node,telemetry`) | Ja | Ja | Ja | M4.4/M5-procesproeven | Nee | Nee | De echte server bedient Control, Node en Telemetry op `main`; productie-deploymentcontract en recovery drill (`1GR-1501`) blijven open. |
| Node runtime, self-fencing en `chef-runner` entrypoint | Ja | Ja | Ja | M4.4-procesproeven op standalone en clustered Valkey (`1GR-1382`, Done 8 dec) | Nee | Nee | Runner registreert, ontdekt het aanbod, voert de workload uit en logt met gedeelde `TokenSource` (#202). M4.4 (`1GR-1382`) is Done op `main`; productiedeploy blijft open. |
| Job dispatch van control plane naar runner | Ja | Ja | Ja | M4.4-procesproeven op standalone en clustered Valkey (`1GR-1382`, Done 8 dec) | Nee | Nee | `TestM4RuntimeProcessEvidence` en `TestM44ClusteredRuntimeEvidence` (#112 / `1GR-1382`) bewijzen Control → ILB → Node → Runner, settlement en lease-expiry/fencing tegen standalone en clustered Valkey met canoniek ACL-beleid. Productiedeploy en CI-03-cutover blijven open. |
| GitHub webhookverificatie, Checks API batcher, bridge dry-run/canary/admission/ingress | Ja | Ja | Gedeeltelijk | Componenttests + gedeelde `TokenSource` (#202) | Nee | Nee | `chef-bridge dispatch-admission` en `serve-webhook` gebruiken fail-closed HMAC-verificatie en expliciete Class-C entitymapping; `dispatch-dryrun` blijft niet-autoritair. Er is nog geen gedeployede GitHub-subscription/TLS/runnerketen of O4–O7 cutoverbewijs. |
| Object storage multipart/cache isolation | Ja | Ja | Ja voor Node presigning | Componenttests + STS/S3 presign E2E | Nee | Nee | A4.3-componenten en STS session-policy presigner (`storage.Guard` + per-tenant/per-tier IAM-beleid) zijn gewired op `POST /v1/node/attempts/{attId}/artifacts/presign` en `NodeClient`; productie-S3/STS-acceptatie blijft open. |
| Telemetry shards, SSE/replay | Ja | Ja | Ja | M5-integratie (`1GR-1503`, Done 10 dec) + componenttests | Nee | Nee | M5 (`1GR-1503`) is Done op `main` en ongebruikte telemetry-code (k-way merger, router, cursor, `WritePage`) is opgeruimd in #198. Productiedeploy en CI-03-cutover blijven open. |
| Outbound webhooks, SSRF defense, DLQ replay (`chef-relay`) | Ja | Ja | Ja | Real Valkey Cluster (`acl_relay` + `acl_telemetry`) + multi-arch OCI & two-phase drain (#181, 16 dec) | Nee | Nee | `cmd/chef-relay` + `internal/relay` draint `OutboxStore` via Valkey Streams consumer groups onder `acl_relay`, publiceert multi-arch OCI-images met alerts en two-phase worker drain (#181), en ondersteunt DLQ-replay onder `acl_telemetry`. Productiedeploy en CI-03-cutover blijven open. |
| Headless `chef-cli` & bootstrap | Ja | Ja | Ja | M6 CLI/bootstrap (`1GR-1502`, Done 16 dec) + real-Valkey/JWKS integratiesmoke | Nee | Nee | M6 (`1GR-1502`) is Done op `main`: CLI ondersteunt health/readiness, job/system/attempt/log/enrollment-inspectie, idempotente cancel/retry (#188/#197), bootstrap-validatie, config import/export en OAuth `TokenSource` (#202). Productiedeploy blijft open. |
| 3-vlakken E2E, 1GR-122 acceptatie en chaos-suite | Ja voor technische M7 chaos-/acceptance-suite (geen 1GR-122-claim) | Ja | Ja | Benoemde echte proces-/Valkey-tests (webhook-scenario in-process) | Ja voor technische M7 chaos-/acceptance-suite; 1GR-122-acceptatie expliciet niet geclaimd | Nee | [M7 acceptatiematrix](acceptance/m7-chaos.md) bewijst herhaalde workload, restart, runnercrash, partitionering/self-fence, endpointfallback, log-loss bounds, duplicate retries en budgetsettlement-idempotentie; productie-deploymentcontract/recovery drill (`1GR-1501`) en CI-03-cutover blijven open. |
| Productieplaatsing, Controlled CD en CI-03 O4–O7 org-brede workloadcutover | Nee | Nee | Nee | Nee | Nee | Nee | Geblokkeerd door `1GR-1501` (deploymentcontract + recovery drill in Backlog), `docs/ci03/shadow-cohort.json` (`live_branch_protection: "not-verified"` op 20 nov baseline) en nog niet uitgevoerde O5–O7 canary/org-cutover. |

## `ci-runners` Deprecation Gate

`GroepOnline/ci-runners` mag pas worden afgebouwd via een expliciete tweefasen-gate; code-readiness op `main` (M4.4/M5/M6) is hiervoor onvoldoende.

### Fase 1 — Inkrimpen tot thin SSOT + publisher

`ci-runners` mag pas worden teruggebracht tot een dunne SSOT- en publisher-repo nadat **alle** onderstaande voorwaarden aantoonbaar zijn afgerond:

1. **[1GR-1501](https://linear.app/1groeponline/issue/1GR-1501) Done:** productie-deploymentcontract en recovery drill zijn uitgevoerd en geaccepteerd.
2. **CI-03 O4 (Shadow parity) groen:** inclusief geverifieerde `live_branch_protection` op de actuele cohort-baseline (vervangt `live_branch_protection: "not-verified"` van 20 november 2026 in `docs/ci03/shadow-cohort.json`).
3. **CI-03 O5, O6 en O7 doorlopen:** canary-validatie (O5), gecontroleerde CD (O6) en org-brede cutover (O7) zijn bewezen zonder regressie en met werkende rollback.

### Fase 2 — Volledige deprecation van `ci-runners`

Volledige uitfasering en archivering van `ci-runners` is pas toegestaan nadat **alle** onderstaande exitcriteria aantoonbaar zijn gesloten:

1. **Volledige dispositie van uitgesloten en openstaande jobs:** expliciete dispositie (gemigreerd, vervangen of formeel uitgezonderd) van alle **133 `no-go-excluded`** jobs en **30 `review-gap`** jobs.
2. **Publisher-capaciteit bewezen of vervangen:** `bc-edge-1-commander-publisher` (runner-groep 16) is aantoonbaar bewezen op `Smart-load-orchestra` of vervangen door een gelijkwaardige, geaccepteerde publisher-keten.
3. **SSOT-bestanden geabsorbeerd of uitgefaseerd:** `workflow-routing.json`, `group-admission.json` en `hosted-exceptions.json` zijn volledig geabsorbeerd in het control plane of formeel uitgefaseerd zonder actieve consumenten.

## Migratiebronnen en salvagestatus

`wip/migrated-m2-openapi-shard` (`6bf39b7`) is selectief verwerkt in de A2.0/OpenAPI-shardtranche en is daarna geen bron meer; `wip/migrated-a12-publish` (`7e86cba`) was al vervangen door PR #45 en is verwijderd. Deze branches zijn nog preservation/salvage, geen readiness-bewijs:

| Branch | Inhoud | Compile-indicatie tijdens inventarisatie | Gebruik |
| --- | --- | --- | --- |
| `wip/migrated-m2-control-plane` (`b617e9c`) | `internal/control`, redisstore entity/idempotency/outbox/lease primitives en Lua | Compile-only smoke groen voor `internal/control` en `internal/redisstore` | Selectief verwerkt in de A2.2-control-storetranche; na merge van die tranche opruimen. |
| `wip/migrated-m7-e2e-chaos` (`9f761bd`) | E2E/chaos testharnas | Untagged compile van bestaande `tests` groen; tagged e2e/chaos nog niet volledig bewezen | Pas gebruiken nadat implementatievlakken bestaan. |

## Leesregels voor Linear

1. Een Linear-status `Done` op M4.4 (`1GR-1382`), M5 (`1GR-1503`) of M6 (`1GR-1502`) betekent: het betreffende component, runtime-pad of subsystem is op `main` aanwezig en getest. Het betekent nog niet automatisch `Cutover-ready` of productieplaatsing.
2. Productieplaatsing blijft geblokkeerd totdat `1GR-1501` (deploymentcontract + recovery drill) is afgerond en bewezen.
3. A1.4 blijft onderdeel van het cumulatieve profiel; `m0` is alleen de historische smoke-baseline. Groene component- of milestone-artifacts zijn geen deployment- of cutoverbewijs.
4. CI-03 mag componentstatus niet als parity- of cutoverbewijs gebruiken. O4 shadow parity (met geverifieerde `live_branch_protection`), O5 canary, O6 gecontroleerde CD en O7 org-brede cutover zijn verplichte afzonderlijke bewijslagen voordat Fase 1 of Fase 2 van de `ci-runners` Deprecation Gate mag worden vrijgegeven.

## Bijhouden

Werk deze matrix bij in dezelfde PR die een niveau verandert. Een PR die alleen componentcode toevoegt mag geen `Wired` of hoger claimen; een PR die serverwiring toevoegt moet de bijbehorende integratie- en exact-head CI-evidence noemen.
