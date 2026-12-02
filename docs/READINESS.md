# Readiness- en capabilitymatrix

Broncontrole: 2026-11-29 UTC op `main` `49441f4b9d275c744c15add7cea9d57cd584e254` (`49441f4`), inclusief #54/#57 (A1.4 Valkey-cluster en canoniek ACL-beleid) en #58 (control-plane wiring). Op dat moment zijn exact-head `verify`, `verify-cluster` en `Structural hygiene` groen; de `Dependency tidy check` is rood (1GR-1248) en staat los van deze PR. D3 mutation-journal-bewijs is gemeten op commit `d3054d0` van deze PR; de delete-uitkomst is in `26bdac8` gecorrigeerd naar de gedocumenteerde 404 en opnieuw getest, en het geheel geldt pas na merge als `main`-bewijs. Deze matrix voorkomt dat een gemerged component ten onrechte als een werkende orchestrator of cutover-ready capability wordt gelezen. Linear blijft leidend voor planning; dit bestand legt alleen de technische betekenis van “klaar” vast.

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
| Domeinmodel, schema-validatie, ULID/revisions/FSM's | Ja | Ja | Ja | Unit/PBT + server-suite | Nee | Nee | `internal/domain` is sterk getest; PR #58 wiret `bootstrap.Validator.Validate` (20 schema's) en de ULID-generator in de control-plane service, dus schema-validatie en revisions lopen op de PR-head via de echte control-handlers. E2E tegen echte Valkey/JWKS blijft A2.5 open. |
| OpenAPI control/node/telemetry transport | Ja | Ja | Gedeeltelijk | Codegen-clean | Nee | Nee | `internal/httpapi/{control,node,telemetry}` is gegenereerd en de A2.0-contracthardening is verwerkt; alleen de control strict-server handler is in `chef-server` gewired, node/telemetry blijven fail-closed 503. |
| Auth: JWKS JWT, introspectie, SecretRef | Ja | Ja | Gedeeltelijk | Componenttests + httptest | Nee | Nee | `internal/auth` is in de control-plane chain gewired via JWKS-plus-RFC7662 introspection; node/telemetry planes zijn nog niet gewired. |
| Valkey keys, Lua-single-slot primitives, DurabilityPin | Ja | Ja | Nee | Echte Valkey-cluster + ACL-matrix (#54/#57) | Nee | Nee | #54/#57 leveren op `main` `49441f4` A1.4-cluster- en canoniek ACL-bewijs; de productie-/cutovervariant en `DurabilityPin` op productie blijven open, en M0-smoke is geen production-clusterbewijs. |
| ILB-scoring en simulator | Ja | Ja | Nee | Simulator/unit | Nee | Nee | `internal/ilb` en M3-componenten bestaan, maar er is nog geen live dispatcher die scores gebruikt. |
| Control plane CRUD, ETag, idempotency, dry-run, SyncProposal | Ja | Ja | Ja | httptest introspection | Nee | Nee | A2.2/A2.3 zijn gemerged en #58 wiret de echte control-plane chain in `chef-server` op `main` `49441f4`; de server-suite bewijst een control-plane capabilities-happy-path via introspection én local JWKS. A2.5 real-Valkey/JWKS integratie- en acceptatiebewijs blijft open. |
| Control mutation-journal exactly-once recovery | n.v.t. | Ja | Ja | Echte Valkey-cluster + unit/fake-crashmatrix (PR #61 commits `d3054d0` + `26bdac8`) | Nee | Nee | D3 voegt atomische entity/job+journal Lua, replay-recovery en servermaintenance toe; het bewijs is op `d3054d0` gemeten, de delete-uitkomst is in `26bdac8` naar 404 gecorrigeerd, en het geheel telt pas na merge als `main`-bewijs; end-to-end acceptatie blijft open. |
| Server plane lifecycle (`--planes=control,node,telemetry`) | Ja | Gedeeltelijk | Gedeeltelijk | httptest introspection | Nee | Nee | Plane-validatie en echte control-plane wiring bestaan; node/telemetry hebben nog geen applicatieservices en fail-closed 503. |
| Node runtime, self-fencing primitives en `chef-runner` entrypoint | Ja | Ja | Nee | Componenttests | Nee | Nee | `internal/runtime` en A4.2-componenten bestaan; dispatch-loop en node-plane serverintegratie ontbreken. |
| Job dispatch van control plane naar runner | Ja | Nee | Nee | Nee | Nee | Nee | Dit is de centrale ontbrekende end-to-end schakel. |
| GitHub webhookverificatie, Checks API batcher, bridge dry-run/canary | Ja | Ja | Gedeeltelijk | Componenttests | Nee | Nee | `chef-bridge` is bewust dry-run/canary; geen autoritaire live dispatch. |
| Object storage multipart/cache isolation | Ja | Ja | Nee | Componenttests | Nee | Nee | A4.3-componenten bestaan, maar zijn nog niet in workload execution bewezen. |
| Telemetry shards, K-way merge, SSE/replay | Ja | Ja | Nee | Componenttests | Nee | Nee | A5.1-componenten bestaan en de event-shardgrens is nu gedeeld tussen domein, schema en telemetry; telemetry-plane handlers/runtime wiring ontbreken. |
| Outbound webhooks, SSRF defense, DLQ replay | Ja | Ja | Nee | Componenttests/runbooks | Nee | Nee | A5.2-componenten bestaan; geen end-to-end productiepad. |
| Headless `chef-cli` | Ja | Ja | Gedeeltelijk | Offline validation | Nee | Nee | CLI kan version/whoami/apply/validate-primitives, maar heeft nog geen volledige `/v1` control-plane backend. |
| 3-vlakken E2E, 1GR-122 acceptatie en chaos-suite | Nee | Nee | Nee | Nee | Nee | Nee | A7.1 is open; er is alleen een niet-gemergde migratie-snapshot met testharnas. |
| Controlled CD en org-brede workloadcutover | Nee | Nee | Nee | Nee | Nee | Nee | CI-03 O4 t/m O7 mogen pas starten na technische readiness en shadow parity. |

## Migratiebronnen en salvagestatus

`wip/migrated-m2-openapi-shard` (`6bf39b7`) is selectief verwerkt in de A2.0/OpenAPI-shardtranche en is daarna geen bron meer; `wip/migrated-a12-publish` (`7e86cba`) was al vervangen door PR #45 en is verwijderd. Deze branches zijn nog preservation/salvage, geen readiness-bewijs:

| Branch | Inhoud | Compile-indicatie tijdens inventarisatie | Gebruik |
| --- | --- | --- | --- |
| `wip/migrated-m2-control-plane` (`b617e9c`) | `internal/control`, redisstore entity/idempotency/outbox/lease primitives en Lua | Compile-only smoke groen voor `internal/control` en `internal/redisstore` | Selectief verwerkt in de A2.2-control-storetranche; na merge van die tranche opruimen. |
| `wip/migrated-m7-e2e-chaos` (`9f761bd`) | E2E/chaos testharnas | Untagged compile van bestaande `tests` groen; tagged e2e/chaos nog niet volledig bewezen | Pas gebruiken nadat implementatievlakken bestaan. |

## Leesregels voor Linear

1. Een Linear-status `Done` op A3/A4/A5/A6 betekent op dit moment vooral: het betreffende component of subsystem is op `main` aanwezig en getest. Het betekent nog niet automatisch `Wired`, `E2E/acceptatie` of `Cutover-ready`.
2. M2 is de kritieke integratieas: zonder A2.2 t/m A2.5 kan geen echte dispatch, node-plane of telemetry-plane end-to-end bestaan.
3. A1.4 is inmiddels onderdeel van het cumulatieve profiel `m1`; het huidige actieve releaseprofiel is `m3`. `VERIFY_PROFILE=m0` blijft uitsluitend de historische smoke-baseline en is geen actuele acceptatie.
4. CI-03 mag componentstatus niet als parity- of cutoverbewijs gebruiken. O4 shadow parity en O5 canary zijn verplichte afzonderlijke bewijslagen.

## Bijhouden

Werk deze matrix bij in dezelfde PR die een niveau verandert. Een PR die alleen componentcode toevoegt mag geen `Wired` of hoger claimen; een PR die serverwiring toevoegt moet de bijbehorende integratie- en exact-head CI-evidence noemen.
