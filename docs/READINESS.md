# Readiness- en capabilitymatrix

Broncontrole: 2026-11-27 UTC op `main` `587c0cfa1cf146e3823e23b43c9e13283b18d3e2` (`587c0cf`). Deze matrix voorkomt dat een gemerged component ten onrechte als een werkende orchestrator of cutover-ready capability wordt gelezen. Linear blijft leidend voor planning; dit bestand legt alleen de technische betekenis van “klaar” vast.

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
| M0 observability surface (`/healthz`, `/readyz`, `/metrics`) | n.v.t. | Ja | Ja | M0-smoke | Nee | Nee | `cmd/chef-server` serveert alleen deze surface; dit is geen `/v1`-plane. |
| Domeinmodel, schema-validatie, ULID/revisions/FSM's | Ja | Ja | Nee | Unit/PBT | Nee | Nee | `internal/domain` is sterk getest, maar nog niet via control-plane handlers bereikbaar. |
| OpenAPI control/node/telemetry transport | Ja | Ja | Nee | Codegen-clean | Nee | Nee | `internal/httpapi/{control,node,telemetry}` is gegenereerd; strict-server handlers ontbreken op `main`. |
| Auth: JWKS JWT, introspectie, SecretRef | Ja | Ja | Nee | Componenttests | Nee | Nee | `internal/auth` bestaat, maar is nog niet als verplichte middleware in `/v1` gewired. |
| Valkey keys, Lua-single-slot primitives, DurabilityPin | Ja | Ja | Nee | M0-cluster-smoke | Nee | Nee | A1.4 met echte Valkey-cluster en vijf ACL's is nog open; M0-smoke is geen production-clusterbewijs. |
| ILB-scoring en simulator | Ja | Ja | Nee | Simulator/unit | Nee | Nee | `internal/ilb` en M3-componenten bestaan, maar er is nog geen live dispatcher die scores gebruikt. |
| Control plane CRUD, ETag, idempotency, dry-run, SyncProposal | Ja | Ja | Nee | Nee | Nee | Nee | A2.2 levert de transportneutrale applicatieservice plus entity/idempotency/outbox/lease-storeprimitives met unit-, race- en fake-servertests; A2.3/A2.4/A2.5 HTTP-, server- en integratiewiring blijven open. |
| Server plane lifecycle (`--planes=control,node,telemetry`) | Ja | Gedeeltelijk | Nee | Nee | Nee | Nee | Plane-validatie bestaat; echte plane-servers en lifecycle ontbreken nog. |
| Node runtime, self-fencing primitives en `chef-runner` entrypoint | Ja | Ja | Nee | Componenttests | Nee | Nee | `internal/runtime` en A4.2-componenten bestaan; dispatch-loop en node-plane serverintegratie ontbreken. |
| Job dispatch van control plane naar runner | Ja | Nee | Nee | Nee | Nee | Nee | Dit is de centrale ontbrekende end-to-end schakel. |
| GitHub webhookverificatie, Checks API batcher, bridge dry-run/canary | Ja | Ja | Gedeeltelijk | Componenttests | Nee | Nee | `chef-bridge` is bewust dry-run/canary; geen autoritaire live dispatch. |
| Object storage multipart/cache isolation | Ja | Ja | Nee | Componenttests | Nee | Nee | A4.3-componenten bestaan, maar zijn nog niet in workload execution bewezen. |
| Telemetry shards, K-way merge, SSE/replay | Ja | Ja | Nee | Componenttests | Nee | Nee | A5.1-componenten bestaan; telemetry-plane handlers/runtime wiring ontbreken. |
| Outbound webhooks, SSRF defense, DLQ replay | Ja | Ja | Nee | Componenttests/runbooks | Nee | Nee | A5.2-componenten bestaan; geen end-to-end productiepad. |
| Headless `chef-cli` | Ja | Ja | Gedeeltelijk | Offline validation | Nee | Nee | CLI kan version/whoami/apply/validate-primitives, maar heeft nog geen volledige `/v1` control-plane backend. |
| 3-vlakken E2E, 1GR-122 acceptatie en chaos-suite | Nee | Nee | Nee | Nee | Nee | Nee | A7.1 is open; er is alleen een niet-gemergde migratie-snapshot met testharnas. |
| Controlled CD en org-brede workloadcutover | Nee | Nee | Nee | Nee | Nee | Nee | CI-03 O4 t/m O7 mogen pas starten na technische readiness en shadow parity. |

## Niet op `main`, maar relevante migratiebronnen

Deze branches zijn preservation/salvage, geen readiness-bewijs:

| Branch | Inhoud | Compile-indicatie tijdens inventarisatie | Gebruik |
| --- | --- | --- | --- |
| `wip/migrated-m2-openapi-shard` (`6bf39b7`) | OpenAPI/schema-shardwijzigingen en `internal/domain/shards.go` | Compile-only smoke groen voor `internal/httpapi/...`, `tests`, `domain`, `telemetry` | Selectief rebasen voor M2/OpenAPI en shard-SSOT. |
| `wip/migrated-m2-control-plane` (`b617e9c`) | `internal/control`, redisstore entity/idempotency/outbox/lease primitives en Lua | Compile-only smoke groen voor `internal/control` en `internal/redisstore` | Selectief verwerkt in de A2.2-control-storetranche; na merge van die tranche opruimen. |
| `wip/migrated-m7-e2e-chaos` (`9f761bd`) | E2E/chaos testharnas | Untagged compile van bestaande `tests` groen; tagged e2e/chaos nog niet volledig bewezen | Pas gebruiken nadat implementatievlakken bestaan. |
| `wip/migrated-a12-publish` (`7e86cba`) | Bootstrap-route/deep-copy fix | Vervangen door PR #45 | Na branchhygiëne opruimen. |

## Leesregels voor Linear

1. Een Linear-status `Done` op A3/A4/A5/A6 betekent op dit moment vooral: het betreffende component of subsystem is op `main` aanwezig en getest. Het betekent nog niet automatisch `Wired`, `E2E/acceptatie` of `Cutover-ready`.
2. M2 is de kritieke integratieas: zonder A2.2 t/m A2.5 kan geen echte dispatch, node-plane of telemetry-plane end-to-end bestaan.
3. A1.4 moet apart bewezen worden; de huidige `VERIFY_PROFILE=m0` clustercheck is bewust een smoke-profiel.
4. CI-03 mag componentstatus niet als parity- of cutoverbewijs gebruiken. O4 shadow parity en O5 canary zijn verplichte afzonderlijke bewijslagen.

## Bijhouden

Werk deze matrix bij in dezelfde PR die een niveau verandert. Een PR die alleen componentcode toevoegt mag geen `Wired` of hoger claimen; een PR die serverwiring toevoegt moet de bijbehorende integratie- en exact-head CI-evidence noemen.
