# Readiness- en capabilitymatrix

Broncontrole M4: 5 december 2026 UTC op `main` `358000de7c0fd99e178cb30c155f55a7783f65f0` ([#93](https://github.com/GroepOnline/Smart-load-orchestra/pull/93)). [Push-run 47505544649](https://github.com/GroepOnline/Smart-load-orchestra/actions/runs/47505544649), profiel `m4`, slaagde op native amd64 en arm64 en publiceerde [milestone-evidence 15926930953](https://github.com/GroepOnline/Smart-load-orchestra/actions/runs/47505544649/artifacts/15926930953). De [amd64-clusterlane](https://github.com/GroepOnline/Smart-load-orchestra/actions/runs/47505544649/job/145628868052) en [arm64-lane](https://github.com/GroepOnline/Smart-load-orchestra/actions/runs/47505544649/job/145628867679) loggen zowel de A1.4-cluster/ACL-matrix als het echte M4-procespad. **Dit zijn twee aparte testfixtures:** de M4-workload gebruikt [één Valkey-node](https://github.com/GroepOnline/Smart-load-orchestra/blob/358000de7c0fd99e178cb30c155f55a7783f65f0/tests/integration/harness/harness.go#L49). [#112](https://github.com/GroepOnline/Smart-load-orchestra/pull/112) voegde de geïntegreerde workloadproef met cluster, canoniek ACL-beleid en settlement toe; de proef controleert de configuratie van de vijf canonieke ACL-rollen. Tijdens de workload maakt alleen `chef-server` verbinding met Valkey onder `acl_control`. De secretless runner gebruikt de Node API. Een eerdere [clustercheck](https://github.com/GroepOnline/Smart-load-orchestra/actions/runs/47584200811/job/145875315222) slaagde op tussencommit `91db2e9`; die is geen exact-head bewijs voor de huidige branch. Productieplaatsing en CI-03-cutover blijven onbewezen ([1GR-1382](https://linear.app/1groeponline/issue/1GR-1382)).

Historische componentbaseline: 2026-12-02 UTC op `main` `aba5107cbba1981b9f6182c0c2e170fc3bd4e875` (`aba5107`), inclusief #54/#57 (A1.4 Valkey-cluster en canoniek ACL-beleid), #58 (control-plane wiring), #61/#71 (D3 mutation-journal en lifecycle-binding), #68 (A2.5 real-Valkey/JWKS control-plane contractgate), #72 (approval consumption per gemuteerde actie), #74 (opt-in pprof admin-listener), #75 (outbound circuit breaker), #76 (1GR-1248 dependency tidy fix), #77 (Valkey `9.1-alpine`) en #80 (1GR-1250 cumulatieve milestone-evidence gates met `VERIFY_PROFILE=m3`). Exact-head `verify`, `verify (amd64)`, `verify (arm64)`, `verify-cluster`, `Structural hygiene`, `sync` en `Socket Security: Project Report` zijn 7/7 groen (run `46978658843`). Deze matrix voorkomt dat een gemerged component ten onrechte als een werkende orchestrator of cutover-ready capability wordt gelezen. Linear blijft leidend voor planning; dit bestand legt alleen de technische betekenis van “klaar” vast.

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
| Domeinmodel, schema-validatie, ULID/revisions/FSM's | Ja | Ja | Ja | Unit/PBT + real-Valkey/JWKS control-suite (#68) | Nee | Nee | `internal/domain` is sterk getest; #58 wiret `bootstrap.Validator.Validate` (20 schema's) en de ULID-generator in de control-plane service, en #68 bewijst A2.5 tegen echte Valkey/JWKS op `main` `aba5107`. |
| OpenAPI control/node/telemetry transport | Ja | Ja | Ja voor geteste routes | Codegen + procesproef | Nee | Nee | Control en Node verwerken het M4-procespad; Telemetry serveert de teruggelezen attempt-logs. Dat bewijst niet de volledige M5-delivery. |
| Auth: JWKS JWT, introspectie, SecretRef | Ja | Ja | Gedeeltelijk | A2.5 + M4-procesproef | Nee | Nee | Control gebruikt JWKS/introspectie; de geteste Node-route werkt met lokale JWT/JWKS. Volledige auth-/SecretRef-acceptatie voor drie vlakken en productie blijft open. |
| Valkey keys, Lua-single-slot primitives, DurabilityPin | Ja | Ja | Nee | Echte Valkey-cluster + ACL-matrix (#54/#57) | Nee | Nee | #54/#57 leveren op `main` `49441f4` A1.4-cluster- en canoniek ACL-bewijs; de productie-/cutovervariant en `DurabilityPin` op productie blijven open, en M0-smoke is geen production-clusterbewijs. |
| ILB-scoring en simulator | Ja | Ja | Ja voor M4-dispatch | Simulator/unit + procesproef | Nee | Nee | De echte Control-dispatch gebruikt ILB op het geteste pad; `TestM7DeterministicPlacementTieBreak` bewijst deterministische plaatsing in de fixture, geen volledige M7-acceptatie. |
| Control plane CRUD, ETag, idempotency, dry-run, SyncProposal | Ja | Ja | Ja | Real Valkey + JWKS/introspection (A2.5, #68/#72) | Nee | Nee | A2.2/A2.3/A2.5 zijn gemerged op `main` `aba5107`; #58/#68/#70/#72 bewijzen de echte control-plane chain incl. approval-consumption en deploy-key config tegen echte Valkey/JWKS. |
| Control mutation-journal exactly-once recovery | n.v.t. | Ja | Ja | Echte Valkey-cluster + lifecycle/crashmatrix (#61/#71) | Nee | Nee | D3 (#61) en lifecycle-incarnation binding (#71) zijn gemerged op `main` `aba5107` met atomische entity/job+journal Lua, replay-recovery en 404-delete semantics; 3-vlakken E2E-acceptatie blijft open (A7.1). |
| Server plane lifecycle (`--planes=control,node,telemetry`) | Ja | Ja | Ja voor geteste routes | M4-procesproef | Nee | Nee | De echte server bedient Control, Node en het geteste Telemetry-logpad. Volledige M5/M7-acceptatie blijft open. |
| Node runtime, self-fencing en `chef-runner` entrypoint | Ja | Ja | Ja | M4-procesproeven op standalone en clustered Valkey | Nee | Nee | Runner registreert, ontdekt het aanbod, voert de workload uit en logt. Fence-mismatch, lease-expiry/reaper-fencing, JWT-afwijzing en logverlies zijn getest; [#112](https://github.com/GroepOnline/Smart-load-orchestra/pull/112) voegt geïntegreerde clustered-Valkey runner-evidence toe, terwijl main/CI-publicatie nog apart exact-head bewijs moet leveren. |
| Job dispatch van control plane naar runner | Ja | Ja | Ja | M4-procesproeven op standalone en clustered Valkey | Nee | Nee | `TestM4RuntimeProcessEvidence` bewijst Control → ILB → Node → Runner met logreadback; [#112](https://github.com/GroepOnline/Smart-load-orchestra/pull/112) voegt `TestM44ClusteredRuntimeEvidence` toe tegen een echte driedelige Valkey Cluster met canoniek ACL-beleid, inclusief idempotente admission/completion, budget-settlement en lease-expiry/fencing; de proef controleert de configuratie van de vijf canonieke ACL-rollen. Tijdens de workload maakt alleen `chef-server` verbinding met Valkey onder `acl_control`. De secretless runner gebruikt de Node API. Geïntegreerd verkeer onder de overige vier rollen en exact-head CI blijven vereist voor acceptatie. |
| GitHub webhookverificatie, Checks API batcher, bridge dry-run/canary/admission/ingress | Ja | Ja | Gedeeltelijk | Componenttests | Nee | Nee | `chef-bridge dispatch-admission` kan een queued `workflow_job` met stabiele runidentity via expliciete Class-C entitymapping als canonieke Job admitten; `serve-webhook` verifieert HMAC/deliveryheaders en gebruikt datzelfde admissionpad met fail-closed HTTP-semantiek. `dispatch-dryrun` blijft niet-autoritair. Er is nog geen gedeployede GitHub-subscription/TLS/runnerketen of cutoverbewijs. |
| Object storage multipart/cache isolation | Ja | Ja | Nee | Componenttests | Nee | Nee | A4.3-componenten bestaan, maar zijn nog niet in workload execution bewezen. |
| Telemetry shards, K-way merge, SSE/replay | Ja | Ja | Gedeeltelijk | M4-logreadback + componenttests | Nee | Nee | Het geteste attempt-logpad is gewired. Volledige shard-, SSE-/replay- en ChefStatus-deliveryacceptatie blijft M5. |
| Outbound webhooks, SSRF defense, DLQ replay | Ja | Ja | Nee | Componenttests/runbooks | Nee | Nee | A5.2-componenten bestaan; geen end-to-end productiepad. |
| Headless `chef-cli` | Ja | Ja | Ja | Unit + real-Valkey/JWKS integratiesmoke | Nee | Nee | CLI ondersteunt health/readiness, job/system/attempt/log/enrollment-inspectie, bootstrap-validatie en config import/export tegen de `/v1`-planes; productieacceptatie blijft release/chaos-scope. |
| 3-vlakken E2E, 1GR-122 acceptatie en chaos-suite | Ja voor technische M7 chaos-/acceptance-suite (geen 1GR-122-claim) | Ja | Ja | Benoemde echte proces-/Valkey-tests (webhook-scenario in-process) | Ja voor technische M7 chaos-/acceptance-suite; 1GR-122-acceptatie expliciet niet geclaimd | Nee | [M7 acceptatiematrix](acceptance/m7-chaos.md) bewijst herhaalde workload, restart, runnercrash, partitionering/self-fence, endpointfallback, log-loss bounds, duplicate retries en budgetsettlement-idempotentie; volledige 1GR-122-/Wayfinder- en productiecutoveracceptatie blijven open. |
| Controlled CD en org-brede workloadcutover | Nee | Nee | Nee | Nee | Nee | Nee | CI-03 O4 t/m O7 mogen pas starten na technische readiness en shadow parity. |

## Migratiebronnen en salvagestatus

`wip/migrated-m2-openapi-shard` (`6bf39b7`) is selectief verwerkt in de A2.0/OpenAPI-shardtranche en is daarna geen bron meer; `wip/migrated-a12-publish` (`7e86cba`) was al vervangen door PR #45 en is verwijderd. Deze branches zijn nog preservation/salvage, geen readiness-bewijs:

| Branch | Inhoud | Compile-indicatie tijdens inventarisatie | Gebruik |
| --- | --- | --- | --- |
| `wip/migrated-m2-control-plane` (`b617e9c`) | `internal/control`, redisstore entity/idempotency/outbox/lease primitives en Lua | Compile-only smoke groen voor `internal/control` en `internal/redisstore` | Selectief verwerkt in de A2.2-control-storetranche; na merge van die tranche opruimen. |
| `wip/migrated-m7-e2e-chaos` (`9f761bd`) | E2E/chaos testharnas | Untagged compile van bestaande `tests` groen; tagged e2e/chaos nog niet volledig bewezen | Pas gebruiken nadat implementatievlakken bestaan. |

## Leesregels voor Linear

1. Een Linear-status `Done` op A3/A4/A5/A6 betekent op dit moment vooral: het betreffende component of subsystem is op `main` aanwezig en getest. Het betekent nog niet automatisch `Wired`, `E2E/acceptatie` of `Cutover-ready`.
2. `m4` is standaard op `main`; procesdispatch, herstel en de aparte vijf-ACL-clustermatrix zijn bewezen op bovenstaande SHA. De clusterworkload met settlement via `acl_control` staat in #112. M4.4-acceptatie vereist ook geïntegreerd verkeer onder de overige vier rollen en een groene CI-run op de te accepteren commit. M5–M7, release, deploy en CI-03 blijven aparte bewijzen.
3. A1.4 blijft onderdeel van het cumulatieve profiel; `m0` is alleen de historische smoke-baseline. Een groen `m4`-artifact is geen deployment- of cutoverbewijs.
4. CI-03 mag componentstatus niet als parity- of cutoverbewijs gebruiken. O4 shadow parity en O5 canary zijn verplichte afzonderlijke bewijslagen.

## Bijhouden

Werk deze matrix bij in dezelfde PR die een niveau verandert. Een PR die alleen componentcode toevoegt mag geen `Wired` of hoger claimen; een PR die serverwiring toevoegt moet de bijbehorende integratie- en exact-head CI-evidence noemen.
