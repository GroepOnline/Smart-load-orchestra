# CI-03 workloadcontract O1-O3

Dit contract is input voor shadow/parity. Het is geen cutover en autoriseert geen deployment, hostmutatie, secretmutatie, DNS- of Cloudflare-mutatie.

De machineleesbare inventaris staat in [`workload-catalog.json`](workload-catalog.json). De fit-review staat in [`workload-fit-review.md`](workload-fit-review.md).

## Identiteit en provenance

- `repo` is altijd de canonieke GitHub-identity `GroepOnline/<repository>`; lokale checkoutnamen zoals `-github` of `chefgroep-nl` zijn alleen scanmetadata onder `source_repositories[].checkout` en nooit workloadidentity.
- `source_ref_input` is alleen de symbolische scaninput. Het is geen bewijs. De exacte evidence identity is de combinatie `source_commit_sha` + `source_tree_sha` per workload, gekruist met `source_repositories[].commit_sha`/`tree_sha`.
- De canonieke workloadidentity is `(repo, workflow_path, job_id)`. Duplicaten zijn fail-closed, ook als `job_name` of workflowtitel verschilt.
- De catalogusversie is `ci03-o1-o3/v2`; v1 zonder canonieke repositoryidentity en tree-provenance is geen geldige shadowinput meer.

## Werklastklassen

| Klasse | Betekenis | Orchestratorbehandeling |
| --- | --- | --- |
| `verification-ephemeral` | Build, lint, unit/integrationtest, securityscan of contractcheck zonder control-plane-mutatie | Eerste shadowdoel; `jit_ephemeral` |
| `secret-bound-verification` | Verification die alleen externe API's leest of notificaties/statussen schrijft | Alleen na least-privilege `SecretRef`-binding en isolatiebewijs |
| `service-dependent-verification` | Verification met containers, services of browsermatrix | Alleen nadat de gekozen isolatieklasse die dependencies aantoonbaar ondersteunt |
| `control-plane-mutation` | Deploy, release, publicatie, reconcile, sync, apply, cleanup of andere mutatie op systemen buiten de job | Geen CI-cutover; hoort bij controlled CD na O4/O5 |
| `long-running-service` | Server, daemon, listener of oneindige reconcile-loop | Uitgesloten van workloadcutover; dit is geen finite CI-job |

## Migration-verification boundary

`migration` in een workflow- of jobnaam is niet op zichzelf een control-plane-mutatie. Een verificationmigration kan alleen `go-candidate` zijn wanneer de job zelf lokale ephemeral grensbewijzen bevat, bijvoorbeeld een localhost/127.0.0.1 data-plane plus rootless/disposable/ephemeral/test boundary. Zonder dat bewijs blijft zo'n job `conditional`; echte migration- of mutationworkflows blijven `no-go-excluded`.

## Resourceprofielen

De catalog gebruikt logische profielen; ze zijn nog niet geprovisioneerd als bootstrapconfig.

| Profieldeel | Mapping |
| --- | --- |
| Architectuur | `x64` of `arm64`, afgeleid van de huidige runnerlabels |
| Grootte | `small` voor lint/policy/contract, `standard` voor normale build/test, `large` voor e2e/perf/heavy/full-suite |
| Pool | `pool-ci-ephemeral-x64` of `pool-ci-ephemeral-arm64` |
| ExecutionProfile | `profile-ci-<language>-<size>-<arch>` |
| Handoff/isolation | `jit_ephemeral` voor alle eerste candidates; `external-ci` en `http-burst` zijn geen eerste cutoverpad |
| Budget | `rate-ci-seconds`; `estimated_units` is timeout in seconden, of 1800 seconden als de workflow geen jobtimeout zet |

Deze mapping is bewust conservatief. Een workflow zonder expliciete timeout krijgt geen onbegrensde lease: de catalog gebruikt 30 minuten als plafond voor shadowinschatting, terwijl de uiteindelijke `ExecutionProfile.timeout_sec` per workloadkleur wordt vastgesteld.

## Secretklassen

De catalog bevat secret-namen als inventarismetadata, nooit secret-waarden. Voor shadow/parity moeten waarden alleen via `SecretRef` en provider bindingen lopen.

| Secretklasse | Voorbeelden uit de scan | Behandeling |
| --- | --- | --- |
| `github-actions-token` | `GITHUB_TOKEN` | Gebruik job-scoped kortstondige credentials waar mogelijk |
| `notification-webhook` | CI notify webhook | Aparte minimale scope; nooit combineren met deployrechten |
| `control-plane-automation` | Linear-, Notion-, Factory- of Chef-automation tokens | Conditional tot binding en scope bewezen zijn |
| `cloud-edge` | Cloudflare/R2 | Geen orchestratorfit zolang er ook edge-mutatie plaatsvindt |
| `ssh-deploy` | SSH-key/known-hosts | Uitgesloten voor CI-shadow; controlled CD-scope |
| `package-publish` | npm/PyPI tokens | Uitgesloten voor CI-shadow; release-scope |
| `analytics` | PostHog/Datadog | Conditional; liever lees- of webhook-only scoping |
| `tailscale-control` | Tailscale OAuth/API | Uitgesloten voor CI-shadow; netwerkcontrol-plane |
| `data-plane` | Clickhouse-credentials | Conditional op data- en isolatiebewijs |
| `external-service` | overige externe API-tokens | Per token classificeren vóór shadow |

## Artifacts en cache

- Jobs met `actions/upload-artifact` of `actions/download-artifact` krijgen `artifact-contract-required`. Shadow/parity moet artifactnaam, hash, grootte, retentie en logcompleteness vergelijken.
- Jobs met dependency- of buildcache krijgen `namespaced-cachestore-required`. Cachemagneten mogen tenant, repo, workflow en arch niet mengen.
- Jobs zonder artifact/cache blijven `logs-only` respectievelijk `no-cache`; dat is geen automatische fit als secrets, services of mutaties aanwezig zijn.
- Hostspecifieke paden, runnerhome, publieke netwerktoegang of impliciete GitHub-hosted toolcaches zijn geen harde contractwaarden. Ze moeten via `ExecutionProfile`, adapterconfig of expliciete gap worden vertaald.

## Schema- en entityaansluiting

De catalog voegt geen 21e canonieke entity toe. Ze gebruikt alleen bestaande schemaversie `1.0` entiteiten:

- `Job` voor finite workloadaanvraag, idempotency, priority, trust tier, pool, profile en budgetkoppeling.
- `ExecutionProfile` voor isolationvolgorde, resources, timeout, cachepolicy en toegestane `SecretRef`s.
- `Pool` en `System` voor x64/arm64 capaciteit en handoffmode-ondersteuning.
- `SecretRef` voor provider, externe URI, rotatieversie en allowed bindings.
- `CacheStore` voor namespaced artifact/cacheopslag.
- `RateCard`, `Budget` en `TenantQuota` voor estimate/reserve/settle-evidence.
- `AdapterType` alleen wanneer een ondersteunde handoffadapter extra config nodig heeft.
- `DecisionTrace`, `Attempt` en `Event` als bewijs voor placement, execution en reconciliation. De additive impact/dedupe-uitbreiding staat in [`impact-dedupe-contract.md`](impact-dedupe-contract.md).

## Go/no-go betekenis

- `go-candidate`: finite verification zonder secret-, service- of mutatieblokkade; geschikt als eerste shadowinput.
- `conditional`: technisch finite, maar eerst secrets, services, artifact/inputcontract of pipeline-extractie bewijzen.
- `no-go-excluded`: mutatie, release/deploy, sync/reconcile, host/netwerkcontrole of long-running karakter; niet gebruiken voor CI-shadow.
- `review-gap`: runnerlabel of jobvorm is dynamisch/onvoldoende expliciet; eerst workloadspecificatie aanscherpen.

## Expliciete uitsluitingen

Geen catalogrecord claimt:

- dat de workload al op de orchestrator kan draaien;
- dat artifacthashes of logs gelijk zijn aan incumbent CI;
- dat deploy- of releasejobs mogen worden overgenomen;
- dat bestaande hosts, DNS, Cloudflare, secrets of runnerfleet worden aangepast.

Die claims mogen pas ontstaan uit O4/O5 shadow/parity- en canarybewijs.
