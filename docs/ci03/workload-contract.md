# CI-03 workloadcontract O1-O3

Dit contract is input voor shadow/parity. Het is geen cutover en autoriseert geen deployment, hostmutatie, secretmutatie, DNS- of Cloudflare-mutatie.

De machineleesbare inventaris staat in het manifest [`workload-catalog.json`](workload-catalog.json) met hash-verified workloadshards `workload-catalog.workloads-*.json`. De fit-review staat in [`workload-fit-review.md`](workload-fit-review.md).

## Identiteit en provenance

- `repo` is altijd de canonieke GitHub-identity `GroepOnline/<repository>`; lokale checkoutnamen zoals `-github` of `chefgroep-nl` zijn alleen scanmetadata onder `source_repositories[].checkout` en nooit workloadidentity.
- `source_ref_input` is alleen de symbolische scaninput. Het is geen bewijs. De exacte evidence identity is de combinatie `source_commit_sha` + `source_tree_sha` per workload, gekruist met `source_repositories[].commit_sha`/`tree_sha`.
- De canonieke workloadidentity is `(repo, workflow_path, job_id)`. Duplicaten zijn fail-closed, ook als `job_name` of workflowtitel verschilt.
- De catalogusversie is `ci03-o1-o3/v3`; v2 zonder expliciete multi-runtime `toolchain`-evidence is geen geldige shadowinput meer.
- Alle repositories uit de machineleesbare ChefFactory deploy-control SSOT `catalog/repository-targets.yaml` zijn verplichte scaninputs; deze snapshot bevat er 27. De scanner leest die lijst fail-closed uit de exacte `origin/main`-tree van ChefFactory en legt hem vast in `required_source_repositories`, zodat coverage niet stilletjes afhankelijk is van een handmatige repo-lijst. `GroepOnline/spoor` en `GroepOnline/pi-agent-orchestrator` zijn expliciete regressiecases binnen die coverage. Afwezigheid van een verplichte repository is een scanfout, geen impliciete uitsluiting; ondersteunende niet-deployment repos mogen daarnaast als extra scaninput voorkomen.

## Werklastklassen

| Klasse | Betekenis | Orchestratorbehandeling |
| --- | --- | --- |
| `verification-ephemeral` | Build, lint, unit/integrationtest, securityscan of contractcheck zonder control-plane-mutatie | Eerste shadowdoel; `jit_ephemeral` |
| `secret-bound-verification` | Verification die alleen externe API's leest of notificaties/statussen schrijft | Alleen na least-privilege `SecretRef`-binding en isolatiebewijs |
| `service-dependent-verification` | Verification met containers, services of browsermatrix | Alleen nadat de gekozen isolatieklasse die dependencies aantoonbaar ondersteunt |
| `capability-bound-verification` | Verification met GitHub write-permissions, Docker/Podman/sockettoegang, sudo, attestation/signing of vergelijkbare host/provenance-capabilities | Conditional tot de deterministische trust/capability/artifact gate scoped execution aantoonbaar maakt |
| `control-plane-mutation` | Deploy, release, publicatie, reconcile, sync, apply, cleanup of andere mutatie op systemen buiten de job | Geen CI-cutover; hoort bij controlled CD na O4/O5 |
| `long-running-service` | Server, daemon, listener of oneindige reconcile-loop | Uitgesloten van workloadcutover; dit is geen finite CI-job |

Write-permissions uit workflow- en jobniveau worden voor deze trust-prefilter conservatief geünioneerd. Dat is bewust niet alleen GitHubs effectieve tokenresolutie: selector-only of capability-onbewuste migratie mag niet aannemen dat een jobniveau-permission een bredere workflowgrant voldoende terugdringt. De uiteindelijke runtime trust/capability gate moet die exacte semantiek alsnog deterministisch bewijzen.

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
| Budget | `rate-ci-seconds`; `estimated_units` is timeout in seconden, of 1800 seconden als de workflow geen jobtimeout zet; impact-afgeleide `measured_usage` is de gemeten wall-clock executieduur in hele seconden en `measured_duration_ms` dezelfde timing in hele milliseconden |

Deze mapping is bewust conservatief. Een workflow zonder expliciete timeout krijgt geen onbegrensde lease: de catalog gebruikt 30 minuten als plafond voor shadowinschatting, terwijl de uiteindelijke `ExecutionProfile.timeout_sec` per workloadkleur wordt vastgesteld.

## Multi-runtime toolchainprofielen

`language` is alleen een compacte compatibiliteitssleutel. De autoritatieve runtime-evidence staat in `toolchain`: een geordende lijst van unieke runtimes met scanbewijs en optionele minimale versie. De validator eist dat `language` exact de `+`-join van die runtimes is en dat `profile_id` diezelfde combinatie encodeert.

Runtime-detectie is fail-closed en evidencegedreven:

- `setup-*` acties en directe commando's leveren aparte runtime-evidence.
- `bun` wordt niet langer in `node` weggeslagen; een Bun-only workload blijft `bun`.
- Wanneer een Bun job een `package.json`-script uitvoert dat `node` of een Node-shebang-binary zoals Vite gebruikt, krijgt de workload zowel `node` als `bun`.
- Expliciete `node-version`, `node-version-file`, `go-version-file` en `python-version` leveren waar mogelijk `min_version`.
- Als scannerbeleid gebruiken Vite 6+ workloads `node>=20` als conservatieve minimale runtimevloer, ook al kan een individuele Vite-release technisch een oudere Node ondersteunen. Dit is bewust profielbeleid en geen upstream claimsvervanging.

Voorbeeld: `GroepOnline/spoor` job `spoor.yml:web-check` gebruikt `oven-sh/setup-bun`, maar het uitgevoerde package-script gebruikt ook `node`; daarom is de workloadidentity `node+bun` met Node-minimum `20` in plaats van alleen `bun` of alleen `node`.

## Trust- en capabilitygrens

Deze catalogus classificeert workloadfit; hij is geen runner-trustautorisatie. Selector-only migratie naar een `isolated OCI` of ander ephemeral label is onvoldoende en onveilig. Jobs met secrets, write/deploy-capabilities, sudo, Docker/sockettoegang, artifactprovenance, signing of productie-admission mogen niet alleen op basis van een runnerlabel naar untrusted ephemeral CI worden verplaatst.

De catalog dupliceert bewust geen workflow-eventsemantiek. Of een concrete workflow voor `push`, same-repository `pull_request`, trusted-base `pull_request_target`, dispatch, reusable-call of een andere eventsemantiek geldt, is runtime-authoritative exact-head classificatie van ci-runners (`READ_ONLY_EXACT_WORKFLOW_CLASSIFICATION_NO_ADMISSION`). Het machineleesbare `admission_semantics` object in de catalog legt die scheiding vast; catalogrows zijn dus nooit op zichzelf een admissionpayload.

Voor elke concrete lane moet een aparte deterministische trust/capability/artifact gate bewijzen dat repository, workflow, job, trustklasse, artifactcontract en toegestane execution plane samen passen. De org-brede generic-private-ci admission/route SSOT en de ci-runners trustgate blijven daarvoor leidend. `go-candidate` in deze catalog betekent daarom uitsluitend dat de O1-O3-scan geen blokkerende workloadfit-gap ziet; het is geen bewijs dat de workload op een untrusted ephemeral runner mag landen.

GitHub-native draft-admission is geen portable workload. Een goedkope terminal-red sentinel zoals `Reject draft pull request` gebruikt bewust GitHub-eventstate om niet-admissible drafts af te wijzen; die control hoort bij GitHub admission, niet bij de eigenlijke verification workload. Zolang deterministic step-level `if` en exacte activity-provenance niet door Smart's portable binder zijn bewezen, moet een dergelijke workflow in een actuele CI-03 audit als GitHub-only/binding-blocked worden uitgesloten in plaats van benaderd of alsnog als portable shadowinput te gelden. Deze uitsluiting zegt niets over de fit van het onderliggende verification command zelf. Polling discovery zonder exacte activity-provenance blijft voor expliciete `pull_request.types` fail-closed; de runtimeclassifier mag die activiteit nooit uit een workflowfilter alleen veronderstellen.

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

- Jobs met `actions/upload-artifact` of `actions/download-artifact` krijgen `artifact-contract-required` en zijn daardoor `conditional`, ook als er verder geen secret-, service- of mutatieblokkade is. Shadow/parity moet artifactnaam, hash, grootte, retentie en logcompleteness vergelijken.
- Jobs met dependency- of buildcache krijgen `namespaced-cachestore-required` en zijn eveneens `conditional`. Cachemagneten mogen tenant, repo, workflow en arch niet mengen. De catalog-boolean `cache` is bewust een conservatieve scanindicator van cache-relevante actions/setup- of dependencyflow; hij is geen bewijs dat een concrete run werkelijk een remote cache hit had, maar hij is wel voldoende om cache-isolatie eerst te vereisen.
- Jobs zonder artifact/cache blijven `logs-only` respectievelijk `no-cache`; dat is geen automatische fit als secrets, services of mutaties aanwezig zijn. `artifact_mode` en `cache_mode` zijn daarmee geen vrij interpreteerbare tweede fit-as, maar het machineleesbare contractbewijs dat bij de conditional gap hoort.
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

- `go-candidate`: finite verification zonder secret-, service-, artifact-, cache- of mutatieblokkade; geschikt als eerste shadowinput. Fit is de sterkste primaire blokkade: een artifact/cachejob die tevens een mutation- of review-gapreden heeft blijft `no-go-excluded`/`review-gap`, maar artifact/cache voorkomt in elk geval een onvoorwaardelijke `go-candidate` en de validator handhaaft die grens.
- `conditional`: technisch finite, maar eerst secrets, services, artifact/inputcontract, cache-isolatie of pipeline-extractie bewijzen.
- `no-go-excluded`: mutatie, release/deploy, sync/reconcile, host/netwerkcontrole of long-running karakter; niet gebruiken voor CI-shadow.
- `review-gap`: runnerlabel of jobvorm is dynamisch/onvoldoende expliciet; eerst workloadspecificatie aanscherpen.

## Expliciete uitsluitingen

Geen catalogrecord claimt:

- dat de workload al op de orchestrator kan draaien;
- dat artifacthashes of logs gelijk zijn aan incumbent CI;
- dat deploy- of releasejobs mogen worden overgenomen;
- dat bestaande hosts, DNS, Cloudflare, secrets of runnerfleet worden aangepast.

Die claims mogen pas ontstaan uit O4/O5 shadow/parity- en canarybewijs.
