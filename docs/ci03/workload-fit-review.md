# CI-03 workloadcatalog en fit-review

Bron: [`workload-catalog.json`](workload-catalog.json), gegenereerd met `tools/ci03_workload_scan.py` uit exacte git refs van de aanwezige GroepOnline-checkouts. De scan bevat 257 jobs uit 19 repositories en 0 scanerrors.

Dit is een evidence snapshot voor O1-O3. Het is geen runtimeconfig en geen cutover.

## Totaalbeeld

| Fit | Aantal | Betekenis |
| --- | ---: | --- |
| `go-candidate` | 104 | eerste shadowinput nadat O4 start |
| `conditional` | 44 | eerst secret/service/artifact/pipelinevoorwaarden bewijzen |
| `no-go-excluded` | 83 | mutation/release/deploy/sync/reconcile/long-running grens |
| `review-gap` | 26 | dynamische of onvoldoende expliciete runner/workloadvorm |

Architectuur: 244 x64-jobs en 13 arm64-jobs. Artifactcontracten zijn relevant voor 85 jobs; cachemapping voor 126 jobs. De scan vond geen GitHub `services:`-blokken in deze set; container-/dependencyondersteuning blijft daarom vooral zichtbaar via action- en commandgebruik.

## Per repository

| Repository | Jobs | Go | Conditional | No-go | Review-gap |
| --- | ---: | ---: | ---: | ---: | ---: |
| `GroepOnline/.github` | 23 | 6 | 3 | 10 | 4 |
| `GroepOnline/ChefFactory` | 69 | 23 | 25 | 19 | 2 |
| `GroepOnline/Smart-load-orchestra` | 11 | 8 | 1 | 2 | 0 |
| `GroepOnline/chef-hub` | 5 | 5 | 0 | 0 | 0 |
| `GroepOnline/chefbar` | 4 | 3 | 0 | 1 | 0 |
| `GroepOnline/chefgroep-auth` | 33 | 10 | 8 | 15 | 0 |
| `GroepOnline/chefgroep-commander` | 22 | 5 | 0 | 6 | 11 |
| `GroepOnline/chefgroep-devin` | 3 | 3 | 0 | 0 | 0 |
| `GroepOnline/chefgroep-learnboard` | 1 | 1 | 0 | 0 | 0 |
| `GroepOnline/chefgroep-marketplace` | 7 | 2 | 1 | 3 | 1 |
| `GroepOnline/chefgroep-os` | 21 | 9 | 2 | 9 | 1 |
| `GroepOnline/chefgroep-radio` | 1 | 1 | 0 | 0 | 0 |
| `GroepOnline/chefgroep-skills` | 9 | 6 | 2 | 1 | 0 |
| `GroepOnline/chefgroep-status` | 10 | 7 | 0 | 2 | 1 |
| `GroepOnline/chefgroep.nl` | 14 | 3 | 0 | 5 | 6 |
| `GroepOnline/dreaming-sdk` | 7 | 4 | 0 | 3 | 0 |
| `GroepOnline/factory-config` | 1 | 1 | 0 | 0 | 0 |
| `GroepOnline/swarm-runtime` | 3 | 3 | 0 | 0 | 0 |
| `GroepOnline/tailscale-gitops` | 13 | 4 | 2 | 7 | 0 |

## Identiteit en provenance

Deze v2-catalog gebruikt canonieke `GroepOnline/<repository>` identity. Lokale checkoutnamen zijn alleen scanmetadata. Elke workload draagt exacte `source_commit_sha` en `source_tree_sha`; `source_ref_input` is alleen de symbolische scaninput en geen bewijs. De validator weigert dubbele canonieke workloadidentity `(repo, workflow_path, job_id)`, lokale repo-namen, ontbrekende tree-sha's en mismatches tussen workload- en repositoryprovenance.

## Beoordeelde fit

### Geschikte eerste shadowgroep

De 104 `go-candidate`-jobs zijn eindige verificationjobs zonder gedetecteerde secret-, service- of mutatieblokkade. Voorbeelden van clusters die als eerste parityset nuttig zijn:

- `Smart-load-orchestra` verify/unit/cluster-adjacent jobs, omdat deze repo zelf de orchestratorsemantiek al als verificationcontract heeft.
- `chefgroep-os` CI/test/policy/codeql/designcontractjobs, omdat die grotendeels geen hostmutatie doen.
- `chef-hub`, `chefbar`, `chefgroep-devin`, `chefgroep-learnboard`, `chefgroep-radio`, `factory-config` en `swarm-runtime`, omdat de scan daar uitsluitend of vrijwel uitsluitend finite verification ziet.
- `chefgroep-auth` workflow-lint, designparity, ancestry, DORA-prepare en driftjobs, maar alleen nadat per workflow gecontroleerd is dat artifact/inputdependencies uit de bestaande pipeline correct geëxtraheerd zijn.

`go-candidate` betekent nog geen runtime-go. Het betekent alleen dat de catalog geen blokkerende O1-O3-gap ziet. O4 moet duration, success/failure, artifacthash/log completeness en cost/budgetsignalen vergelijken.

### Migration-verification is differentieel, niet automatisch mutatie

`migration` in een workflow- of jobnaam is niet op zichzelf een release/deploy/control-plane-mutatie. Een migrationjob binnen een expliciete verificationworkflow kan alleen `go-candidate` zijn wanneer de workflow zelf geen mutationlane is én de job lokale ephemeral grensbewijzen bevat, bijvoorbeeld een `127.0.0.1`/`localhost` data-plane plus rootless/disposable/ephemeral/test boundary. `chefgroep-status` job `migration-postgres` / `migration-postgres-18` heeft die vorm en is daarom `go-candidate`. Zonder dat bewijs blijft zo'n job `conditional`; echte migrationworkflows of migrationjobs buiten verificationcontext blijven `no-go-excluded`.

### Conditional jobs

De 44 conditional jobs zijn niet automatisch afgekeurd. Ze hebben één of meer concrete voorwaarden:

- secretbindingen voor Linear, Notion, Factory, PostHog, Datadog, Clickhouse, webhook of externe API's;
- extractie uit een mutationpipeline wanneer een eigenlijk eenduidige verificationjob artifactinputs uit een release/deployflow krijgt;
- dynamische dependency- of cachebehoefte die eerst namespaced moet worden bewezen;
- handmatige workflowinputs die de runner- of workloadvorm veranderen.

De juiste behandeling is niet "secret meenemen in jobconfig". De juiste behandeling is een minimale `SecretRef` met provider, externe URI, rotatieversie en allowed binding, plus bewijs dat de isolationklasse het secret niet in logs, artifacts of retry-verkeer lekt.

### No-go voor CI-shadow

De 83 `no-go-excluded`-jobs zijn geen CI-cutoverinput. Ze omvatten deployment, releasepublicatie, sync/reconcile, cleanup, Tailscale-/Cloudflare-/hostcontrole, rollback/promotie of muterende fleet/statusoperaties. Die workloads kunnen later controlled CD worden, maar pas na O4/O5 evidence en expliciete go/no-go buiten dit catalogartifact.

Long-running services zijn per definitie uitgesloten. Ook als zo'n service technisch in een CI-runner kan starten, is hij geen finite workload met een completion boundary.

### Review-gap

De 26 `review-gap`-jobs gebruiken dynamische runnerexpressies, matrixinputs of ontbrekende expliciete runnerlabels. Voor die jobs kan architectuur of resourceprofiel niet eerlijk worden afgeleid. Eerst moet de workflow een concrete workloadkleur krijgen; daarna kan dezelfde catalogregeneratie ze opnieuw classificeren.

## O3 go/no-go conclusie

**Go voor shadowvoorbereiding, niet voor cutover.** De catalog bewijst dat er een voldoende grote set finite verificationworkloads bestaat om O4 shadow/parity zinvol te starten. De eerste cohort moet klein zijn en alleen uit `go-candidate`-jobs zonder artifactdependency buiten de eigen job komen.

**No-go voor brede cutover.** 83 mutatiejobs en 26 review-gaps maken een brede CI-overname op basis van deze scan onverantwoord. Conditional jobs mogen pas meedoen nadat hun secret-, service- en artifactcontracten bewezen zijn.

## Validatie

De catalog en het bijgeleverde sample-manifest zijn gevalideerd tegen [`workload-catalog.schema.json`](workload-catalog.schema.json); de inhoudelijke fail-closed checks lopen via:

```sh
python3 tools/check-ci03-catalog.py docs/ci03/workload-catalog.json
python3 tools/check-ci03-catalog.py docs/ci03/workload-catalog.json --sample docs/ci03/workload-sample.json
```

Dit is bewust een **handmatige gate** tot CI er een job voor heeft: eigenaar is het CI-03/O2-spoor (repo-maintainers), uitvoeren bij elke regeneratie van de catalog en vóór elke O-gate-signoff. Verplichte checks: exitcode 0, `ci03 catalog ok`, plus de unittest-suite (`python3 scripts/tests/test_ci03_catalog.py`, 13/13). De check draait niet automatisch in `.github/workflows/`; dat is een bewuste afweging tot de runner-image jsonschema/PyYAML gegarandeerd biedt, geen vergeten gate.

Resultaat op deze snapshot: `ci03 catalog ok: workloads=257 counts={'conditional': 44, 'go-candidate': 104, 'no-go-excluded': 83, 'review-gap': 26}`.

De schema-check controleert verplichte velden, enumwaarden en mappingvorm. De validator controleert daarnaast dat elke workload een pool/profile/isolation/artifact/cache/budget-mapping heeft, dat niet-go workloads een expliciete gap hebben, dat secret/service/containerworkloads niet onvoorwaardelijk go zijn en dat er geen waarschijnlijke secretwaarden in de catalog staan. `python3 scripts/tests/test_ci03_catalog.py` dekt dertien regressies: migration-verification differential, geldig sample/catalogus, duplicate canonieke workloadidentity, lokale checkoutnaam als repo, ontbrekende `source_tree_sha`, provenance-mismatch, foutieve fit-telling, long-running go-kandidatuur en canonieke remote-URL-normalisatie; alle dertien passen op deze snapshot.

## Beperkingen

- De classificatie is conservatief en evidencegericht; hij vervangt geen workloadspecifieke O4-review.
- GitHub workflow YAML bevat impliciete runnercapaciteit en toolcachegedrag. Die worden niet als hard runtimefeit geclaimd.
- Sommige verificationjobs zitten in een releasepipeline. Ze kunnen technisch geschikt zijn, maar blijven conditional totdat hun artifact/inputcontract los van de mutationlane is vastgelegd.
- De scan gebruikt exacte commit- en tree-SHA's in de JSON; symbolische refs zijn alleen scaninput. Latere workflowwijzigingen vereisen regeneratie; deze snapshot is geen levende synchronisatie.
