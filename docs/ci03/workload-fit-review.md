# CI-03 workloadcatalog en fit-review

Bron: [`workload-catalog.json`](workload-catalog.json), gegenereerd met `go run ./tools/cmd/slo-tool ci03-workload-scan` uit exacte git refs van de aanwezige GroepOnline-checkouts. De scan bevat 424 jobs uit 35 repositories en 0 scanerrors.

Dit is een evidence snapshot voor O1-O3. Het is geen runtimeconfig en geen cutover.

## Totaalbeeld

| Fit | Aantal | Betekenis |
| --- | ---: | --- |
| `go-candidate` | 62 | eerste shadowinput nadat O4 start én nadat de aparte trust/capability gate positief is |
| `conditional` | 199 | eerst secret/service/artifact/cache/pipeline/trust/capability-voorwaarden bewijzen |
| `no-go-excluded` | 133 | mutation/release/deploy/sync/reconcile/long-running grens |
| `review-gap` | 30 | dynamische of onvoldoende expliciete runner/workloadvorm |

Architectuur: 409 x64-jobs en 15 arm64-jobs. Artifactcontracten zijn relevant voor 121 jobs; cachemapping voor 187 jobs. De scan vond geen GitHub `services:`-blokken in deze set; container-/dependencyondersteuning blijft daarom vooral zichtbaar via action- en commandgebruik.

## Per repository

| Repository | Jobs | Go | Conditional | No-go | Review-gap |
| --- | ---: | ---: | ---: | ---: | ---: |
| `GroepOnline/.github` | 23 | 1 | 8 | 10 | 4 |
| `GroepOnline/ChefFactory` | 69 | 5 | 43 | 19 | 2 |
| `GroepOnline/Smart-load-orchestra` | 12 | 1 | 9 | 2 | 0 |
| `GroepOnline/agent-control-plane` | 3 | 2 | 0 | 0 | 1 |
| `GroepOnline/agent-runtime` | 7 | 1 | 4 | 2 | 0 |
| `GroepOnline/chef-hub` | 5 | 1 | 4 | 0 | 0 |
| `GroepOnline/chefbar` | 4 | 0 | 3 | 1 | 0 |
| `GroepOnline/chefgroep-auth` | 33 | 3 | 15 | 15 | 0 |
| `GroepOnline/chefgroep-commander` | 22 | 0 | 6 | 6 | 10 |
| `GroepOnline/chefgroep-devin` | 3 | 1 | 2 | 0 | 0 |
| `GroepOnline/chefgroep-edge` | 1 | 1 | 0 | 0 | 0 |
| `GroepOnline/chefgroep-fleet` | 1 | 0 | 1 | 0 | 0 |
| `GroepOnline/chefgroep-infra` | 5 | 0 | 5 | 0 | 0 |
| `GroepOnline/chefgroep-learnboard` | 1 | 0 | 1 | 0 | 0 |
| `GroepOnline/chefgroep-marketplace` | 7 | 0 | 3 | 3 | 1 |
| `GroepOnline/chefgroep-os` | 21 | 1 | 11 | 9 | 0 |
| `GroepOnline/chefgroep-radio` | 1 | 0 | 1 | 0 | 0 |
| `GroepOnline/chefgroep-share` | 12 | 1 | 7 | 4 | 0 |
| `GroepOnline/chefgroep-skills` | 9 | 3 | 5 | 1 | 0 |
| `GroepOnline/chefgroep-status` | 10 | 1 | 6 | 2 | 1 |
| `GroepOnline/chefgroep-vault` | 13 | 1 | 5 | 6 | 1 |
| `GroepOnline/chefgroep.nl` | 14 | 1 | 5 | 5 | 3 |
| `GroepOnline/ci-runners` | 3 | 1 | 1 | 0 | 1 |
| `GroepOnline/dreaming-sdk` | 7 | 0 | 4 | 3 | 0 |
| `GroepOnline/dsh-frontend` | 7 | 2 | 2 | 2 | 1 |
| `GroepOnline/dsh-home` | 3 | 0 | 1 | 2 | 0 |
| `GroepOnline/factory-config` | 1 | 0 | 1 | 0 | 0 |
| `GroepOnline/joep-brain` | 0 | 0 | 0 | 0 | 0 |
| `GroepOnline/kater-dev-tools` | 17 | 10 | 4 | 3 | 0 |
| `GroepOnline/opencodex` | 28 | 5 | 10 | 9 | 4 |
| `GroepOnline/pi-agent-orchestrator` | 27 | 3 | 11 | 12 | 1 |
| `GroepOnline/pi-wishcraft` | 19 | 9 | 5 | 5 | 0 |
| `GroepOnline/spoor` | 20 | 4 | 11 | 5 | 0 |
| `GroepOnline/swarm-runtime` | 3 | 1 | 2 | 0 | 0 |
| `GroepOnline/tailscale-gitops` | 13 | 3 | 3 | 7 | 0 |

## Identiteit en provenance

Deze v3-catalog gebruikt canonieke `GroepOnline/<repository>` identity. Lokale checkoutnamen zijn alleen scanmetadata. Elke workload draagt exacte `source_commit_sha` en `source_tree_sha`; `source_ref_input` is alleen de symbolische scaninput en geen bewijs. De validator weigert dubbele canonieke workloadidentity `(repo, workflow_path, job_id)`, lokale repo-namen, ontbrekende tree-sha's en mismatches tussen workload- en repositoryprovenance.

Alle 27 repositories uit de machineleesbare ChefFactory deploy-control SSOT `catalog/repository-targets.yaml` zijn nu verplichte scaninputs en aanwezig in deze snapshot; de scanner legt die verplichte lijst vast in `required_source_repositories`. `GroepOnline/spoor` en `GroepOnline/pi-agent-orchestrator` zijn de directe regressiecases uit de gemelde coveragegap. De catalog bevat daarnaast 8 ondersteunende niet-deployment repositories die al in de O1-O3 scanscope zaten, in totaal 35 repositories. Afwezigheid van een verplichte governance-repository is een scanfout en mag niet stiekem als uitsluiting worden gelezen. `GroepOnline/joep-brain` heeft in deze exacte tree geen workflowjobs; aanwezigheid met nul workloads is daardoor wel coveragebewijs, maar geen shadowinput.

## Toolchain- en trustgrenzen

De v3-catalog gebruikt `toolchain` als autoritatieve multi-runtime evidence. `language` is alleen de geordende `+`-join daarvan. `GroepOnline/spoor` `spoor.yml:web-check` is bijvoorbeeld `node+bun`: Bun installeert en start de checks, terwijl het package-script ook `node` gebruikt en de Vite 6-afhankelijkheid in deze catalog een conservatieve Node-minimumvloer van `20` oplevert. `GroepOnline/pi-agent-orchestrator` gebruikt `.nvmrc` met Node `22.22.3` voor de meeste finite Node-workloads; die versie staat in `toolchain[].min_version`, niet alleen impliciet in workflow YAML.

De catalog blijft een workloadfit-inventaris, geen trustautorisatie. De org-audit van selector-only `isolated OCI` migraties laat zien dat runnerlabels alleen onvoldoende zijn. Secrets, write/deploy-capabilities, sudo, Docker/sockettoegang, artifactprovenance en signing vereisen een aparte deterministische trust/capability/artifact gate voordat ephemeral placement überhaupt kandidaat is. Write-permissions uit workflow- en jobniveau worden in deze prefilter conservatief geünioneerd; de catalog vertrouwt er dus niet op dat een jobniveau-permission een bredere workflowgrant altijd terugdringt. Deze catalog maakt die grens zichtbaar maar vervangt hem niet.

## Beoordeelde fit

### Geschikte eerste shadowgroep

De 62 `go-candidate`-jobs zijn eindige verificationjobs zonder gedetecteerde secret-, service-, artifact-, cache- of mutatieblokkade. Voorbeelden van clusters die als eerste parityset nuttig zijn:

- `kater-dev-tools` finite lint/type/unit/integration/e2e/package/security/gate/design/no-org-leak jobs, de grootste schone cluster in deze snapshot.
- `pi-wishcraft` whitespace/typecheck/lint/circular/file-size/boundaries/i18n/package-contract/audit jobs.
- geselecteerde `spoor` quality/security/scope/codeql-jobs en `opencodex` lint/design/issue/security-audit-jobs, maar alleen per workload omdat die repositories ook mutation- of capabilitylanes bevatten.
- singleton verificationjobs zoals `Smart-load-orchestra` hygiene, `chefgroep-os` merge-gate, `chefgroep-devin` learning-change-policy, `swarm-runtime` test en `agent-runtime` environment-validation.
- geselecteerde `chefgroep-auth` rust-sdk/ui-slop/workflow-probe jobs; artifact- of cachedragende verificationjobs in dezelfde repo blijven conditional tot hun contract is bewezen.

`go-candidate` betekent nog geen runtime-go. Het betekent alleen dat de catalog geen blokkerende O1-O3-gap ziet. O4 moet duration, success/failure, artifacthash/log completeness en cost/budgetsignalen vergelijken.

### Migration-verification is differentieel, niet automatisch mutatie

`migration` in een workflow- of jobnaam is niet op zichzelf een release/deploy/control-plane-mutatie. Een migrationjob binnen een expliciete verificationworkflow kan alleen `go-candidate` zijn wanneer de workflow zelf geen mutationlane is, de job lokale ephemeral grensbewijzen bevat én er verder geen host-, artifact- of cacheblokkade is. `chefgroep-status` job `migration-postgres` / `migration-postgres-18` heeft lokale ephemeral evidence, maar is in deze snapshot alsnog `conditional` door gedetecteerde host-capability (`sudo`) en cachevereisten; dat is bewust differentieel row-bewijs in plaats van een naamgebaseerde uitsluiting. Echte migrationworkflows of migrationjobs buiten verificationcontext blijven `no-go-excluded`.

### Conditional jobs

De 199 conditional jobs zijn niet automatisch afgekeurd. Ze hebben één of meer concrete voorwaarden:

- secretbindingen voor Linear, Notion, Factory, PostHog, Datadog, Clickhouse, webhook of externe API's;
- expliciete GitHub write-permissions of host/provenance-capabilities zoals Docker, sudo, attestation/signing of package/publicatiecapability;
- extractie uit een mutationpipeline wanneer een eigenlijk eenduidige verificationjob artifactinputs uit een release/deployflow krijgt;
- dynamische dependency- of cachebehoefte die eerst namespaced moet worden bewezen;
- handmatige workflowinputs die de runner- of workloadvorm veranderen.

De juiste behandeling is niet "secret meenemen in jobconfig". De juiste behandeling is een minimale `SecretRef` met provider, externe URI, rotatieversie en allowed binding, plus bewijs dat de isolationklasse het secret niet in logs, artifacts of retry-verkeer lekt.

### No-go voor CI-shadow

De 133 `no-go-excluded`-jobs zijn geen CI-cutoverinput. Ze omvatten deployment, releasepublicatie, sync/reconcile, cleanup, Tailscale-/Cloudflare-/hostcontrole, rollback/promotie of muterende fleet/statusoperaties. Die workloads kunnen later controlled CD worden, maar pas na O4/O5 evidence en expliciete go/no-go buiten dit catalogartifact.

Long-running services zijn per definitie uitgesloten. Ook als zo'n service technisch in een CI-runner kan starten, is hij geen finite workload met een completion boundary.

### Review-gap

De 30 `review-gap`-jobs gebruiken dynamische runnerexpressies, matrixinputs of ontbrekende expliciete runnerlabels. Voor die jobs kan architectuur of resourceprofiel niet eerlijk worden afgeleid. Eerst moet de workflow een concrete workloadkleur krijgen; daarna kan dezelfde catalogregeneratie ze opnieuw classificeren.

## O3 go/no-go conclusie

**Go voor shadowvoorbereiding, niet voor cutover.** De catalog bewijst dat er een voldoende grote set finite verificationworkloads bestaat om O4 shadow/parity zinvol te starten. De eerste cohort moet klein zijn en alleen uit `go-candidate`-jobs komen; artifact- en cacheworkloads zijn in deze catalog nooit onvoorwaardelijk `go-candidate`; ze zijn `conditional` tot hun contractbewijs bestaat, tenzij een sterkere mutation- of review-gapblokkade al primair geldt.

**No-go voor brede cutover.** 133 mutatiejobs en 30 review-gaps maken een brede CI-overname op basis van deze scan onverantwoord. Conditional jobs mogen pas meedoen nadat hun secret-, service-, artifact- én trust/capabilitycontracten bewezen zijn.

## Validatie

De catalog en het bijgeleverde sample-manifest zijn gevalideerd tegen [`workload-catalog.schema.json`](workload-catalog.schema.json); de inhoudelijke fail-closed checks lopen via:

```sh
go run ./tools/cmd/slo-tool check-ci03-catalog docs/ci03/workload-catalog.json
go run ./tools/cmd/slo-tool check-ci03-catalog docs/ci03/workload-catalog.json --sample docs/ci03/workload-sample.json
```

Dit is bewust een **handmatige gate** tot CI er een job voor heeft: eigenaar is het CI-03/O2-spoor (repo-maintainers), uitvoeren bij elke regeneratie van de catalog en vóór elke O-gate-signoff. Verplichte checks: exitcode 0, `ci03 catalog ok`, plus de Go-unittest-suite (`go test ./tools/internal/ci03/...`). De catalog-validatie draait niet automatisch op externe repos in `.github/workflows/` omdat regeneratie lokale governance-checkouts vereist; de Go-tests onder `tools/internal/ci03/...` draaien wel mee in `make verify-unit-pbt-cov`.

Regeneratie vereist een volledige repos-root met alle governance-checkouts op de bedoelde exacte refs. Een incomplete root is geen geldige catalogusinput: de scanner produceert dan wel een JSON-artifact, maar met expliciete `checkout missing`/coverage-errors die de validator fail-closed afkeurt. Die afkeuring is bewust; er is nog geen GitHub-exact scannerpad dat zonder lokale checkouts dezelfde volledige tree-inhoud bewijst.

Resultaat op deze snapshot: `ci03 catalog ok: workloads=424 counts={'conditional': 199, 'go-candidate': 62, 'no-go-excluded': 133, 'review-gap': 30}`.

De schema-check controleert verplichte velden, enumwaarden en mappingvorm. De validator controleert daarnaast dat elke workload een pool/profile/isolation/artifact/cache/budget-mapping heeft, dat toolchainruntimes uniek zijn, scanbewijs dragen, exact met `language` overeenkomen en in `profile_id` zijn geëncodeerd, dat niet-go workloads een expliciete gap hebben, dat secret/service/container-, write-permission-, host-capability-, artifact- en cacheworkloads niet onvoorwaardelijk go zijn en dat artifact/cache-mapping exact met de booleans overeenkomt, dat elke gedeclareerde verplichte governancerepository exacte source-provenance heeft en dat er geen waarschijnlijke secretwaarden in de catalog staan. `go test ./tools/internal/ci03/...` dekt de regressies voor migration-verification differential, provenance, fit-telling, long-running uitsluiting, remote-identiteit, machineleesbare deployment-governance-coverage, multi-runtime detectie, Bun/Node/Vite-inferentie, dynamische GitHub-expressies en validator-mismatches op deze snapshot.

## Beperkingen

- De scanner gebruikt exacte git-trees, geen GitHub repository-metadata. Visibility, archived-status, billing admission en route/trust-inventory blijven daarom downstream gates; aanwezigheid in deze catalog is workloadinventaris, geen activerings- of runnerroutebeslissing. De catalog dupliceert ook geen workflow-eventsemantiek: ci-runners exact-head classificatie (`READ_ONLY_EXACT_WORKFLOW_CLASSIFICATION_NO_ADMISSION`) blijft runtime-authoritative voor push/pull_request/pull_request_target/dispatch/reusable-semantiek en capabilityreview.
- De classificatie is conservatief en evidencegericht; hij vervangt geen workloadspecifieke O4-review.
- GitHub workflow YAML bevat impliciete runnercapaciteit en toolcachegedrag. Die worden niet als hard runtimefeit geclaimd.
- Sommige verificationjobs zitten in een releasepipeline. Ze kunnen technisch geschikt zijn, maar blijven conditional totdat hun artifact/inputcontract los van de mutationlane is vastgelegd.
- De scan gebruikt exacte commit- en tree-SHA's in de JSON; symbolische refs zijn alleen scaninput. Latere workflowwijzigingen vereisen regeneratie; deze snapshot is geen levende synchronisatie.
