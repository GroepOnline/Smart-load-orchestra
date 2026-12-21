# CI-03 shadow parity comparator contract

Status: technische voorbereiding. GitHub blijft authoritative voor elke gate. Dit contract voert zelf geen workload uit, verandert geen branch protection en is geen cutoverbewijs.

Control-plane dispatchsemantiek: `shadow` en `canary` zijn evidence/rolloutmodes, geen execution-suppression voor ephemeral verificationwork. Een geaccepteerde `jit_ephemeral` job maakt in die modes daarom wél een echte Attempt, placement-DecisionTrace, capaciteitsreservering en, als de job een `budget_id` heeft, een budgetreservering. Zonder die runtime-effecten kan O4 nooit duration, outcome, artifact/log completeness of cost/budget signals meten. In `shadow` blijven `external-ci`, `http-burst` en `cd` juist zonder placement omdat die effecten buiten een ephemeral sandbox kunnen hebben. Die executie is ephemeral en niet-authoritative voor de GitHub-gate. Dit verandert niets aan de fixturestatus hieronder: er is nog steeds geen echte cohortrun of parityclaim.

## Doel

`chef-bridge parity-report` vergelijkt incumbent-resultaten en orchestrator-resultaten voor identieke inputs. De comparator maakt false green expliciet en faalt de rapportage wanneer outcome, artifact- of logbewijs niet vergelijkbaar is.

## Input

Beide inputs zijn JSONL met één record per regel. De vergelijkingssleutel is:

`event_id`, `repo`, `ref`, `head_sha`, `workflow`, `job`, `gate`, `event_type`, `injection`

Elke regel bevat daarnaast:

| Veld | Betekenis |
| --- | --- |
| `ref` | bijvoorbeeld `refs/pull/<n>/merge`, `refs/heads/main` of een merge-group ref |
| `head_sha` | exacte immutable execution-commit waarop de workload inhoudelijk draaide; voor `pull_request` is dit de geverifieerde merge-commit, niet de candidate-head die GitHubs job/check-run API als presentatieveld kan tonen |
| `outcome` | genormaliseerde gate-uitkomst: `success`, `failure`, `cancelled` of `timed_out` |
| `outcome_class` | canonieke orchestratorclassificatie uit O3; verplicht in orchestrator-input, optioneel/afwezig in incumbent-input |
| `duration_ms` | gemeten werkduur in milliseconden |
| `cost_micros` | budgetsignaal in micro-eenheden; bij het verplichte `cost_model` `runner_budget_seconds_microunits_v1` exact `ceiling(duration_ms/1000) * 1_000_000` micro-budgetseconden, geen dollar- of RateCard-claim |
| `cost_model` | verplichte machineleesbare semantiek voor `cost_micros`; nu alleen `runner_budget_seconds_microunits_v1`, zodat budgetseconden nooit stilletjes met geld of providerbilling worden verward |
| `cache_state` | `hit`, `miss` of `disabled` |
| `stability` | `stable`, `flaky` of `unknown` op basis van retry/historiebewijs voor dezelfde logische input |
| `artifact_hashes` | map van artifactnaam naar `sha256:<64 lowercase hex>`; verplicht als veld, maar alleen vergelijkbaar leeg bij expliciete logs-only artifactmode |
| `artifact_mode` | optioneel bewijs van het artifactcontract: `logs-only` voor artifactvrije jobs of `artifact-contract-required` voor jobs met artifactcontract; beide zijden moeten dezelfde mode hebben |
| `log_complete` | verplichte boolean; afwezigheid is een inputfout |

Voor nieuwe impact-afgeleide orchestratorexecutie is canonical `attempt.completed.measured_duration_ms` de bron voor `duration_ms`; het budgetveld `measured_usage` blijft afgeronde hele seconden en mag niet als millisecondinput worden gebruikt. Wel is `measured_usage` voor diezelfde impact-afgeleide executie de enige toegestane bron voor `cost_micros`: exact `measured_usage * 1_000_000` micro-budgetseconden. De comparator valideert die waarde ook tegen `duration_ms` als `ceiling(duration_ms/1000) * 1_000_000`. Dit is een runner-budget/occupancysignaal voor vergelijkbare self-hosted lanes, geen monetaire kostprijs en geen bewijs dat RateCard-pricing al operationeel is gekoppeld.
Canonical `attempt.completed.log_complete` is voor diezelfde executie de bron voor `log_complete`; `false` blijft bewust een bruikbare negatieve parity-input in plaats van een ontbrekende of als succes verhulde waarde.

Een artifacthash hoort over de canonieke artifactinhoud, niet over een log met timestamps of andere vluchtige metadata. Die vluchtige content wordt eerst genormaliseerd of uitgesloten; `log_complete` bewijst alleen of het logbewijs compleet is.

`event_type` is `pull_request`, `push` of `merge_group`. `injection` is `none`, `error`, `timeout`, `tamper`, `cachemiss`, `cancel` of `supersede`. Onbekende velden, dubbele sleutels en lege records zijn inputfouten.


## Orchestrator evidenceprojectie

`chef-bridge project-parity-evidence` is de enige orchestratorprojector naar deze JSONL; hij voert zelf geen workload uit en verandert geen GitHub-status. Hij leest de bounded telemetryhistory vanaf het begin, filtert die verplicht op het exacte halfopen measurement-window `[--window-start,--window-end)`, leest alleen Jobs binnen dat window terug via de control-plane en projecteert alleen terminal direct-source evidence die binnen het expliciete cohortmanifest valt. Het commando faalt closed bij een afgekapte history, ontbrekende duration/log/executor/source-event evidence voor een identificeerbare cohortjob, ontbrekende gate-mapping, incomplete per-input cohortcoverage of duplicaat-terminalbewijs; legacy/non-cohort evidence wordt alleen geteld als skip en mag cohortcoverage nooit maskeren. De JSONL wordt atomisch met mode `0600` geschreven en een bestaand outputbestand wordt nooit vervangen; gebruik voor elke projectorrun een nieuw evidencepad. stdout is alleen het projectierapport. De huidige telemetry-API leest gepagineerd en niet als atomair clustersnapshot; een parityrun moet daarom een afgesloten of extern stilgezet measurement-window gebruiken. Die atomiciteitgrens is bewust operationeel en geen verborgen correctnessaanname van de comparator; een atomic telemetry-snapshot blijft een aparte control-plane root-gap voordat online/onbeperkt draaiende history als exacte stabiliteitsinput mag gelden.

Voor deze artifact/cache-vrije direct-source lane gelden de afgeleide velden als exact contract, niet als operatorinvulling:

- `event_id` is de deterministische logische input `direct-src-v1:<event_type>:<repo>:<source-ref>:<head_sha>`; transportdelivery-id's zijn geen parity-inputidentiteit.
- `injection` is alleen `none`. Canonieke runtime-evidence bevat nu geen chaosinjectie-identiteit, dus error/timeout/tamper/cachemiss/cancel/supersede-injecties mogen nooit uit outcome worden geraden; die vereisen aparte harnessmetadata voordat ze in een echte cohort mogen worden gebruikt.
- `artifact_mode` is `logs-only` met exact lege `artifact_hashes` omdat admission alleen classifier-evidence zonder artifactdependency, artifactsteps of provenance attestation accepteert.
- `cache_state` is `disabled` omdat de runner ephemeral cache/home-directories afdwingt en deze lane geen gedeelde dependency/buildcache consumeert.
- `cost_model` is `runner_budget_seconds_microunits_v1` en `cost_micros` is exact `measured_usage * 1_000_000` micro-budgetseconden onder dat model; het is geen monetaire RateCard- of cloudbillingclaim.
- `stability` wordt alleen uit herhaalde substantive terminal outcomes voor dezelfde logische key in de gelezen history afgeleid: `flaky` bij verschillende substantive outcomes, `stable` pas bij minstens de expliciete `--stability-min-runs` gelijke substantive outcomes, anders `unknown`. `cancelled`, `superseded` en `skipped` zijn control-flow outcomes en tellen niet als substantive stabiliteitsbewijs. Bij meerdere records voor dezelfde key wordt deterministisch de nieuwste terminal completion als per-run record gebruikt. Normale direct-source admissiondedupe convergeert op één canonieke Job voor dezelfde input; organische repeats zijn daarom geen verwachte bron van `stable`. Eerlijke `stable`/`flaky` classification vereist daarom expliciete controlled-repeat executions van dezelfde logische input; zonder die executions blijft `unknown` de correcte uitkomst en de comparator `uncomparable` in plaats van parity te verzinnen.

## Controlled-repeat shadow measurement

`chef-bridge repeat-shadow-measurement` is de enige operatorharness die bewust meerdere substantive executions van exact dezelfde canonieke impact admissiont. Het is geen ingresspad en verandert normale webhook/direct-source dedupe niet. De operator kiest expliciet een bestaande canonical source Job en een stabiele lowercase `measurement_id`; `--repeats` is hard begrensd op 1 tot en met 10. Het commando leest eerst de actuele platformpolicy en faalt closed tenzij die exact `dispatch_mode=shadow` én `dedupe_policy=none` is; elke andere impact-dedupepolicy kan queued repeats immers samenvoegen of superseden en zou measurementbewijs stilletjes verminderen. Daarna leest het de exacte source Job terug en vereist het schema v1, matching job-id evidence, valide canonieke impact, source-event evidence en `jit_ephemeral` handoff. Elke repeat is een admission-copy met exact dezelfde tenant/pool/source/profile/priority/trust/handoff/estimated-units/resources/budget en de volledige canonieke impact inclusief identity, maar een eigen deterministische transportkey `controlled-repeat:<source-job-id>:<measurement-id>:<index>`. De POST draagt `expected_dispatch_mode=shadow`; de response wordt volledig gedecodeerd en fail-closed vergeleken op alle admissionvelden en de exacte volledige canonieke impact. Een retry van het commando gebruikt dezelfde transportkeys en convergent dus op dezelfde repeats. Als workflow-concurrency maar één non-terminal holder toelaat, kan een latere repeat fail-closed weigeren zolang een eerdere repeat actief is; voer die dan eerst uit of wacht op terminal completion en voer daarna hetzelfde commando opnieuw uit zodat de stabiele keys convergent verdergaan. Response truncation, control-plane mismatch, ontbrekende/invalid source evidence, admissionrejection of een gewijzigde impactresponse zijn terminal failures in het machine-readable JSON-rapport. Het commando voert de workloads niet zelf uit en wacht niet op completion: runners blijven de enige execution path en telemetry/parity-projectie blijft de enige measurement evidence. Controlled repeats zijn shadow-measurement admissions, geen production-cutover permissie en geen bewijs dat GitHub/incumbent parity al compleet is.

De projector ondersteunt exacte `push` inputs en exacte merge-semantics `pull_request` inputs. Voor `pull_request` is de parity-ref `refs/pull/<n>/merge` en de `head_sha` de immutable merge-commit waarvan admission de parent-binding `[base SHA, candidate head SHA]` authentiek heeft geverifieerd; workflowblob, classificatie, materialisatie en runtimefreshness gebruiken diezelfde merge-commit/ref. Legacy of anderszins candidate-head records met niet-matching freshness blijven bewust fail-closed `pull_request_merge_semantics_unproven`, omdat projectie daarvan als gelijke parity-input een stille benadering zou zijn. De projector ondersteunt ook exacte `merge_group` inputs: parity-ref en freshness zijn dan dezelfde volledige `refs/heads/gh-readonly-queue/<base>/pr-<number>-<40-hex>` queue-ref en `head_sha` is de immutable queue-commit waarvan admission de payload-parentbinding authentiek heeft geverifieerd; niet-matching freshness blijft fail-closed `merge_group_semantics_unproven`.

Voorbeeld:

```sh
chef-bridge project-parity-evidence \
  --control-url <control-url> \
  --telemetry-url <telemetry-url> \
  --cohort <measurement-cohort.json> \
  --output orchestrator.jsonl \
  --stability-min-runs 2 \
  --window-start 2026-01-01T00:00:00Z \
  --window-end 2026-01-02T00:00:00Z
```

## Vergelijking

- Een ontbrekende incumbent- of orchestratorrecord is `uncomparable` en maakt het rapport `no-go`.
- Orchestrator-input zonder `outcome_class` is een inputfout. `passed` vereist `success`; `timed_out` vereist `timed_out`; `failed`, `infra_error` en `missing_evidence` vereisen `failure` of `timed_out`; `skipped`, `cancelled` en `superseded` vereisen `cancelled`. Inconsistente classificatie wordt dus nooit als groen bewijs gelezen.
- Orchestrator `success` terwijl incumbent niet `success` is, is `false_green`.
- Een record met `stability=unknown` is `uncomparable`; zonder classificatiebewijs mag een enkele run geen parity claim dragen.
- Flaky inputs zijn eveneens `uncomparable` in deze per-run comparator en worden apart geclassificeerd als `flaky_incumbent`, `flaky_orchestrator` of `flaky_both`. Ze tellen nooit als parity match.
- Anderszins verschillende outcomes zijn `outcome_mismatch` wanneer beide kanten `stable` geclassificeerd zijn.
- Een ontbrekende of afwijkende artifacthash is een parity failure. Extra artifacts tellen ook als mismatch omdat ze de vergelijking veranderen.
- `artifact_mode` moet aan beide kanten exact gelijk zijn; een verschil is `artifact_mode_mismatch` en maakt de vergelijking `uncomparable`, omdat lege artifactevidence dan niet dezelfde betekenis heeft. `logs-only` is alleen geldig met een lege `artifact_hashes` en volgt dezelfde enum als de workloadcatalogus; een artifactproducerende job mag die mode nooit claimen.
- Een lege `artifact_hashes` aan beide kanten is alleen vergelijkbaar wanneer incumbent én orchestrator expliciet `artifact_mode=logs-only` hebben. Zonder die expliciete logs-only evidence blijft het `artifact_evidence_missing` en `uncomparable`; twee ongemotiveerde lege artifact-maps zijn geen bewijs van parity.
- Een afwijkende `cache_state` (`hit`/`miss`/`disabled`) tussen incumbent en orchestrator is `cache_state_mismatch` en telt als parity failure.
- Een incomplete orchestratorlog is een parity failure. Een incomplete incumbentlog maakt de vergelijking `uncomparable`.
- Duration en cost worden numeriek vergeleken. De toegestane stijging is geen hardcode: de caller geeft `--max-duration-increase-percent` en `--max-cost-increase-percent` expliciet mee.
- Het rapport gebruikt schemaversie `1.4` en bevat de gebruikte regressiegrenzen, de exacte orchestrator-release en het cost-model per vergelijking plus tellers voor false green, flaky-classificaties en ongeclassificeerde stability, zodat de go/no-go zelf reproduceerbaar is.
- Het rapport is alleen `go` als alle records vergelijkbaar zijn, geen issue hebben en `false_green=0` is.

## Fixturecorpus

`docs/ci03/shadow-cohort.json` legt de eerste cohort vast: `chefgroep-status` `.github/workflows/ci.yml` met GitHub workflow display name `ChefStatus CI` en vereiste gates `test-build` en `migration-postgres-18`. De manifestwaarden komen uit gedocumenteerd required-checkbewijs op source SHA `5142227aee6d37d1dcd349ecfa1684aff152b67f`; live branch protection is in deze evidence-laag bewust als `not-verified` gemarkeerd.

`docs/ci03/shadow-fixture/` bevat een deterministische synthetische corpus van 20 gate-vergelijkingen voor die cohort: tien gedeelde inputs worden voor beide vereiste gates vergeleken. De inputs beslaan `pull_request`, `push` naar main en `merge_group`, alle zeven injectieklassen en outcomes voor success, failure, timeout en cancellation. De head-SHA's en artifacthashes zijn deterministisch uit de event-ID's afgeleid, zodat de corpus byte-voor-byte reproduceerbaar blijft. De artifactnamen zijn harnessvoorbeelden en claimen niet dat de huidige workflow die artifacts al publiceert.

- `incumbent.jsonl` plus `orchestrator.jsonl` is de positieve harnessfixture: 20/20 vergelijkingen passen binnen de voorbeeldbudgetten.
- `orchestrator-negative.jsonl` is opzettelijk corrupt: hij bevat één false green, artifacthash-tampering, een cachemiss duration/cost-regressie, een incomplete log, een flaky-orchestratorclassificatie en een ongeclassificeerde stability. De comparator moet die fixture als `no-go` markeren. De positieve orchestratorfixture dekt `passed`, `failed`, `missing_evidence`, `infra_error`, `cancelled` en `superseded`; haar timeoutinjecties gebruiken bewust `infra_error` als legacy/infrastructuurclassificatie, terwijl exacte workload-timeouts in nieuwe orchestratorexecutie `timed_out` zijn; `skipped` heeft geen eigen injectieklassen in deze harness maar valt onder dezelfde nooit-groene cancelled-mapping.

De coverage-validator controleert fail-closed dat elke gedeelde input exact alle vereiste cohortgates dekt en dat incumbent/orchestrator identieke inputs bevatten:

```sh
go run ./tools/cmd/slo-tool check-ci03-shadow-coverage
```

Verwacht resultaat: `coverage=100%` met `live_branch_protection=not-verified`. Die tweede waarde is opzettelijk geen claim dat de actuele GitHub-branchbescherming al live is bewezen.

`configs/canary/chefgroep-status.json` is de shadow-only rolloutpolicy voor dezelfde cohort. De alignment-validator faalt fail-closed zodra die policy van repo, runnerlabels, workflow display name, exacte gate/jobset, shadowmode of de maximale 10 procent cohortslice afwijkt:

```sh
go run ./tools/cmd/slo-tool check-ci03-shadow-canary
```

Deze fixtures en policyvalidatie bewijzen alleen dat de comparator de vereiste foutklassen detecteert, dat de harnesscohort volledig gemapt is en dat de checked-in rolloutpolicy niet breder is dan de eerste shadowcohort. Ze zijn geen echte shadow-run, bewijzen geen workloadparity en geven geen go voor canary.

## Commando

```sh
chef-bridge parity-report \
  --incumbent docs/ci03/shadow-fixture/incumbent.jsonl \
  --orchestrator docs/ci03/shadow-fixture/orchestrator.jsonl \
  --max-duration-increase-percent 25 \
  --max-cost-increase-percent 25 \
  --orchestrator-release <exact-release-of-build-id>
```

De voorbeeldwaarde 25 is alleen een fixturebudget. De echte cohort kiest zijn eigen gemeten drempels expliciet in het O4/O5-evidencepakket. Het commando schrijft het machineleesbare rapport op stdout en gebruikt exitcode 1 bij `no-go`.
