# CI-03 O3 — outcome- en statemapping

Schemaversie: `1.0` additive delta op Job, Attempt en Event. Er is geen nieuwe canonieke entity toegevoegd.

## Canonieke outcomeclass

`outcome_class` wordt bij nieuwe terminalcompletions altijd vastgelegd en blijft optioneel in het schema voor backwards-compatible legacy-inventaris. Clients mogen het veld weglaten; de node-runtime leidt dan deterministisch `passed` bij exitcode `0` en anders `failed` af. De class verfijnt de terminale `Attempt.state`; hij vervangt die state nooit.

| outcome_class | terminale Attempt.state | betekenis |
| --- | --- | --- |
| `passed` | `succeeded` | bewijs is aanwezig en de uitvoering is geslaagd |
| `failed` | `failed` | workload of commando faalde |
| `skipped` | `cancelled` | werk werd bewust niet uitgevoerd; nooit groen |
| `cancelled` | `cancelled` | extern geannuleerd; nooit groen |
| `superseded` | `cancelled` | vervangen door nieuwere input; nooit groen |
| `infra_error` | `failed` | runner, lease, netwerk of platform faalde |
| `missing_evidence` | `failed` | afwezigheid van bewijs is fail-closed |

Het atomic completion-script weigert onbekende classes en class/state-combinaties die success kunnen vervalsen. `passed` vereist exitcode `0`; elke niet-passed class mag nooit op `succeeded` landen.

## Reconciliatie in plaats van blinde retry

Een verlopen claimed- of running-lease gaat niet terug naar `queued`. De lease-reaper zet zo'n attempt naar `reconciling` met een verse fence; reconciling attempts kunnen niet opnieuw geclaimd worden. Daarmee is een retry na mogelijke side effects alleen mogelijk na expliciete reconciliatie.

Terminalcompletion schrijft eerst atomisch de pool-projectie en settlement-intent. Dat geldt ook voor een verlopen accept-lease: die eindigt volgens de canonieke FSM als `cancelled`/`cancelled` met `measured_usage=0`, omdat er geen runner-side-effect heeft plaatsgevonden maar de budgetreservering wel fail-closed moet worden afgerekend. De settlement-worker reconcilieert daarna de canonieke Attempt- en Job-entities en publiceert een deterministisch `attempt.completed` Event in de event-store én outbox. Crashvensters herstellen via dezelfde settlement-intent: canonical writes zijn idempotent, event IDs zijn deterministisch en budgetsettlement wordt pas geackt als reconciliatie plus settlement geslaagd zijn.

Als canonieke terminal-evidence al bestaat en exact overeenkomt, is retry een no-op. Als hij conflicteert, overschrijft de worker niets; de intent blijft fail-closed open voor operatorreconciliatie. Legacy/testattempts zonder canonieke entities worden niet verzonnen, maar hun completion-event wordt wel gepubliceerd.

## Stale-commit admission voor deployment-achtige dispatch

De control plane handhaaft dezelfde grens voor echte `cd` jobs: zonder `impact`, zonder `current_head_sha` of bij `head_sha != current_head_sha` wordt admission fail-closed geweigerd. `current_head_sha` is freshness-evidence en verandert de O2 impactidentity niet.

De bridge accepteert `head_sha` en `current_head_sha` via payload of flags. In `canary`- en `live`-modus is dispatch alleen toegestaan als beide aanwezig en gelijk zijn. Afwijking geeft `stale_commit`; ontbrekende metadata geeft `head_metadata_missing`; in beide gevallen is er geen dispatch. `shadow` vereist deze metadata niet omdat shadow geen authoritative deployment-side-effect heeft; de ephemeral shadow-executie zelf gebruikt wel echte capaciteit zodat O4 die kan meten.

Canaryselectie is naast repository en runnerlabels ook workflow/job-scoped. De genormaliseerde webhookinput gebruikt `workflow`/`job` of GitHub `workflow_job.workflow_name`/`workflow_job.name`; workflow- en jobnamen matchen exact omdat de webhook geen canonical workflow path of YAML job key bevat. Als een selector die scope vereist maar de input die identity niet bevat, is de uitslag `job_identity_missing` en is er geen dispatch. Daarmee kan een gedeeld runnerlabel zoals `chefgroep-ci-oci` niet per ongeluk een sibling job op dezelfde lane selecteren.

De bridge voert zelf geen GitHub-write uit en leest geen secrets uit payloads. De dry-run body voert de freshness- en jobidentity-evidence mee zodat de control plane dezelfde admissionbeslissing kan auditen. De brug is daarmee een vroege UX/operator-fail-closed laag; de control-plane admission hierboven is de autoritatieve grens.

`dispatch-admission` is expliciet géén dry-run: dat commando vertaalt alleen een `workflow_job`-delivery met action `queued` naar één canonieke `POST /v1/control/jobs`. De admissionkey is stabiel over `repo + run_id + workflow_job.id + run_attempt`, zodat webhookredelivery geen tweede job maakt en opnieuw proberen na een netwerk- of procescrash dezelfde idempotente admission herhaalt. Zonder action, zonder stabiele runidentity of bij conflicterende action/status faalt de brug zonder POST. `in_progress`/`completed` deliveries zijn normale lifecycle-events en worden zonder admission overgeslagen. Een 2xx zonder canonieke jobid is `admission_response_invalid`: de admission kan al gecommit zijn, dus rapporteert de brug dat fail-closed in plaats van bewijsloos succes te claimen.

De canonieke pool/source/profile/tenant/trust/handoff/budgetvorm is Class-C data in het selectorbeleid; `budget_id` is optioneel maar wordt, aanwezig, canoniek gevalideerd en meegegeven zodat admissionbudgetten echt gelden. Een geselecteerde cohort zonder die mapping faalt closed als `admission_mapping_missing`; in `shadow` accepteert de brug bovendien alleen `jit_ephemeral` omdat de control plane niet-ephemeral handoffmodes daar bewust niet plaatst. `cd` is hier bewust uitgesloten omdat die handoff canonical impact/freshness-evidence vereist die een workflow_job-webhook niet bevat. De ingecheckte ChefStatus-selectie blijft daarom een routingpolicy totdat een deploymentomgeving haar eigen entity-binding levert; dat is geen impliciete productie- of cutoverconfiguratie.

`serve-webhook` is de netwerkingressvorm van exact dezelfde admissionbeslissing als `dispatch-admission`. Een request wordt eerst op de rauwe body met `X-Hub-Signature-256` geverifieerd; pas daarna wordt JSON genormaliseerd. De delivery-id komt uitsluitend uit `X-GitHub-Delivery` en niet uit payloadvelden. Ontbrekende of foutieve authenticatie, ontbrekende delivery-id, malformed `workflow_job` payloads en conflicterende runidentity geven niet-2xx zonder control-plane POST. Niet-`workflow_job` events en niet-queued lifecycle-events geven een expliciete skip. Upstream rejection, transport failure en malformed success responses geven `502`, terwijl policy/configmismatch (`admission_mapping_missing` of `shadow_handoff_blocked`) `500` geeft; de ingress kopieert upstream response bodies niet naar de webhookcaller. Redelivery wordt niet door procesgeheugen onderdrukt: een retry mag dezelfde canonieke POST herhalen omdat de stabiele admissionkey de autoritatieve idempotentiegrens is. Het selectorbeleid wordt per delivery opnieuw fail-closed gevalideerd zodat rollback niet afhankelijk is van procesgeheugen; een kapotte of tijdelijk gedeeltelijke policywrite blokkeert admission. Dit is de ingresscomponent, nog geen bewijs van een gedeployede GitHub-subscription-, TLS- of runnerketen.

Voor private/internal repositories in de GitHub-billingstop is `workflow_job` bewust niet de enige admissionbron. Schema `1.3` kan een selector een expliciete `direct_trigger` binding geven voor gesigneerde `push`-events en same-repository `pull_request`-acties `opened`, `reopened` en `synchronize`. Dit pad is alleen voor `artifact_cache_free_local` evidence: een `push` moet `after` plus `head_commit.tree_id` bevatten, en bij `pull_request` resolveert de brug de exacte tree van de immutable head SHA via de expliciet geconfigureerde GitHub API. Fork-head payloads, ontbrekende delivery-id, ontbrekende of malformed head/tree provenance en ontbrekende resolverconfiguratie falen closed zonder control-plane POST. De selector declareert workflow path, YAML job id, portable command, platform, lockfile-digest, dependency closure en scanfreshness als Class-C data; de brug claimt in deze slice geen volledige workflowgraphextractie uit de repository. Canonieke jobs uit dit pad dragen `Job.impact` met exacte repo/head/tree/command/platform provenance en `unknown_changes=true` als conservatief anti-reuse-signaal. `workflow_job` blijft de compat/parity-ingang voor public of post-billing GitHub Actions. Ook dit pad is nog geen live-runnerbewijs: runnercommandderivatie, repo-materialisatie, artifact/cache-ondersteuning en echte paritycompletion blijven aparte downstreamgates.

Lokale evidencepublicatie volgt het eerlijke `local/devin-review`-patroon: agent- of reviewoutput blijft COMMENT-only en lokale CI-evidence gebruikt een expliciet genamespaceerde commit-status zoals `local/smart-ci`, nooit de contextnaam van een GitHub Actions required check en nooit een success vóór exacte uitvoering. De directe admission in deze slice publiceert zelf géén commit-status: pas een terminale lokale attempt mag publiceren, en alleen met exacte head/tree, host/pool, executor-digest, command/profile, exit/outcome en een link naar logs/receipt. Branch protection wordt niet verzwakt; deze status is aanvullend bewijs en geen vervanging van required checks.
