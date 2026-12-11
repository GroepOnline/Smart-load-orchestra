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
