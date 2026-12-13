# M7 technische E2E- en chaos-acceptatie

Deze matrix benoemt de technische acceptatiesuite voor de Smart Workload Orchestrator. De meeste scenario's bewijzen failure-invarianten van de echte `chef-server`- en `chef-runner`-processen tegen echte Valkey/JWKS-afhankelijkheden (integration-tagged tests met testcontainers en echte proces-exec). Eén scenario is daarop een uitzondering: `TestM7UnavailableReceiverChaos` draait als in-process httptest met een virtuele klok; de variant met een echte 60-seconden-outage is opt-in via `CHEF_M7_REAL_OUTAGE=1` en maakt geen deel uit van de CI-bewijzen. Ze is geen productiecutover-, Wayfinder- of releaseclaim en claimt geen volledige 1GR-122-acceptatie.

## Reproductie

Draai op de exacte kandidaat-head:

```sh
go test -race -count=1 ./...
go test -race -tags=integration ./tests/integration/...
```

De relevante scenario's gebruiken geen random seed. Hun timing- en failoverconfiguratie staat inline in de test als `CHEF_*`-serverconfiguratie en als expliciete runnerflags. Deadlines zijn bewust ruimer dan de policy-invariant zodat de assertions de lease/fence-semantiek testen in plaats van scheduler-trivia. Exact-head CI-artifacten en Linear-shardbewijs zijn de bewijsdragers voor een specifieke kandidaat; dit bestand definieert de suite en de betekenis van groen.

## Scenariomatrix

| Scenario | Primaire test | Bewezen eigenschap |
| --- | --- | --- |
| Herhaalde representative CI-workload | `TestM7RepresentativeWorkloadRepeatsEndToEnd` | Drie opeenvolgende jobs doorlaufen Control → ILB → Node → Runner → completion → telemetry-logreadback. |
| Endpoint fallback | `TestM4RuntimeProcessEvidence` | De runner probeert eerst een onbereikbaar endpoint en valt deterministisch terug op het gezonde control-endpoint. |
| Valkey replica takeover na primaire kill | `TestM7ValkeyReplicaTakeover` | Eén WAITAOF-bevestigde write overleeft de echte clusterfailover; de exacte replica die de AOF-write bevestigde wordt eigenaar en accepteert nieuwe writes. |
| Valkey restart tijdens lease window | `TestM7ValkeyRestartRecovery` | Lease-, fence- en execution-state blijven consistent over een echte Valkey-containerrestart. |
| Script-cache-verlies tijdens lease | `TestM7ClusterScriptFlushAndZombieFence` | `SCRIPT FLUSH` op alle primaries laadt scripts fail-closed opnieuw; een gereapte zombie-lease krijgt een hogere fencegeneratie en kan niet meer vernieuwen, loggen of completen. |
| Webhook 503-outage en DLQ replay (in-process, virtuele klok) | `TestM7UnavailableReceiverChaos` | In-process httptest met virtuele klok (geen echte Valkey/processen): een gesimuleerde minuut retryable receiver-outage levert één DLQ-entry met frisse signatures; replay herstelt zonder duplicaat en een erkende delivery verdwijnt uit de DLQ. De variant met een echte 60 s-outage is opt-in via `CHEF_M7_REAL_OUTAGE=1` en valt buiten de CI-bewijzen. |
| Deterministische placement tie-break | `TestM7DeterministicPlacementTieBreak` | Bij gelijke ILB-input is de gekozen runner deterministisch en traceerbaar. |
| Runner crash tijdens execution | `TestM7RunnerCrashReconcilesLease` | Een SIGKILL tijdens execution leidt tot bounded failover naar `reconciling` met monotoon hogere fence-generatie. |
| Geen dubbele budgetsettlement | `TestM4ClusteredWorkflowConcurrencyMigrationAndRunnerBudgetEvidence` | Completion op geclusterde Valkey levert één automatische settlement; een expliciete retry is idempotent en verdubbelt `spent` niet. |
| Netwerkpartitie runner/server | `TestM7PartitionSelfFencesWithinPolicyDeadline` | De runner stopt binnen de lease/self-fence-deadline en kan na partitionering niet als zombie terminally completen. |
| Offline log-loss bound | `TestM7OfflineLogLossIsBounded` | Offline buffering is expliciet begrensd; overflow wordt zichtbaar en niet stilletjes als volledige log gepresenteerd. |
| Duplicate retries | `TestM7DuplicateRetriesConverge` | Idempotente mutation-replays en duplicate completion retries convergeren naar dezelfde outcome zonder dubbele mutatie. |

## Salvagebeoordeling

`wip/migrated-m7-e2e-chaos` (`9f761bd`) bevat circa 6.786 regels `tests/e2e`- en `tests/chaos`-harness. Die harness is niet blind gemerged: de tagged suites waren nooit op exacte head groen bewezen en dragen een eigen container/auth-orchestratie die overlapt met de inmiddels canonieke `tests/integration`-harness. De bestaande runtime-harness is wel volgens dezelfde chaosinvarianten uitgebreid: echte processen, echte Valkey/JWKS, TCP-proxy-partitionering, SIGKILL, restart en exacte policydeadlines (met uitzondering van het in-process webhook/DLQ-scenario hierboven).

De parallelle open M7-salvage in PR #115 is wel selectief overgenomen omdat die drie ontbrekende invarianten direct bewijst: replica-takeover na primaire kill, script-cache-verlies met zombie-fencing en 503/DLQ-recovery. De failoverfixture is hier aangescherpt van `WAIT` naar `WAITAOF` met `appendonly yes` en `appendfsync always`, zodat de write vóór de kill aantoonbaar op de lokale én replica-AOF staat. De overlappende runner-prebuild- en lintlock-fixes uit die PR zijn niet dubbel overgenomen; die waren al als eigen root-cause fixes in deze stack aanwezig.

## Niet geclaimd

* Productieplaatsing, hostmutatie, DNS, secrets of Cloudflare.
* Volledige 1GR-122-/Wayfinder-acceptatie.
* Cutover-ready CD.
* Loadacceptatie buiten de benoemde herhaalde representative workload.
