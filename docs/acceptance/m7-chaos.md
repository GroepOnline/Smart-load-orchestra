# M7 technische E2E- en chaos-acceptatie

Deze matrix benoemt de technische acceptatiesuite voor de Smart Workload Orchestrator. Ze bewijst failure-invarianten van de echte `chef-server`- en `chef-runner`-processen tegen echte Valkey/JWKS-afhankelijkheden. Ze is geen productiecutover-, Wayfinder- of releaseclaim.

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
| Herhaalde representative CI-workload | `TestM7RepresentativeWorkloadRepeatsEndToEnd` | Drie opeenvolgende jobs doorlaufen Control → ILB → Node → Runner → completion → telemetry-logreadback zonder stale offers. |
| Endpoint fallback | `TestM4RuntimeProcessEvidence` | De runner probeert eerst een onbereikbaar endpoint en valt deterministisch terug op het gezonde control-endpoint. |
| Valkey restart tijdens lease window | `TestM7ValkeyRestartRecovery` | Lease-, fence- en execution-state blijven consistent over een echte Valkey-containerrestart. |
| Deterministische placement tie-break | `TestM7DeterministicPlacementTieBreak` | Bij gelijke ILB-input is de gekozen runner deterministisch en traceerbaar. |
| Runner crash tijdens execution | `TestM7RunnerCrashReconcilesLease` | Een SIGKILL tijdens execution leidt tot bounded failover naar `reconciling` met monotoon hogere fence-generatie. |
| Geen dubbele budgetsettlement | `TestM4ClusteredValkeyRunnerBudgetEvidence` | Completion op geclusterde Valkey levert één automatische settlement; een expliciete retry is idempotent en verdubbelt `spent` niet. |
| Netwerkpartitie runner/server | `TestM7PartitionSelfFencesWithinPolicyDeadline` | De runner stopt binnen de lease/self-fence-deadline en kan na partitionering niet als zombie terminally completen. |
| Offline log-loss bound | `TestM7OfflineLogLossIsBounded` | Offline buffering is expliciet begrensd; overflow wordt zichtbaar en niet stilletjes als volledige log gepresenteerd. |
| Duplicate retries | `TestM7DuplicateRetriesConverge` | Idempotente mutation-replays en duplicate completion retries convergeren naar dezelfde outcome zonder dubbele mutatie. |

## Salvagebeoordeling

`wip/migrated-m7-e2e-chaos` (`9f761bd`) bevat circa 6.786 regels `tests/e2e`- en `tests/chaos`-harness. Die harness is niet blind gemerged: de tagged suites waren nooit op exacte head groen bewezen en dragen een eigen container/auth-orchestratie die overlapt met de inmiddels canonieke `tests/integration`-harness. Voor deze acceptatie is daarom geen losse salvage-copy overgenomen. De bestaande runtime-harness is wel volgens dezelfde chaosinvarianten uitgebreid: echte processen, echte Valkey/JWKS, TCP-proxy-partitionering, SIGKILL, restart en exacte policydeadlines.

## Niet geclaimd

* Productieplaatsing, hostmutatie, DNS, secrets of Cloudflare.
* Volledige 1GR-122-/Wayfinder-acceptatie.
* Cutover-ready CD.
* Loadacceptatie buiten de benoemde herhaalde representative workload.
