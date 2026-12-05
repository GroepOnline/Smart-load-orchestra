# Lane smart-load-orchestra — besluitenlog

## Inventaris 2026-12-05
- Base main green (Milestone verification success @ 9add40f).
- Alle 4 PRs: 0 unresolved review threads (incl. outdated). CHANGES_REQUESTED reviews zijn van chefgroep-bot
  en dateren van vóór de huidige heads; heads bevatten al fix-commits ("close M4 review residual gaps" e.a.).
- PR 93 (1cc2bcd): verify-cluster + verify(arm64) FAIL op exacte head:
  TestM7OfflineLogLossIsBounded / TestM4OfflineRecoveryDrainsBufferedLogs.
- PR 95/96/101: alle vereiste checks SUCCESS op exacte head, threads opgelost.

## PR 93 root cause
Runner final flush+complete was single-shot. Tijdens een partitie opent de httpclient circuit breaker
(5 transportfouten, cooldown >=10s). Na herstel van de partitie faalde de eenmalige complete alsnog met
ErrCircuitOpen -> runner exit 1, logs nooit gedraind. Schendt het offline-contract.
Fix: flushAndComplete retry-loop in internal/runtime/runner.go — alleen transportfouten (geen HTTP-response,
incl. breaker-open) worden op heartbeat-interval opnieuw geprobeerd tot de lease-fence; statusresponses (ook 5xx)
blijven authoritatief conform het node-client contract. Completion wordt pas geprobeerd als de flush slaagde of
permanent faalde, zodat een terminale completion nooit retrybare logs achterlaat.
Regression test: TestAttemptRunnerTransientPartitionStillDrainsAndCompletes.
