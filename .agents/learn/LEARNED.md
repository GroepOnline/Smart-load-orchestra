<!-- format: learn-log v1 -->
# LEARNED (repo) — Smart-load-orchestra

wrong thing → correct thing. Evidence mandatory.

## Active

- [2026-12-12] (high) workflow concurrency wrong; treat any existing pending occupant as queue occupancy too, because a cancel-in-progress replacement can be pending with no holder before reconciliation and a newer admission must never jump it; when replacing a conservative conflict-only guard with exact semantics, audit tests that encode the placeholder as an oracle instead of weakening the new behavior — source: session:578cb3e7d3fb4a1daa38f459f7c36618
- [2026-12-12] (high) Package coverage gates are aggregate evidence, not test-pass evidence: new recovery/key-validation branches need direct boundary tests, and go tool cover function output is the fastest way to find the few uncovered statements before rerunning the expensive canonical race profile; learn entries themselves must pass the 15-active lint cap before commit. — source: transcript:devin-578cb3e7d3fb4a1daa38f459f7c36618
- [2026-12-12] (high) Node OpenAPI embedded entity schemas must remain byte-equivalent to schemas/*.schema.json; even response-assembled optional fields such as cancel_requested cannot be removed from the JSON schema while the embedded OpenAPI model exposes them. — source: transcript:devin-578cb3e7d3fb4a1daa38f459f7c36618
- [2026-12-12] (high) Redis fake mirrors must copy Lua key indices key-by-key; broad mechanical replacement once moved renewal lifecycle writes from budget_actions into leases and masked reconciliation evidence until the mirror was corrected. — source: transcript:devin-578cb3e7d3fb4a1daa38f459f7c36618
- [2026-12-12] (high) Cross-plane cancellation obligations must stay independent from lifecycle/budget obligations because active cancellation can outlive both; only newly dirtied cancellation evidence may refresh a deferred score, and direct reaper budget release must never ack the lifecycle reconciliation obligation. — source: transcript:devin-578cb3e7d3fb4a1daa38f459f7c36618
- [2026-12-12] (high) Bij scripted multi-file documentatie- of Lua-edits nooit een write van een vorige bestandsvariabele hergebruiken, een lege write laten staan of een brede vervanging zonder unieke functie-anchor gebruiken: controleer direct wc/diff/targeted runtime na de scriptedit, want één foutieve trailing write kan een contractbestand legen en een first-match patch kan validatie in de verkeerde decoder plaatsen — source: transcript:https://app.devin.ai/sessions/578cb3e7d3fb4a1daa38f459f7c36618
- [2026-12-11] (high) When changing a pool Lua script input shape or terminal evidence, update both the redisstore fake mirror and the nodeapi copy in the same shard; otherwise service tests fail before mirrorComplete with ERR_BAD_INPUT even when direct store tests pass — source: transcript:https://app.devin.ai/sessions/578cb3e7d3fb4a1daa38f459f7c36618
- [2026-12-11] (high) When adding optional terminal evidence to completion replay, distinguish absent legacy replay from conflicting evidence: omission must be a non-mutating no-op or old clients can no longer replay new-runner completions, while conflicting non-empty/post-terminal evidence still fails closed — source: transcript:https://app.devin.ai/sessions/578cb3e7d3fb4a1daa38f459f7c36618
- [2026-12-11] (high) When making event provenance required fail-closed, update webhook, queue, discovery, unit fixtures and end-to-end signed payload builders in the same shard; otherwise integration admission fails before the new semantic path is exercised — source: transcript:https://app.devin.ai/sessions/578cb3e7d3fb4a1daa38f459f7c36618
- [2026-12-11] (high) An allowlist loop over YAML mapping entries accidentally accepts an empty mapping when zero entries are valid; when exactly one input is required assert the exact entry count before validating contents and add an empty-map regression fixture — source: transcript:https://app.devin.ai/sessions/578cb3e7d3fb4a1daa38f459f7c36618
- [2026-12-11] (high) When copying required slice evidence into canonical audit records, do not append onto a nil slice: an empty-but-required array becomes JSON null and fails downstream schema validation; copy onto a non-nil empty slice and test the empty-array case explicitly — source: transcript:https://app.devin.ai/sessions/578cb3e7d3fb4a1daa38f459f7c36618
- [2026-11-28] (high) een running-check die op pgrep/ps leunt faalt open waar procps ontbreekt (de DSH-container heeft geen van beide): lees /proc met python3 en laat een mislukte probe de export weigeren in plaats van doorgaan — source: PR#53 review 2026-11-28
- [2026-11-28] (high) datadog-official copy()-findings op Go-loops die []T naar []any converteren zijn false positives: copy(dst,src) vereist identieke elementtypes; expliciete loop is correct — dismiss met bewijs — source: devin-session:2026-11-28-slo-pr-tranche
- [2026-11-28] (high) sentry/datadog review-findings kunnen al gefixt zijn in latere commits op dezelfde PR-head: eerst tegen exacte head verifiëren, dan pas implementeren (3 van 5 findings op #48/#50 waren al verholpen) — source: devin-session:2026-11-28-slo-pr-tranche
- [2026-11-28] (high) squash-merge van onderste stack-PR maakt de volgende PR dirty: git rebase --onto origin/main origin/<merged-base-branch> <pr-branch> + force-with-lease — source: devin-session:2026-11-28-slo-pr-tranche

## History

<details><summary>superseded / pruned entries</summary>
- [2026-11-28] (medium) parallelle ChefGroep-lanes racen op dezelfde PR-branch: git ls-remote voor elke push; eigen duplicaat laten vallen als de andere lane voor is — source: devin-session:2026-11-28-slo-pr-tranche
- [2026-11-28] (medium) cyclop-gate max 15: een extra for+if in executeCreateJob (16) werd opgelost door de cancel-loop te extraheren naar cancelSupersededJobs; bij ordeningsfixes meteen complexiteit meerekenen — source: devin-session:2026-11-28-slo-pr-tranche

</details>
