# Changelog — repo

<!-- format: learn-log v1 -->
## [2026-11-28] continual-learn leeft in .agents/ en weigert elk LEARNED.md dat het niet als learn-log v1 kan parsen
Why: de eerste add-learning of prune op een niet-gemigreerd bestand verving de inhoud door een lege skeleton; beide commando's weigeren nu en lint dekt de sectiestructuur
Evidence: scripts/tests: 39 tests, 14 falen op 0d5903d

