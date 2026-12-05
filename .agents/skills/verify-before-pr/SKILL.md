---
name: verify-before-pr
description: Run the release build and active-milestone verification gates on the exact candidate.
---

Run `make build` and `VERIFY_PROFILE=<actief-profiel> make verify` from a clean checkout. Lees `<actief-profiel>` altijd uit `VERIFY_PROFILE ?=` in `GNUmakefile`; hardcode nooit een mijlpaal (`m0`, `m3`, `m4`) in deze instructie, want het actieve cumulatieve profiel verandert alleen samen met nieuwe evidence. Require all five phases and the two native CI jobs for the stable `verify` check. Attach the exact SHA, CI links, and acceptances to the owning issues after review. Never skip a failing gate; escalate with the actual output.
