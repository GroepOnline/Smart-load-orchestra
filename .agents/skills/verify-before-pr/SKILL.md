---
name: verify-before-pr
description: Run the M0 release build and five verification gates on the exact candidate.
---

Run `make build` and `VERIFY_PROFILE=m0 make verify` from a clean checkout. Require all five phases and the two native CI jobs for the stable `verify` check. Attach the exact SHA, CI links, and acceptances to the owning issues after review. Never skip a failing gate; escalate with the actual output.
