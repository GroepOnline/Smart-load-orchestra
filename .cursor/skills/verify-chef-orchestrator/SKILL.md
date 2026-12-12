---
name: verify-chef-orchestrator
description: Smoke-test Smart-load-orchestra binaries and verify control, node and telemetry changes against the active repository gates.
---

# Verify Smart-load-orchestra

Start in the repository root. Read AGENTS.md and [.agents/skills/verify-before-pr/SKILL.md](../../../.agents/skills/verify-before-pr/SKILL.md). Resolve Go from go.mod, the default verification profile from GNUmakefile and the required CI jobs from .github/workflows/verify.yml.

## Run a local smoke test

```bash
VERIFY_EVIDENCE_DIR="$(mktemp -d)" bash .cursor/skills/verify-chef-orchestrator/scripts/verify-smoke.sh
```

The script builds four binaries in a temporary directory, checks build metadata, exercises argument parsing without opening a listener, lints the OpenAPI contracts and runs race tests and structural checks. It logs commands and exit codes to smoke-proof.log. Only use VERIFY_SMOKE_UNIT=0, VERIFY_SMOKE_VACUUM=0 or VERIFY_SMOKE_HYGIENE=0 for targeted diagnosis. Record any skipped checks.

Use the [verification map](features/README.md) to select additional probes. Keep credentials and production endpoints out of local probes.

## Verify the candidate

Run `make build && make verify` on a clean commit with Docker available and VERIFY_PROFILE unset. Record the commit, tree, profile, exit codes and final git status. A smoke run alone cannot prove integration, release readiness or cross-architecture parity.
