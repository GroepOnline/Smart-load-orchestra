#!/usr/bin/env bash
set -euo pipefail

skill_file="${1:-.agents/skills/verify-before-pr/SKILL.md}"
if grep -Eq 'VERIFY_PROFILE=m[0-9]+ make verify' "$skill_file"; then
  echo "verify-before-pr hardcodes a milestone profile; derive VERIFY_PROFILE from GNUmakefile" >&2
  exit 1
fi
if ! grep -Eq 'active (Smart-load-orchestra )?.*verification|active verification command|actief-profiel' "$skill_file"; then
  echo "verify-before-pr must resolve the active verification contract instead of freezing one milestone" >&2
  exit 1
fi

# Keep the Cursor recipes aligned with the same active profile.
if grep -REn 'VERIFY_PROFILE=m[0-9]+ make verify|chef-runner silent exit 0' .cursor/skills/verify-chef-orchestrator; then
  echo "Cursor verification recipes contain a stale profile or runner contract" >&2
  exit 1
fi
