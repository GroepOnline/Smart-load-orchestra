#!/usr/bin/env bash
set -euo pipefail

skill_file="${1:-.agents/skills/verify-before-pr/SKILL.md}"
if grep -Eq 'VERIFY_PROFILE=m[0-9]+ make verify' "$skill_file"; then
  echo "verify-before-pr hardcodes a milestone profile; derive VERIFY_PROFILE from GNUmakefile" >&2
  exit 1
fi
if ! grep -Fq 'VERIFY_PROFILE ?=' "$skill_file" || ! grep -Fq 'GNUmakefile' "$skill_file"; then
  echo "verify-before-pr must point agents at VERIFY_PROFILE ?= in GNUmakefile" >&2
  exit 1
fi
