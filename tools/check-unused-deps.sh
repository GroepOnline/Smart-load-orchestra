#!/usr/bin/env bash
# Report proposed dependency changes without modifying go.mod or go.sum.
# Intentional future-milestone pins can produce a non-zero result; see
# docs/M0-VERIFICATION.md before acting on removals.
#
# Usage: check-unused-deps.sh
set -euo pipefail

rc=0
out="$(go mod tidy -diff 2>&1)" || rc=$?
if (( rc == 0 )); then
  echo "OK: go.mod/go.sum are tidy (no unused or drifted dependencies)"
  exit 0
fi

printf '%s\n' "$out" >&2
echo "FAIL: 'go mod tidy -diff' exited $rc. Review the output and preserve intentional milestone pins (docs/M0-VERIFICATION.md); do not apply the diff wholesale." >&2
exit 1
