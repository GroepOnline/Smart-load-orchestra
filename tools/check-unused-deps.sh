#!/usr/bin/env bash
# Unused-dependency gate: `go mod tidy -diff` must be a no-op so unused or
# drifted requirements never linger in go.mod/go.sum. The check is read-only:
# -diff prints the would-be changes and exits non-zero without mutating the
# working tree.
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
echo "FAIL: 'go mod tidy -diff' exited $rc; run 'go mod tidy' and commit the result" >&2
exit 1
