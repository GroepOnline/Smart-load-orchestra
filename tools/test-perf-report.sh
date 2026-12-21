#!/usr/bin/env bash
# Test performance report: runs the full suite once under -race with JSON
# output, then prints a per-package timing table and the slowest tests.
# Exits non-zero when `go test` itself fails or any test/package reports a
# failure, so it doubles as the flaky-detection sweep's reporter.
#
# Usage: test-perf-report.sh [extra go test flags ...]
set -euo pipefail

tmp="$(mktemp)"
trap 'rm -f "$tmp"' EXIT

go_rc=0
CGO_ENABLED=1 go test -race -count=1 -json "$@" ./... >"$tmp" 2>&1 || go_rc=$?

report_rc=0
go run ./tools/cmd/slo-tool test-perf-report --events "$tmp" --go-test-rc "$go_rc" || report_rc=$?

if (( go_rc != 0 )); then
  echo "FAIL: go test exited $go_rc" >&2
  exit 1
fi
if (( report_rc != 0 )); then
  echo "FAIL: failing tests detected (see summary above)" >&2
  exit 1
fi
echo "OK: all tests passed"
