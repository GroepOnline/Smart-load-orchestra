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
TEST_EVENTS="$tmp" GO_TEST_RC="$go_rc" python3 <<'PY' || report_rc=$?
import json
import os
import sys

packages = {}
tests = {}

with open(os.environ["TEST_EVENTS"], encoding="utf-8", errors="replace") as fh:
    for line in fh:
        line = line.strip()
        if not line.startswith("{"):
            continue
        try:
            event = json.loads(line)
        except ValueError:
            continue
        action = event.get("Action")
        package = event.get("Package") or event.get("ImportPath")
        if not package:
            continue
        name = event.get("Test")
        elapsed = float(event.get("Elapsed") or 0.0)
        if name:
            t = tests.setdefault((package, name), {"total": 0.0, "runs": 0, "failed": False})
            if action in ("pass", "fail", "skip"):
                t["total"] += elapsed
                t["runs"] += 1
                if action == "fail":
                    t["failed"] = True
        else:
            p = packages.setdefault(package, {"total": 0.0, "failed": False})
            if action in ("pass", "fail", "build-fail"):
                p["total"] += elapsed
                if action in ("fail", "build-fail"):
                    p["failed"] = True

failed = any(t["failed"] for t in tests.values()) or any(
    p["failed"] for p in packages.values()
)

print("=== Per-package test summary ===")
print(f"{'package':<64} {'elapsed_s':>9} {'tests':>6}  status")
for name in sorted(packages):
    p = packages[name]
    ntests = sum(1 for pkg, _ in tests if pkg == name)
    status = "FAIL" if p["failed"] else "ok"
    print(f"{name:<64} {p['total']:>9.2f} {ntests:>6}  {status}")

print()
print("=== Slowest 10 tests ===")
print(f"{'test':<64} {'package':<60} {'elapsed_s':>9} {'runs':>5}  status")
ranked = sorted(tests.items(), key=lambda kv: kv[1]["total"], reverse=True)[:10]
for (pkg, name), t in ranked:
    status = "FAIL" if t["failed"] else "ok"
    print(f"{name:<64} {pkg:<60} {t['total']:>9.3f} {t['runs']:>5}  {status}")

if failed or int(os.environ["GO_TEST_RC"]):
    print("=== Go test diagnostics ===", file=sys.stderr)
    # Replay only on failure, in original order, without buffering the log
    # in memory. Keep plain stderr alongside structured Go output.
    with open(os.environ["TEST_EVENTS"], encoding="utf-8", errors="replace") as fh:
        for line in fh:
            try:
                event = json.loads(line)
            except ValueError:
                sys.stderr.write(line)
                continue
            if event.get("Action") in ("output", "build-output"):
                sys.stderr.write(event.get("Output", ""))
else:
    if not tests:
        print("warning: no test events captured", file=sys.stderr)

sys.exit(1 if failed else 0)
PY

if (( go_rc != 0 )); then
  echo "FAIL: go test exited $go_rc" >&2
  exit 1
fi
if (( report_rc != 0 )); then
  echo "FAIL: failing tests detected (see summary above)" >&2
  exit 1
fi
echo "OK: all tests passed"
