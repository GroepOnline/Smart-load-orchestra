#!/usr/bin/env bash
# Benchmark performance report: runs Go benchmarks across all Orchestra planes
# without -race and prints a deterministic ns/op, B/op, and allocs/op summary.
#
# Usage: test-perf-report.sh [--filter REGEX] [--bench-time DURATION] [--planes LIST] [--json]
set -euo pipefail

exec go run ./tools/cmd/slo-tool bench-report "$@"
