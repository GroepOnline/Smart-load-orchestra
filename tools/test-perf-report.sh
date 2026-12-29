#!/usr/bin/env bash
# Benchmark performance report: runs repository Go benchmarks (without -race)
# via the pure Go slo-tool bench-report command and outputs ns/op, B/op, and
# allocs/op across all matching packages.
#
# Usage: test-perf-report.sh [--bench REGEX] [--benchtime DUR] [packages ...]
set -euo pipefail

exec go run ./tools/cmd/slo-tool bench-report "$@"
