#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.." || exit 1
values=()
for _ in 1 2 3 4 5; do
  value=$(go test ./internal/ilb -run '^$' -bench '^BenchmarkSchedule128$' -benchtime=100ms -count=1 | awk '/^BenchmarkSchedule128-/ {print $3}')
  values+=("$value")
done
printf '%s\n' "${values[@]}" | sort -n | awk 'NR==3'
