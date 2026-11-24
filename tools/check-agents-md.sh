#!/usr/bin/env bash
# Enforces the AGENTS.md contract from AGENTS.md §1/§5:
#   - file exists and stays <= 12 KiB (12288 bytes, per `wc -c`)
#   - all six required section headings (## 1. .. ## 6.) are present
#   - key invariants are referenced: `make verify`, `CGO_ENABLED=0`, `P-1GR-36`
#
# Usage: check-agents-md.sh [path-to-agents-md]   (default: AGENTS.md)
set -euo pipefail

file="${1:-AGENTS.md}"
max_bytes=12288

if [[ ! -f "$file" ]]; then
  echo "FAIL: $file does not exist" >&2
  exit 1
fi

size=$(( $(wc -c < "$file") ))
if (( size > max_bytes )); then
  echo "FAIL: $file is $size bytes, exceeds the 12 KiB limit ($max_bytes bytes)" >&2
  exit 1
fi

missing=0
for n in 1 2 3 4 5 6; do
  if ! grep -qE -- "^## ${n}\. " "$file"; then
    echo "FAIL: $file is missing required section heading: ## ${n}." >&2
    missing=1
  fi
done

invariants=(
  'make verify'
  'CGO_ENABLED=0'
  'P-1GR-36'
)

for needle in "${invariants[@]}"; do
  if ! grep -qF -- "$needle" "$file"; then
    echo "FAIL: $file is missing required invariant: $needle" >&2
    missing=1
  fi
done
(( missing == 0 )) || exit 1

echo "OK: $file ($size bytes <= $max_bytes; sections 1-6 and invariants present)"
