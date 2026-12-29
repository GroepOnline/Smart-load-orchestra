#!/usr/bin/env bash
# Fails when any tracked file exceeds a byte threshold (default 512 KiB).
# Keeps big blobs out of the repo so clones stay fast and generated/binary
# artifacts land in releases or object storage instead of git.
#
# Usage: check-large-files.sh [--max-bytes N] [file ...]
#   --max-bytes N   threshold in bytes (default: 524288 = 512 KiB)
#   [file ...]      explicit paths to check (default: `git ls-files`)
#
# Allowlist: strictly limited to oapi-codegen generated server stubs and SDK
# clients (`internal/httpapi/*/server.gen.go` and `pkg/sdk/*/client.gen.go`,
# generated from `api/openapi/*-v1.yaml` and marked `linguist-generated=true`
# in `.gitattributes`). All hand-written files remain strictly subject to the
# 524,288-byte limit; any future entry in `is_allowlisted()` requires a
# justification comment.
set -euo pipefail

max_bytes=524288
files=()

while (( $# )); do
  case "$1" in
    --max-bytes)
      (( $# >= 2 )) || { echo "FAIL: --max-bytes requires a value" >&2; exit 2; }
      max_bytes="$2"
      shift 2
      ;;
    --max-bytes=*)
      max_bytes="${1#*=}"
      shift
      ;;
    --)
      shift
      while (( $# )); do files+=("$1"); shift; done
      ;;
    -*)
      echo "FAIL: unknown flag: $1" >&2
      exit 2
      ;;
    *)
      files+=("$1")
      shift
      ;;
  esac
done

if [[ ! "$max_bytes" =~ ^[0-9]+$ ]]; then
  echo "FAIL: --max-bytes must be a non-negative integer: $max_bytes" >&2
  exit 2
fi
max_bytes=$((10#$max_bytes))

if (( ${#files[@]} == 0 )); then
  while IFS= read -r -d '' f; do
    files+=("$f")
  done < <(git ls-files -z)
fi

is_allowlisted() {
  # oapi-codegen generated server stubs and SDK clients from api/openapi/*-v1.yaml
  # (marked linguist-generated=true in .gitattributes; regenerated via go generate).
  # Single package-segment match mirrors .pre-commit-config.yaml exclude regex.
  if [[ "$1" =~ ^(internal/httpapi/[^/]+/server|pkg/sdk/[^/]+/client)\.gen\.go$ ]]; then
    return 0
  fi
  case "$1" in
    # go.sum) return 0 ;;  # generated lockfile — uncomment only if it ever exceeds the limit
    *) return 1 ;;
  esac
}

failed=0
for f in ${files[@]+"${files[@]}"}; do
  [[ -L "$f" || ! -f "$f" ]] && continue
  is_allowlisted "${f#./}" && continue
  size=$(( $(wc -c < "$f") ))
  if (( size > max_bytes )); then
    echo "FAIL: $f is $size bytes, exceeds the limit ($max_bytes bytes)" >&2
    failed=1
  fi
done
(( failed == 0 )) || exit 1

echo "OK: no files exceed $max_bytes bytes"
