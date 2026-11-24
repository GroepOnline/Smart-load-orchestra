#!/usr/bin/env bash
# Fails when any tracked file exceeds a byte threshold (default 512 KiB).
# Keeps big blobs out of the repo so clones stay fast and generated/binary
# artifacts land in releases or object storage instead of git.
#
# Usage: check-large-files.sh [--max-bytes N] [file ...]
#   --max-bytes N   threshold in bytes (default: 524288 = 512 KiB)
#   [file ...]      explicit paths to check (default: `git ls-files`)
#
# Allowlist: intentionally EMPTY. If a tracked file ever legitimately needs to
# exceed the limit (e.g. a generated lockfile like go.sum), add it to the
# is_allowlisted() case below with a justification comment.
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
