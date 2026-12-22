#!/usr/bin/env bash
# Fail-closed repository hygiene gate for GroepOnline/Smart-load-orchestra.
# Enforces:
#   1. No tracked file exceeds 350 KiB (358400 bytes), except explicit allowlist.
#   2. No tracked 0-byte files.
#   3. No tracked files inside forbidden scratch directories
#      (.design-review/, .localtest/, .verify-evidence/, node_modules/).
#   4. No CRLF line endings or UTF-8 BOM on tracked text files.
set -euo pipefail

repo_root="$(git rev-parse --show-toplevel)"
cd "$repo_root" || exit 1

max_bytes=358400
failures=0

is_size_allowlisted() {
  case "$1" in
    # oapi-codegen generated server stub (marked linguist-generated=true in .gitattributes)
    internal/httpapi/control/server.gen.go) return 0 ;;
    *) return 1 ;;
  esac
}

is_forbidden_path() {
  case "$1" in
    .design-review/*|*/.design-review/*|.localtest/*|*/.localtest/*|.verify-evidence/*|*/.verify-evidence/*|node_modules/*|*/node_modules/*)
      return 0
      ;;
    *)
      return 1
      ;;
  esac
}

is_text_file() {
  LC_ALL=C grep -Iq '' "$1" 2>/dev/null
}

while IFS= read -r -d '' f; do
  [ -L "$f" ] && continue
  [ -f "$f" ] || continue

  if is_forbidden_path "$f"; then
    echo "FAIL: forbidden scratch/vendor path tracked in git: $f" >&2
    failures=1
  fi

  size="$(wc -c < "$f" | tr -d '[:space:]')"
  if [ "$size" -eq 0 ]; then
    echo "FAIL: 0-byte tracked file: $f" >&2
    failures=1
    continue
  fi
  if [ "$size" -gt "$max_bytes" ] && ! is_size_allowlisted "$f"; then
    echo "FAIL: $f is $size bytes, exceeds 350 KiB ($max_bytes bytes) limit" >&2
    failures=1
  fi

  if is_text_file "$f"; then
    bom="$(head -c 3 "$f" | od -An -tx1 | tr -d '[:space:]')"
    if [ "$bom" = "efbbbf" ]; then
      echo "FAIL: UTF-8 BOM detected in tracked text file: $f" >&2
      failures=1
    fi
    if LC_ALL=C grep -q $'\r$' "$f"; then
      echo "FAIL: CRLF line ending detected in tracked text file: $f" >&2
      failures=1
    fi
  fi
done < <(git ls-files -z)

if [ "$failures" -ne 0 ]; then
  echo "BLOCKED: repository hygiene check failed." >&2
  exit 1
fi

echo "OK: repo hygiene passed (<= 350 KiB, no 0-byte files, no scratch dirs, no CRLF/BOM)"
