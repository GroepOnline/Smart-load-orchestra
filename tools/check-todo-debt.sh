#!/usr/bin/env bash
# Tech-debt gate: every TODO/FIXME marker must reference a Linear issue so no
# debt lands untracked. Accepted form: TODO(1GR-123) or FIXME(1GR-123).
#
# Usage: check-todo-debt.sh [file ...]   (default: `git ls-files`)
#
# Excluded from the gate: .github/ (CI plumbing), this script itself (it
# contains the marker patterns), and the docs that define the convention
# (AGENTS.md, REVIEW.md).
set -euo pipefail

files=("$@")
if (( ${#files[@]} == 0 )); then
  files=()
  while IFS= read -r -d '' f; do
    files+=("$f")
  done < <(git ls-files -z)
fi

is_excluded() {
  case "$1" in
    .github/* | tools/check-todo-debt.sh | AGENTS.md | REVIEW.md) return 0 ;;
    *) return 1 ;;
  esac
}

reported=0
for f in ${files[@]+"${files[@]}"}; do
  norm="${f#./}"
  is_excluded "$norm" && continue
  [[ -L "$f" || ! -f "$f" ]] && continue
  # Skip binary/empty files: grep -I treats binary files as non-matching.
  grep -qI . -- "$f" || continue
  # Strip issue-linked markers, then flag any bare TODO/FIXME word that remains.
  while IFS= read -r hit; do
    echo "FAIL: $hit" >&2
    reported=1
  done < <(
    CHECK_FILE="$norm" awk '
      function strip_inline_code(s, out) {
        out = ""
        while (match(s, /`[^`]*`/)) {
          out = out substr(s, 1, RSTART - 1)
          s = substr(s, RSTART + RLENGTH)
        }
        return out s
      }
      BEGIN {
        in_fence = 0
        is_markdown = ENVIRON["CHECK_FILE"] ~ /\.md$/
      }
      {
        if (is_markdown) {
          if ($0 ~ /^[[:space:]]*(```|~~~)/) {
            in_fence = !in_fence
            next
          }
          if (in_fence) next
          line = strip_inline_code($0)
        } else {
          line = $0
        }
        gsub(/(^|[^A-Za-z0-9_])(TODO|FIXME)\(1GR-[0-9]+\)/, " ", line)
        if (line ~ /(^|[^A-Za-z0-9_])(TODO|FIXME)([^A-Za-z0-9_]|$)/) {
          printf "%s:%d: %s\n", ENVIRON["CHECK_FILE"], NR, $0
        }
      }
    ' < "$f"
  )
done
(( reported == 0 )) || exit 1

echo "OK: all TODO/FIXME markers reference a 1GR issue"
