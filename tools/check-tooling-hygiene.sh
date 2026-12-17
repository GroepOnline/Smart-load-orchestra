#!/usr/bin/env bash
# Enforces local/CI tooling hygiene so recurring PR review issues are caught before push:
#   1. All tracked tools/*.sh and scripts/*.sh have executable mode 100755.
#   2. No GitHub Actions workflow grants top-level write permissions.
#   3. Optional linters (actionlint, shellcheck, ruff) pass when installed on PATH.
set -euo pipefail

repo_root="$(git rev-parse --show-toplevel)"
cd "$repo_root" || exit 1

failures=0

# 1. Validate executable bits (100755) on tracked shell scripts in tools/ and scripts/.
while IFS=$'\t' read -r meta path; do
  [ -n "${path:-}" ] || continue
  mode="${meta%% *}"
  if [ "$mode" != "100755" ]; then
    echo "FAIL: $path has git index mode $mode (expected 100755; run chmod +x $path)" >&2
    failures=1
  elif [ ! -x "$path" ]; then
    echo "FAIL: $path is not executable on disk (run chmod +x $path)" >&2
    failures=1
  fi
done < <(git ls-files -s -- 'tools/*.sh' 'scripts/*.sh')

# 2. Check for top-level excessive (write) permissions in .github/workflows/*.{yml,yaml}.
for wf in .github/workflows/*.yml .github/workflows/*.yaml; do
  [ -f "$wf" ] || continue
  if awk '
    /^permissions:[[:space:]]*["'\'']?write-all["'\'']?([[:space:]]|$|#)/ { found=1 }
    /^permissions:[[:space:]]*\{/ {
      if ($0 ~ /:[[:space:]]*["'\'']?write["'\'']?([[:space:],}]|$)/) { found=1 }
      if ($0 !~ /\}/) { in_perm=1 }
      next
    }
    /^permissions:[[:space:]]*(#.*)?$/ { in_perm=1; next }
    in_perm && /^[^[:space:]#]/ { in_perm=0 }
    in_perm && /^[[:space:]]+["'\'']?[A-Za-z0-9_-]+["'\'']?:[[:space:]]*["'\'']?write["'\'']?([[:space:],}]|$|#)/ { found=1 }
    END { exit(found ? 0 : 1) }
  ' "$wf"; then
    echo "FAIL: $wf declares workflow-level write permissions; set top-level permissions: {} and scope write permissions to the narrowest job with comments" >&2
    failures=1
  fi
done

# 3. Run ruff when installed on PATH.
if command -v ruff >/dev/null 2>&1; then
  py_files=()
  while IFS= read -r -d '' f; do
    py_files+=("$f")
  done < <(git ls-files -z -- 'tools/*.py' 'scripts/*.py' 'scripts/tests/*.py')
  if (( ${#py_files[@]} > 0 )); then
    if ! ruff check --isolated --select E4,E9,F,W "${py_files[@]}"; then
      failures=1
    fi
  fi
  if [ -f "tools/next-semver.py" ]; then
    if ! ruff check --isolated --select E,F,W,C901,PLR0912,TRY003,EM102 tools/next-semver.py; then
      failures=1
    fi
  fi
else
  echo "INFO: ruff not installed on PATH; skipping Python lint check"
fi

# 4. Run shellcheck when installed on PATH.
if command -v shellcheck >/dev/null 2>&1; then
  sh_files=()
  while IFS= read -r -d '' f; do
    sh_files+=("$f")
  done < <(git ls-files -z -- 'tools/*.sh' 'scripts/*.sh')
  if (( ${#sh_files[@]} > 0 )); then
    if ! shellcheck "${sh_files[@]}"; then
      failures=1
    fi
  fi
else
  echo "INFO: shellcheck not installed on PATH; skipping shell lint check"
fi

# 5. Run actionlint when installed on PATH.
if command -v actionlint >/dev/null 2>&1; then
  if ! actionlint; then
    failures=1
  fi
else
  echo "INFO: actionlint not installed on PATH; skipping workflow lint check"
fi

(( failures == 0 )) || exit 1
echo "OK: tooling hygiene (script modes, workflow permissions, available linters)"
