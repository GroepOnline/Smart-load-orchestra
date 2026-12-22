#!/usr/bin/env bash
# Enforces local/CI tooling hygiene so recurring PR review issues are caught before push:
#   1. All tracked tools/*.sh and scripts/*.sh have executable mode 100755.
#   2. No GitHub Actions workflow grants top-level write permissions (parsed YAML).
#   3. Required linters (ruff, shellcheck, actionlint) are installed and pass.
set -euo pipefail

repo_root="$(git rev-parse --show-toplevel)"
cd "$repo_root" || exit 1

failures=0

# 1. Validate executable bits (100755) on tracked shell scripts in tools/ and scripts/.
while IFS=$'\t' read -r meta path; do
  [ -n "${path:-}" ] || continue
  [ -e "$path" ] || continue
  mode="${meta%% *}"
  if [ "$mode" != "100755" ]; then
    echo "FAIL: $path has git index mode $mode (expected 100755; run chmod +x $path)" >&2
    failures=1
  elif [ ! -x "$path" ]; then
    echo "FAIL: $path is not executable on disk (run chmod +x $path)" >&2
    failures=1
  fi
done < <(git ls-files -s -- 'tools/*.sh' 'scripts/*.sh')

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
tool_repo_root="$(cd "$script_dir/.." && pwd)"
slo_tool_tmp=""
trap 'if [ -n "$slo_tool_tmp" ]; then rm -rf "$slo_tool_tmp"; fi' EXIT

# 2. Check for top-level excessive (write) permissions in .github/workflows/*.{yml,yaml}
#    by parsing the YAML document so quoted keys (e.g. "permissions": write-all) and
#    flow/block mappings cannot bypass the check while job-scoped write permissions pass.
workflow_files=()
for wf in .github/workflows/*.yml .github/workflows/*.yaml; do
  [ -f "$wf" ] || continue
  workflow_files+=("$wf")
done

if (( ${#workflow_files[@]} > 0 )); then
  slo_tool_bin=""
  slo_tool_build_failed=0
  if [ -n "${SLO_TOOL_BIN:-}" ] && [ -x "$SLO_TOOL_BIN" ]; then
    slo_tool_bin="$SLO_TOOL_BIN"
  elif command -v go >/dev/null 2>&1 && [ -f "$tool_repo_root/go.mod" ]; then
    slo_tool_tmp="$(mktemp -d)"
    slo_tool_bin="$slo_tool_tmp/slo-tool"
    if ! (cd "$tool_repo_root" && go build -o "$slo_tool_bin" ./tools/cmd/slo-tool); then
      echo "FAIL: failed to build tools/cmd/slo-tool for workflow permission check" >&2
      failures=1
      slo_tool_build_failed=1
      slo_tool_bin=""
    fi
  fi

  if [ -n "$slo_tool_bin" ]; then
    if ! "$slo_tool_bin" check-workflow-perms "${workflow_files[@]}"; then
      failures=1
    fi
    if ! "$slo_tool_bin" check-no-new-python --root "$repo_root"; then
      failures=1
    fi
  elif [ "$slo_tool_build_failed" -eq 0 ] && command -v yq >/dev/null 2>&1 && yq --version 2>&1 | grep -q 'mikefarah'; then
    for wf in "${workflow_files[@]}"; do
      if ! yq '.' "$wf" >/dev/null 2>&1; then
        echo "FAIL: $wf is not valid YAML" >&2
        failures=1
      elif yq -e '.permissions == "write-all" or ((.permissions | tag) == "!!map" and ([.permissions[] | select(. == "write")] | length > 0))' "$wf" >/dev/null 2>&1; then
        echo "FAIL: $wf declares workflow-level write permissions; set top-level permissions: {} and scope write permissions to the narrowest job with comments" >&2
        failures=1
      fi
    done
  elif [ "$slo_tool_build_failed" -eq 0 ]; then
    yaml_python=""
    for candidate in python3 /usr/bin/python3; do
      if command -v "$candidate" >/dev/null 2>&1 && "$candidate" -c 'import yaml' >/dev/null 2>&1; then
        yaml_python="$candidate"
        break
      fi
    done
    if [ -n "$yaml_python" ]; then
      for wf in "${workflow_files[@]}"; do
        rc=0
        "$yaml_python" - "$wf" <<'PYEOF' || rc=$?
import sys
import yaml

path = sys.argv[1]
try:
    with open(path, encoding="utf-8") as handle:
        doc = yaml.safe_load(handle)
except yaml.YAMLError as exc:
    print(f"FAIL: {path} is not valid YAML: {exc}", file=sys.stderr)
    sys.exit(2)

if not isinstance(doc, dict):
    sys.exit(1)

perms = doc.get("permissions")
has_write = perms == "write-all" or (
    isinstance(perms, dict) and any(value == "write" for value in perms.values())
)
sys.exit(0 if has_write else 1)
PYEOF
        if [ "$rc" -eq 0 ]; then
          echo "FAIL: $wf declares workflow-level write permissions; set top-level permissions: {} and scope write permissions to the narrowest job with comments" >&2
          failures=1
        elif [ "$rc" -ne 1 ]; then
          failures=1
        fi
      done
    else
      echo "FAIL: Go toolchain (tools/cmd/slo-tool), mikefarah yq, or python3 with PyYAML is required to parse workflow YAML permissions" >&2
      failures=1
    fi
  fi
fi

# 3. Require ruff and lint remaining Python tooling/tests (removed in Phase 3).
if command -v ruff >/dev/null 2>&1; then
  py_files=()
  while IFS= read -r -d '' f; do
    [ -e "$f" ] || continue
    py_files+=("$f")
  done < <(git ls-files -z -- 'tools/*.py' 'scripts/*.py' 'scripts/tests/*.py')
  if (( ${#py_files[@]} > 0 )); then
    if ! ruff check --isolated --select E4,E9,F,W "${py_files[@]}"; then
      failures=1
    fi
  fi
else
  echo "FAIL: ruff is required on PATH for Python lint checks" >&2
  failures=1
fi

# 4. Require shellcheck and lint tracked shell scripts.
if command -v shellcheck >/dev/null 2>&1; then
  sh_files=()
  while IFS= read -r -d '' f; do
    [ -e "$f" ] || continue
    sh_files+=("$f")
  done < <(git ls-files -z -- 'tools/*.sh' 'scripts/*.sh')
  if (( ${#sh_files[@]} > 0 )); then
    if ! shellcheck "${sh_files[@]}"; then
      failures=1
    fi
  fi
else
  echo "FAIL: shellcheck is required on PATH for shell lint checks" >&2
  failures=1
fi

# 5. Require actionlint and lint GitHub Actions workflows.
if command -v actionlint >/dev/null 2>&1; then
  # actionlint 1.7.12 does not yet recognize GitHub's code-quality permission scope
  # required by actions/upload-code-coverage in .github/workflows/verify.yml.
  if ! actionlint -ignore 'unknown permission scope "code-quality"'; then
    failures=1
  fi
else
  echo "FAIL: actionlint is required on PATH for workflow lint checks" >&2
  failures=1
fi

(( failures == 0 )) || exit 1
echo "OK: tooling hygiene (script modes, workflow permissions, ruff, shellcheck, actionlint)"
