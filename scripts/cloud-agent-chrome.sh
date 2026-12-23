#!/usr/bin/env bash
# managed-by: chefgroep continual-learn v1
# Thin POSIX/Bash shim delegating to native Go `slo-tool cloud-chrome` (zero Python).
set -euo pipefail

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
repo_root="$(cd "$script_dir/.." && pwd)"

if [ -n "${SLO_TOOL_BIN:-}" ] && [ -x "$SLO_TOOL_BIN" ]; then
  exec "$SLO_TOOL_BIN" cloud-chrome "$@"
fi
if command -v go >/dev/null 2>&1 && [ -f "$repo_root/go.mod" ]; then
  tmp_dir="$(mktemp -d)"
  trap 'rm -rf "$tmp_dir"' EXIT
  if (cd "$repo_root" && go build -o "$tmp_dir/slo-tool" ./tools/cmd/slo-tool); then
    rc=0
    "$tmp_dir/slo-tool" cloud-chrome "$@" || rc=$?
    exit "$rc"
  fi
  rm -rf "$tmp_dir"
fi
if command -v slo-tool >/dev/null 2>&1; then
  exec slo-tool cloud-chrome "$@"
fi

printf '[cloud-chrome] ERROR: slo-tool or go toolchain is required on PATH\n' >&2
exit 1
