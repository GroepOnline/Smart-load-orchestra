#!/bin/sh
# Fail-closed local CI parity gate and tree-bound receipt manager.
# Minimal POSIX shim delegating to native Go `slo-tool verify-gate`.
set -eu

script_dir="$(CDPATH='' cd -- "$(dirname -- "$0")" && pwd)"
repo_root="$(CDPATH='' cd -- "${script_dir}/.." && pwd)"

if [ -n "${SLO_TOOL_BIN:-}" ] && [ -x "$SLO_TOOL_BIN" ]; then
  exec "$SLO_TOOL_BIN" verify-gate "$@"
fi
if command -v slo-tool >/dev/null 2>&1; then
  exec slo-tool verify-gate "$@"
fi
if command -v go >/dev/null 2>&1 && [ -f "${repo_root}/go.mod" ]; then
  tmp_dir="$(mktemp -d)"
  trap 'rm -rf "$tmp_dir"' EXIT
  (cd "$repo_root" && go build -o "${tmp_dir}/slo-tool" ./tools/cmd/slo-tool)
  "${tmp_dir}/slo-tool" verify-gate "$@"
  exit 0
fi

printf 'BLOCKED: slo-tool or go toolchain is required on PATH\n' >&2
exit 1
