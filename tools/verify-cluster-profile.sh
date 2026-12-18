#!/usr/bin/env bash
set -euo pipefail

if (( $# != 1 )); then
  echo "usage: $0 <milestone-profile>" >&2
  exit 2
fi

profile="$1"
case "$profile" in
  m0) rank=0 ;;
  m1) rank=1 ;;
  m2) rank=2 ;;
  m3) rank=3 ;;
  m4) rank=4 ;;
  m5|m6|m7)
    echo "verify profile '$profile' is reserved for separate E2E/chaos acceptance, not the cumulative release gate" >&2
    exit 2
    ;;
  *)
    echo "unknown verify profile '$profile'" >&2
    exit 2
    ;;
esac

printf 'verify profile %s: cumulative integration rank %d\n' "$profile" "$rank"

if (( rank >= 4 )) && [[ ! -d tests/integration/node ]]; then
  echo "verify profile 'm4' requires tests/integration/node with live dispatch/runner evidence" >&2
  exit 1
fi

# Run every integration package through its own `go test` invocation.
# testcontainers-go derives its session/reaper identity from the parent
# `go test` process. Sharing one invocation across packages makes sequential
# package binaries reuse the same reaper; when the previous binary exits, that
# reaper can enter removal exactly as the next package attaches. Separate
# invocations give each package an independent session while preserving the
# same serial package order and race instrumentation.
run_integration_packages() {
  local -a list_args=()
  while (( $# > 0 )) && [[ "$1" != -- ]]; do
    list_args+=("$1")
    shift
  done
  [[ "${1:-}" == -- ]] || { echo "run_integration_packages missing -- separator" >&2; exit 2; }
  shift

  local pkg packages package_timeout
  package_timeout="${VERIFY_CLUSTER_TEST_TIMEOUT:-20m}"
  packages=$(go list -tags=integration -f '{{if or .TestGoFiles .XTestGoFiles}}{{.ImportPath}}{{end}}' "${list_args[@]}") || return "$?"
  if [[ -z "$packages" ]]; then
    echo "no integration test packages discovered" >&2
    return 1
  fi
  while IFS= read -r pkg; do
    CGO_ENABLED=1 go test -v -race -count=1 -timeout "$package_timeout" -tags=integration "$@" "$pkg"
  done <<< "$packages"
}

if (( rank == 0 )); then
  run_integration_packages ./tests/integration -- -run '^TestM0ValkeyCluster$'
elif (( rank == 1 )); then
  run_integration_packages ./tests/integration --
elif (( rank < 4 )); then
  run_integration_packages ./tests/integration ./tests/integration/control/... --
else
  run_integration_packages ./tests/integration/... --
fi
