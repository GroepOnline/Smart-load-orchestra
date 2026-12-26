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

SLO_PREBUILT_BIN_DIR=""
SLO_TEMP_LOG_DIR=""
SLO_CLUSTER_LOG_DIR=""
cleanup_temp_dirs() {
  if [[ -n "${SLO_PREBUILT_BIN_DIR:-}" ]]; then
    rm -rf "$SLO_PREBUILT_BIN_DIR"
  fi
  if [[ -n "${SLO_TEMP_LOG_DIR:-}" ]]; then
    rm -rf "$SLO_TEMP_LOG_DIR"
  fi
}
trap cleanup_temp_dirs EXIT

prebuild_integration_binaries() {
  if [[ -n "${SLO_INTEGRATION_BIN_DIR:-}" ]]; then
    printf 'verify profile %s: reusing prebuilt integration binaries from %s\n' "$profile" "$SLO_INTEGRATION_BIN_DIR"
    return 0
  fi

  local bin_dir
  bin_dir="$(mktemp -d "${TMPDIR:-/tmp}/slo-integration-bin.XXXXXXXX")"
  SLO_PREBUILT_BIN_DIR="$bin_dir"

  printf 'verify profile %s: prebuilding integration binaries into %s\n' "$profile" "$bin_dir"
  CGO_ENABLED=0 go build -o "${bin_dir}/" \
    ./cmd/chef-server \
    ./cmd/chef-runner \
    ./cmd/chef-cli \
    ./cmd/chef-bridge
  export SLO_INTEGRATION_BIN_DIR="$bin_dir"
}

resolve_cluster_log_dir() {
  if [[ -n "${VERIFY_CLUSTER_LOG_DIR:-}" ]]; then
    mkdir -p "$VERIFY_CLUSTER_LOG_DIR"
    SLO_CLUSTER_LOG_DIR="$VERIFY_CLUSTER_LOG_DIR"
    return 0
  fi
  if [[ -z "${SLO_TEMP_LOG_DIR:-}" ]]; then
    SLO_TEMP_LOG_DIR="$(mktemp -d "${TMPDIR:-/tmp}/slo-cluster-logs.XXXXXXXX")"
  fi
  SLO_CLUSTER_LOG_DIR="$SLO_TEMP_LOG_DIR"
}

print_cluster_failure_summary() {
  local pkg="$1"
  local pkg_log="$2"
  local exit_code="$3"
  local fail_lines error_lines

  printf '\n=== verify-cluster failure summary: %s (exit %d) ===\n' "$pkg" "$exit_code" >&2
  fail_lines="$(grep -E '^(--- FAIL:|FAIL[[:space:]]|panic:|fatal error:|signal:|timed out)' "$pkg_log" | head -n 80 || true)"
  if [[ -n "$fail_lines" ]]; then
    printf '%s\n' "$fail_lines" >&2
  fi
  error_lines="$(grep -E '(_test\.go:[0-9]+:|test timed out after|panic:|fatal error:)' "$pkg_log" | tail -n 80 || true)"
  if [[ -n "$error_lines" ]]; then
    printf -- '--- error lines ---\n%s\n' "$error_lines" >&2
  elif [[ -z "$fail_lines" ]]; then
    printf -- '--- log tail ---\n' >&2
    tail -n 80 "$pkg_log" >&2 || true
  fi
  printf 'Full cluster log saved to: %s\n' "$pkg_log" >&2
  printf '=== end verify-cluster failure summary ===\n' >&2
}

# Run every integration package through its own `go test` invocation.
# testcontainers-go derives its session/reaper identity from the parent
# `go test` process. Sharing one invocation across packages makes sequential
# package binaries reuse the same reaper; when the previous binary exits, that
# reaper can enter removal exactly as the next package attaches. Separate
# invocations give each package an independent session while preserving the
# same serial package order. Race instrumentation is enabled locally (or when
# VERIFY_RACE=1) and disabled by default on GitHub Actions CI.
run_integration_packages() {
  local -a list_args=()
  while (( $# > 0 )) && [[ "$1" != -- ]]; do
    list_args+=("$1")
    shift
  done
  [[ "${1:-}" == -- ]] || { echo "run_integration_packages missing -- separator" >&2; exit 2; }
  shift

  local pkg packages package_timeout verify_race log_dir pkg_slug pkg_log status
  package_timeout="${VERIFY_CLUSTER_TEST_TIMEOUT:-20m}"
  if [[ -n "${VERIFY_RACE:-}" ]]; then
    verify_race="$VERIFY_RACE"
  elif [[ "${GITHUB_ACTIONS:-}" == "true" ]]; then
    verify_race="0"
  else
    verify_race="1"
  fi
  resolve_cluster_log_dir
  log_dir="$SLO_CLUSTER_LOG_DIR"
  packages=$(go list -tags=integration -f '{{if or .TestGoFiles .XTestGoFiles}}{{.ImportPath}}{{end}}' "${list_args[@]}") || return "$?"
  if [[ -z "$packages" ]]; then
    echo "no integration test packages discovered" >&2
    return 1
  fi
  while IFS= read -r pkg; do
    pkg_slug="${pkg##*Smart-load-orchestra/}"
    pkg_slug="${pkg_slug//\//_}"
    pkg_log="${log_dir}/${pkg_slug}.log"
    status=0
    if [[ "$verify_race" == "1" ]]; then
      CGO_ENABLED=1 go test -v -race -count=1 -timeout "$package_timeout" -tags=integration "$@" "$pkg" 2>&1 | tee "$pkg_log" || status=$?
    else
      go test -v -count=1 -timeout "$package_timeout" -tags=integration "$@" "$pkg" 2>&1 | tee "$pkg_log" || status=$?
    fi
    if (( status != 0 )); then
      print_cluster_failure_summary "$pkg" "$pkg_log" "$status"
      return "$status"
    fi
  done <<< "$packages"
}

prebuild_integration_binaries

if (( rank == 0 )); then
  run_integration_packages ./tests/integration -- -run '^TestM0ValkeyCluster$'
elif (( rank == 1 )); then
  run_integration_packages ./tests/integration --
elif (( rank < 4 )); then
  run_integration_packages ./tests/integration ./tests/integration/control/... --
else
  run_integration_packages ./tests/integration/... --
fi
