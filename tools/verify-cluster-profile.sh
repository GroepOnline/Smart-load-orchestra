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

  local pkg packages package_timeout shard_spec shard_index shard_total pkg_filter idx
  local -a all_packages=()
  local -a filtered_packages=()
  local -a selected_packages=()

  package_timeout="${VERIFY_CLUSTER_TEST_TIMEOUT-20m}"
  if [[ -z "$package_timeout" ]]; then
    echo "VERIFY_CLUSTER_TEST_TIMEOUT must not be empty" >&2
    return 2
  fi
  shard_spec="${VERIFY_CLUSTER_SHARD:-}"
  pkg_filter="${VERIFY_CLUSTER_PACKAGE_FILTER:-}"

  if [[ -n "$shard_spec" ]]; then
    if [[ ! "$shard_spec" =~ ^([1-9][0-9]*)/([1-9][0-9]*)$ ]]; then
      echo "invalid VERIFY_CLUSTER_SHARD '$shard_spec' (expected <index>/<total>, 1-based)" >&2
      return 2
    fi
    shard_index="${BASH_REMATCH[1]}"
    shard_total="${BASH_REMATCH[2]}"
    if (( shard_index > shard_total )); then
      echo "invalid VERIFY_CLUSTER_SHARD '$shard_spec': shard index exceeds shard total" >&2
      return 2
    fi
  fi

  packages=$(go list -tags=integration -f '{{if or .TestGoFiles .XTestGoFiles}}{{.ImportPath}}{{end}}' "${list_args[@]}") || return "$?"
  if [[ -z "$packages" ]]; then
    echo "no integration test packages discovered" >&2
    return 1
  fi
  while IFS= read -r pkg; do
    [[ -n "$pkg" ]] || continue
    all_packages+=("$pkg")
  done <<< "$packages"

  for pkg in "${all_packages[@]}"; do
    if [[ -n "$pkg_filter" ]] && [[ ! "$pkg" =~ $pkg_filter ]]; then
      continue
    fi
    filtered_packages+=("$pkg")
  done

  if (( ${#filtered_packages[@]} == 0 )); then
    echo "no integration test packages matched VERIFY_CLUSTER_PACKAGE_FILTER='$pkg_filter'" >&2
    return 1
  fi

  if [[ -n "$shard_spec" ]]; then
    for (( idx = 0; idx < ${#filtered_packages[@]}; idx++ )); do
      if (( idx % shard_total == shard_index - 1 )); then
        selected_packages+=("${filtered_packages[idx]}")
      fi
    done
    printf 'verify-cluster shard %s/%s: %d of %d integration package(s)\n' \
      "$shard_index" "$shard_total" "${#selected_packages[@]}" "${#filtered_packages[@]}"
    if (( ${#selected_packages[@]} == 0 )); then
      printf "verify-cluster shard '%s' selected 0 of %d integration package(s)\n" \
        "$shard_spec" "${#filtered_packages[@]}" >&2
      return 1
    fi
  else
    selected_packages=("${filtered_packages[@]}")
  fi

  for pkg in "${selected_packages[@]}"; do
    CGO_ENABLED=1 go test -v -race -count=1 -timeout "$package_timeout" -tags=integration "$@" "$pkg"
  done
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
