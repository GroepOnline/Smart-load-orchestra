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

if (( rank == 0 )); then
  CGO_ENABLED=1 go test -v -race -count=1 -tags=integration ./tests/integration -run '^TestM0ValkeyCluster$'
elif (( rank == 1 )); then
  CGO_ENABLED=1 go test -v -race -count=1 -tags=integration ./tests/integration
elif (( rank < 4 )); then
  CGO_ENABLED=1 go test -p 1 -v -race -count=1 -tags=integration ./tests/integration ./tests/integration/control/...
else
  CGO_ENABLED=1 go test -p 1 -v -race -count=1 -tags=integration ./tests/integration/...
fi
