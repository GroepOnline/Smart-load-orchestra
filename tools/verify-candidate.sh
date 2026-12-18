#!/usr/bin/env bash
# Produce local evidence without changing the branch or publishing anything.
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"
unset VERIFY_PROFILE MAKEFLAGS MFLAGS GNUMAKEFLAGS MAKEOVERRIDES MAKEFILES
head=$(git rev-parse HEAD)
dir=$(mktemp -d "${TMPDIR:-/tmp}/slo-verify.XXXXXXXX")
echo "Evidence: $dir"
exec >"$dir/receipt" 2>&1
finish() {
  local rc=$?
  trap - EXIT
  printf 'end=%s\nexit=%s\n' "$(date -u +%FT%TZ)" "$rc"
  printf '%s\n' "$rc" > "$dir/status.tmp"
  mv "$dir/status.tmp" "$dir/status"
  exit "$rc"
}
trap finish EXIT
# Bash can enter EXIT with the previous command's status on interruption.
trap 'exit 129' HUP
trap 'exit 130' INT
trap 'exit 143' TERM

check_tree() {
  local status current
  status=$(git status --porcelain --untracked-files=all)
  current=$(git rev-parse HEAD)
  if [[ -n "$status" || "$head" != "$current" ]]; then
    printf 'INCOMPLETE: dirty checkout or changed HEAD (%s)\n%s\n' "$current" "$status"
    exit 1
  fi
  echo "clean=$current"
}

printf 'start=%s\ncheckout=%s\n' "$(date -u +%FT%TZ)" "$PWD"
git status -sb
git log -1 --format='worktree_head=%H%ntree=%T'
check_tree
command -v go
go version
go env -json GOHOSTARCH GOVERSION CGO_ENABLED CC GOCACHE GOTMPDIR
cc --version
df -h . "${TMPDIR:-/tmp}"
# shellcheck disable=SC2016
make -s --no-print-directory --eval='candidate-profile: ; @echo profile=$(VERIFY_PROFILE)' candidate-profile

for target in build verify; do
  echo "make $target"
  rc=0
  make "$target" > "$dir/$target.log" 2>&1 || rc=$?
  echo "$target exit=$rc log=$dir/$target.log"
  if (( rc != 0 )); then exit "$rc"; fi
  check_tree
done
