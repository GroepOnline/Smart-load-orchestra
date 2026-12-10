#!/usr/bin/env bash
# Prove that the release artifact build is byte-reproducible at the current
# exact checkout by building the same version twice and comparing checksums.
set -euo pipefail

if (( $# > 1 )); then
  echo "usage: $0 [semver-without-leading-v]" >&2
  exit 2
fi

version="${1:-0.0.0-reproducibility}"
root="$(git rev-parse --show-toplevel)"
commit="$(git rev-parse HEAD)"
stage="$(mktemp -d "${TMPDIR:-/tmp}/chef-release-repro.XXXXXX")"
trap 'rm -rf "$stage"' EXIT

(
  cd "$root" || exit 1
  tools/release-build.sh "$version" "$stage/first" >/dev/null
  tools/release-build.sh "$version" "$stage/second" >/dev/null
)

if ! cmp -s "$stage/first/SHA256SUMS" "$stage/second/SHA256SUMS"; then
  echo "release artifact checksums differ between repeated builds" >&2
  diff -u "$stage/first/SHA256SUMS" "$stage/second/SHA256SUMS" >&2 || true
  exit 1
fi

cat "$stage/first/SHA256SUMS"
printf 'release artifacts reproducible at %s for version %s\n' "$commit" "$version"
