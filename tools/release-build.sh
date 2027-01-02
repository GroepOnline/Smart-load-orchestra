#!/usr/bin/env bash
# Build static Smart Workload Orchestrator release artifacts for linux/amd64
# and linux/arm64, then smoke-test the host-architecture binaries.
#
# Usage: release-build.sh <semver-without-leading-v> <output-dir>
set -euo pipefail

if (( $# != 2 )); then
  echo "usage: $0 <semver-without-leading-v> <output-dir>" >&2
  exit 2
fi

version="$1"
outdir="$2"
version_re='^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)(-[0-9A-Za-z-]+(\.[0-9A-Za-z-]+)*)?(\+[0-9A-Za-z-]+(\.[0-9A-Za-z-]+)*)?$'
if [[ ! "$version" =~ $version_re ]]; then
  echo "invalid semantic version $version (omit the leading v)" >&2
  exit 2
fi
if [[ "$version" == v* ]]; then
  echo "version must omit the leading v" >&2
  exit 2
fi
if ! git diff --quiet || ! git diff --cached --quiet || [[ -n "$(git ls-files --others --exclude-standard)" ]]; then
  echo "release builds require a clean checkout" >&2
  exit 1
fi

commit="$(git rev-parse HEAD)"
build_date="$(git show -s --format=%cI "$commit")"
source_epoch="$(git show -s --format=%ct "$commit")"
mkdir -p "$outdir"
stage="$(mktemp -d "${TMPDIR:-/tmp}/chef-release-build.XXXXXX")"
trap 'rm -rf "$stage"' EXIT

hostarch="$(go env GOHOSTARCH)"
for arch in amd64 arm64; do
  bundle="chef-orchestrator_${version}_linux_${arch}"
  pkgdir="$stage/$bundle"
  mkdir -p "$pkgdir"
  for bin in chef-server chef-runner chef-bridge chef-cli chef-relay chef-otlp-gateway; do
    ldflags="-s -w -X main.version=$version"
    if [[ "$bin" == chef-bridge || "$bin" == chef-relay || "$bin" == chef-otlp-gateway ]]; then
      ldflags="$ldflags -X main.commit=$commit -X main.buildDate=$build_date"
    fi
    CGO_ENABLED=0 GOOS=linux GOARCH="$arch" go build -trimpath -ldflags "$ldflags" -o "$pkgdir/$bin" "./cmd/$bin"
  done
  mkdir -p "$pkgdir/configs"
  cp configs/relay.json "$pkgdir/configs/relay.json"
  cp README.md "$pkgdir/README.md"
  if [[ -f docs/RELEASE.md ]]; then
    cp docs/RELEASE.md "$pkgdir/RELEASE.md"
  fi
  if [[ "$arch" == "$hostarch" ]]; then
    "$pkgdir/chef-cli" version | grep -F "version: $version" >/dev/null
    "$pkgdir/chef-runner" --version | grep -F "chef-runner $version" >/dev/null
    "$pkgdir/chef-bridge" version | grep -F "chef-bridge $version commit=$commit" >/dev/null
    "$pkgdir/chef-relay" --version | grep -F "chef-relay $version commit=$commit built=$build_date" >/dev/null
    "$pkgdir/chef-otlp-gateway" --version | grep -F "chef-otlp-gateway $version commit=$commit built=$build_date" >/dev/null
    (cd "$pkgdir" && env -u CHEF_LISTEN_ADDR -u CHEF_RELAY_CONFIG ./chef-relay --config configs/relay.json)
    env -u CHEF_LISTEN_ADDR "$pkgdir/chef-server" --planes=control >/dev/null
  fi
  tar -C "$stage" \
    --sort=name --owner=0 --group=0 --numeric-owner --mtime="@$source_epoch" \
    -czf "$outdir/$bundle.tar.gz" "$bundle"
done

(
  cd "$outdir" || exit 1
  sha256sum chef-orchestrator_"$version"_linux_amd64.tar.gz chef-orchestrator_"$version"_linux_arm64.tar.gz > SHA256SUMS
)
printf 'built release artifacts for %s at %s\n' "$version" "$outdir"
