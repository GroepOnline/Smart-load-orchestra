#!/usr/bin/env bash
set -euo pipefail
if command -v gh >/dev/null 2>&1; then
  gh version | head -1
  exit 0
fi
version="2.106.0"
raw_arch="$(uname -m)"
case "$raw_arch" in
  x86_64|amd64)
    arch="amd64"
    sha256="a476449fa9625413c54a3734eded62e9e480e49f421ff08e7f3b3879c059a033"
    ;;
  aarch64|arm64)
    arch="arm64"
    sha256="5e8a0c51e1a8345f36bd0b8bb88604b6a5388df16f3ab3e3b9b6d794fa223a67"
    ;;
  *)
    printf 'FAIL: unsupported host architecture for gh v%s: %s (expected x86_64/amd64 or aarch64/arm64)\n' "$version" "$raw_arch" >&2
    exit 1
    ;;
esac
tmpdir="$(mktemp -d)"
trap 'rm -rf "$tmpdir"' EXIT
asset="gh_${version}_linux_${arch}.tar.gz"
if curl --help all 2>/dev/null | grep -q -- '--retry-all-errors'; then
  curl -fsSL --retry 5 --retry-delay 2 --connect-timeout 15 --max-time 120 --retry-all-errors "https://github.com/cli/cli/releases/download/v${version}/${asset}" -o "$tmpdir/$asset"
else
  curl -fsSL --retry 5 --retry-delay 2 --connect-timeout 15 --max-time 120 "https://github.com/cli/cli/releases/download/v${version}/${asset}" -o "$tmpdir/$asset"
fi
printf '%s  %s\n' "$sha256" "$tmpdir/$asset" | sha256sum -c -
tar -xzf "$tmpdir/$asset" -C "$tmpdir" "gh_${version}_linux_${arch}/bin/gh"
mkdir -p "${RUNNER_TEMP}/bin"
install -m 0755 "$tmpdir/gh_${version}_linux_${arch}/bin/gh" "${RUNNER_TEMP}/bin/gh"
echo "${RUNNER_TEMP}/bin" >> "$GITHUB_PATH"
"${RUNNER_TEMP}/bin/gh" version | head -1
