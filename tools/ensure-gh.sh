#!/usr/bin/env bash
set -euo pipefail
if command -v gh >/dev/null 2>&1; then
  gh version | head -1
  exit 0
fi
version="2.106.0"
sha256="a476449fa9625413c54a3734eded62e9e480e49f421ff08e7f3b3879c059a033"
tmpdir="$(mktemp -d)"
trap 'rm -rf "$tmpdir"' EXIT
asset="gh_${version}_linux_amd64.tar.gz"
if curl --help all 2>/dev/null | grep -q -- '--retry-all-errors'; then
  curl -fsSL --retry 5 --retry-delay 2 --connect-timeout 15 --max-time 120 --retry-all-errors "https://github.com/cli/cli/releases/download/v${version}/${asset}" -o "$tmpdir/$asset"
else
  curl -fsSL --retry 5 --retry-delay 2 --connect-timeout 15 --max-time 120 "https://github.com/cli/cli/releases/download/v${version}/${asset}" -o "$tmpdir/$asset"
fi
printf '%s  %s\n' "$sha256" "$tmpdir/$asset" | sha256sum -c -
tar -xzf "$tmpdir/$asset" -C "$tmpdir" "gh_${version}_linux_amd64/bin/gh"
mkdir -p "${RUNNER_TEMP}/bin"
install -m 0755 "$tmpdir/gh_${version}_linux_amd64/bin/gh" "${RUNNER_TEMP}/bin/gh"
echo "${RUNNER_TEMP}/bin" >> "$GITHUB_PATH"
"${RUNNER_TEMP}/bin/gh" version | head -1
