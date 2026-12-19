#!/usr/bin/env bash
set -euo pipefail

version="3.1.7"
sha256="51c91de4d1a42872db0067b48518175e8cb08f6c1d53c21bdc8cb1c552f53afe"
tmpdir="$(mktemp -d)"
trap 'rm -rf "$tmpdir"' EXIT

curl -sSfL "https://github.com/sigstore/cosign/releases/download/v${version}/cosign-linux-amd64" \
  -o "${tmpdir}/cosign"
printf '%s  %s\n' "${sha256}" "${tmpdir}/cosign" | sha256sum -c -

bin_dir="${RUNNER_TEMP:-/tmp}/bin"
mkdir -p "${bin_dir}"
install -m 0755 "${tmpdir}/cosign" "${bin_dir}/cosign"
if [[ -n "${GITHUB_PATH:-}" ]]; then
  echo "${bin_dir}" >> "$GITHUB_PATH"
fi
"${bin_dir}/cosign" version
