#!/usr/bin/env bash
# Render the canonical GitHub release notes for a Smart Workload Orchestrator
# artifact release.
#
# Usage: release-notes.sh <semver-without-leading-v> <artifact-dir> <output-file>
set -euo pipefail

if (( $# != 3 )); then
  echo "usage: $0 <semver-without-leading-v> <artifact-dir> <output-file>" >&2
  exit 2
fi

version="$1"
artifact_dir="$2"
output="$3"
commit="$(git rev-parse HEAD)"
sums_file="$artifact_dir/SHA256SUMS"
if [[ ! -s "$sums_file" ]]; then
  echo "missing checksum file: $sums_file" >&2
  exit 1
fi

status_line="This is a release artifact, not production cutover evidence."
if [[ "${version%%+*}" == *-* ]]; then
  status_line="This is a prerelease engineering milestone, not a production cutover release."
fi
milestone_profile="${milestone_profile:-}"
milestone_run_url="${milestone_run_url:-}"
milestone_line="Milestone evidence was not supplied to the notes renderer; manual artifact builds must validate it separately."
if [[ "$milestone_profile" == m0-historical ]]; then
  milestone_line="Milestone profile: historical M0 engineering prerelease; exact-head required checks validated, with no backfilled milestone artifact."
elif [[ -n "$milestone_profile" && -n "$milestone_run_url" ]]; then
  milestone_line="Milestone profile: \`$milestone_profile\`, validated from the exact-head [milestone verification run]($milestone_run_url)."
elif [[ -n "$milestone_profile" ]]; then
  milestone_line="Milestone profile: \`$milestone_profile\`, validated from the exact-head milestone-verification artifact."
fi

{
  cat <<EOF2
## Smart Workload Orchestrator v$version

$status_line

$milestone_line

### Release truth

- Target commit: \`$commit\`
- Binary version stamp: \`$version\`
- Build: Linux static binaries, \`CGO_ENABLED=0\`
- Packages: \`chef-server\`, \`chef-runner\`, \`chef-bridge\`, \`chef-cli\`, \`chef-relay\`
- Signature bundle: \`SHA256SUMS.sigstore.json\` (Sigstore Cosign keyless OIDC bundle)
- OCI image: \`ghcr.io/groeponline/chef-relay:${version/+/_}\` (\`linux/amd64\`, \`linux/arm64\`, BuildKit provenance \`mode=max\`, SPDX SBOM, Cosign keyless signature)
- Architectures: \`linux/amd64\`, \`linux/arm64\`

### Verification

The release workflow built these artifacts from the tagged checkout and smoke-tested the native linux/amd64 binaries:
\`chef-cli version\`, \`chef-runner --version\`, \`chef-bridge version\`, \`chef-relay --version\` and non-listening \`chef-server --planes=control\`.

Verify the release checksums and Cosign signature bundle:

\`\`\`sh
cosign verify-blob \\
  --bundle SHA256SUMS.sigstore.json \\
  --certificate-oidc-issuer https://token.actions.githubusercontent.com \\
  --certificate-identity-regexp '^https://github\.com/GroepOnline/Smart-load-orchestra/\.github/workflows/release\.yml@refs/(tags/v.*|heads/main)$' \\
  SHA256SUMS
sha256sum -c SHA256SUMS
\`\`\`

Verify the \`chef-relay\` OCI image signature:

\`\`\`sh
cosign verify \\
  --certificate-oidc-issuer https://token.actions.githubusercontent.com \\
  --certificate-identity-regexp '^https://github\.com/GroepOnline/Smart-load-orchestra/\.github/workflows/release\.yml@refs/(tags/v.*|heads/main)$' \\
  ghcr.io/groeponline/chef-relay:${version/+/_}
\`\`\`

### Scope boundary

Artifact publication is not deployment and not workload-cutover evidence. Node/telemetry live dispatch, end-to-end acceptance and CI-03 readiness must be proven separately before production use.

### SHA256

\`\`\`text
EOF2
  cat "$sums_file"
  printf '```\n'
} > "$output"
