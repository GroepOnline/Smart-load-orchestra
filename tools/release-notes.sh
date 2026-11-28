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
if [[ "$version" == *-* ]]; then
  status_line="This is a prerelease engineering milestone, not a production cutover release."
fi

{
  cat <<EOF2
## Smart Workload Orchestrator v$version

$status_line

### Release truth

- Target commit: \`$commit\`
- Binary version stamp: \`$version\`
- Build: Linux static binaries, \`CGO_ENABLED=0\`
- Packages: \`chef-server\`, \`chef-runner\`, \`chef-bridge\`, \`chef-cli\`
- Architectures: \`linux/amd64\`, \`linux/arm64\`

### Verification

The release workflow built these artifacts from the tagged checkout and smoke-tested the native linux/amd64 binaries:
\`chef-cli version\`, \`chef-runner --version\`, \`chef-bridge version\` and non-listening \`chef-server --planes=control\`.

### Scope boundary

Artifact publication is not deployment and not workload-cutover evidence. Node/telemetry live dispatch, end-to-end acceptance and CI-03 readiness must be proven separately before production use.

### SHA256

\`\`\`text
EOF2
  cat "$sums_file"
  printf '```\n'
} > "$output"
