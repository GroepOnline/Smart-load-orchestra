#!/usr/bin/env bash
# Install one published release on the development host, in shadow mode.
#   deploy/orchestra-dev/deploy.sh 0.33.0-m4 ubuntu@bc-scan-2
# Rollback: run it again with the previous version. State lives in a named volume.
set -euo pipefail

version="${1:?usage: deploy.sh <version> <ssh-target>}"
target="${2:?usage: deploy.sh <version> <ssh-target>}"
repo=GroepOnline/Smart-load-orchestra
here="$(cd "$(dirname "$0")" && pwd)"
root="$(git -C "$here" rev-parse --show-toplevel)"
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT

archive="chef-orchestrator_${version}_linux_arm64.tar.gz"
gh release download "v$version" -R "$repo" -D "$work" -p "$archive" -p SHA256SUMS
(cd "$work" && sha256sum --check --ignore-missing --strict SHA256SUMS)

sha="$(git -C "$root" rev-parse "v$version^{commit}")"
gh attestation verify "$work/$archive" -R "$repo" --source-digest "$sha" \
  --signer-workflow "$repo/.github/workflows/release.yml" >/dev/null
# A manifest digest is the hash of its raw bytes; --format differs per buildx version.
digest="sha256:$(docker buildx imagetools inspect --raw "ghcr.io/groeponline/chef-relay:$version" | sha256sum | cut -d' ' -f1)"
gh attestation verify "oci://ghcr.io/groeponline/chef-relay@$digest" -R "$repo" \
  --source-digest "$sha" --signer-workflow "$repo/.github/workflows/release.yml" >/dev/null

bundle="$work/bundle"
mkdir -p "$bundle/bin"
tar -xzf "$work/$archive" -C "$work"
cp "$work/${archive%.tar.gz}"/chef-{server,cli} "$bundle/bin/"
git -C "$root" archive "$sha" configs/bootstrap configs/control-plane.json configs/valkey-acl.json schemas | tar -x -C "$bundle"
cp "$here/compose.yaml" "$here/valkey.conf" "$bundle/"
printf 'ORCHESTRA_RUNTIME_IMAGE=ghcr.io/groeponline/chef-relay@%s\n' "$digest" >"$bundle/.env"

# Only the audience differs from the released configuration; dispatch must stay shadow.
jq '.auth.audience = "https://orchestra-dev.chefgroep.online" | .auth.compatibility_audiences = []' \
  "$bundle/configs/control-plane.json" >"$work/control.json"
mv "$work/control.json" "$bundle/configs/control-plane.json"
jq -e '.default_dispatch_mode == "shadow"' "$bundle/configs/control-plane.json" >/dev/null
jq -e '.dispatch_mode == "shadow"' "$bundle/configs/bootstrap/platform-policy.json" >/dev/null

# One chef-server process shares one Valkey user across its planes, so that user
# is the union of the control, exec (node), and telemetry roles. Roles become
# selectors: each keeps its own commands bound to its own keys and channels.
jq -r '
  def words: gsub("\""; "");
  def grants: "(\([.key_patterns, .channel_patterns, .commands] | map(select(. != null and . != "") | words) | join(" ")))";
  def role($n): .roles[] | select(.name == $n) | [grants] + [(.selectors // [])[] | grants] | join(" ");
  "user default off",
  "user health on >health resetkeys resetchannels -@all +ping",
  "user orchestra_server on #@SERVER_HASH@ resetkeys resetchannels -@all \(role("acl_control")) \(role("acl_exec")) \(role("acl_telemetry"))",
  "user orchestra_relay on #@RELAY_HASH@ resetkeys resetchannels -@all \(role("acl_relay"))"
' "$bundle/configs/valkey-acl.json" >"$bundle/users.acl"
chmod -R u=rwX,go=rX "$bundle"
chmod 0644 "$bundle/users.acl"

release="$version-${sha:0:12}"
tar -C "$bundle" -czf - . | ssh -o BatchMode=yes "$target" "sudo bash -c '
  set -euo pipefail
  umask 077
  base=/opt/chefgroep/orchestra-dev
  dir=\$base/releases/$release
  mkdir -p \$base/secrets
  rm -rf \$dir.new && mkdir -p \$dir.new && tar --no-same-owner -xzf - -C \$dir.new
  for role in server relay; do
    file=\$base/secrets/\$role.env
    if [ ! -s \$file ]; then
      printf \"CHEF_REDIS_ACL_USER=orchestra_%s\nCHEF_REDIS_ACL_PASSWORD=%s\n\" \$role \$(openssl rand -hex 32) >\$file
    fi
    hash=\$(sed -n s/^CHEF_REDIS_ACL_PASSWORD=//p \$file | tr -d \"\n\" | sha256sum | cut -d\" \" -f1)
    sed -i s/@\${role^^}_HASH@/\$hash/ \$dir.new/users.acl
  done
  chmod 0644 \$dir.new/users.acl
  rm -rf \$dir && mv \$dir.new \$dir
  cd \$dir
  docker compose config --quiet
  docker compose pull --quiet
  # Recreate: a reinstall of the same version replaces the mounted files.
  docker compose up -d --force-recreate --remove-orphans --wait --wait-timeout 120
  ln -sfn \$dir \$base/current
  docker compose ps
'"
