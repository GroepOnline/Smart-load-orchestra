#!/usr/bin/env bash
# Shared pinned hygiene runner invoked by GNUmakefile (verify-hygiene),
# scripts/verify-gate.sh, and .github/workflows/hygiene.yml.
#
# Executes:
#   1. gitleaks secret scanning
#   2. mikefarah yq YAML validation (.pre-commit-config.yaml, .github/workflows/*.yml, configs/observability/*.yaml)
#   3. promtool check rules (configs/observability/alerts.yaml, configs/observability/alerts-relay.yaml)
#
# Bootstraps SHA-256-verified Linux amd64/arm64 binaries into .bin/ when absent
# from PATH, and fails closed if any required tool is unavailable.
set -euo pipefail

GITLEAKS_VERSION="8.30.1"
GITLEAKS_SHA_amd64="551f6fc83ea457d62a0d98237cbad105af8d557003051f41f3e7ca7b3f2470eb"
GITLEAKS_SHA_arm64="e4a487ee7ccd7d3a7f7ec08657610aa3606637dab924210b3aee62570fb4b080"

YQ_VERSION="4.54.3"
YQ_SHA_amd64="129534601871538efe0ba4c5e62a34fb1d5f469bcb975c4fddeb467d82974973"
YQ_SHA_arm64="89f69310b61b68d1245065a1241d1fc843f7a36cd6103ffd77ad987613bd1b67"

PROMTOOL_VERSION="3.4.0"
PROMTOOL_SHA_amd64="e9d80c21f9c4aeefebcc1ab909b1a0cbaaa0950c22ae34cdeda9143ac2392a46"
PROMTOOL_SHA_arm64="88a8c65743ead3952455da041750756405e6517e9007daee34f2afa30a12eef4"

die() {
  printf 'FAIL: %s\n' "$*" >&2
  exit 1
}

gitleaks_mode="local"
while [ "$#" -gt 0 ]; do
  case "$1" in
    --gitleaks-mode=local)
      gitleaks_mode="local"
      shift
      ;;
    --gitleaks-mode=ci)
      gitleaks_mode="ci"
      shift
      ;;
    --gitleaks-mode)
      [ "$#" -ge 2 ] || die "--gitleaks-mode requires a value (local or ci)"
      case "$2" in
        local|ci) gitleaks_mode="$2" ;;
        *) die "unsupported --gitleaks-mode value: $2" ;;
      esac
      shift 2
      ;;
    *)
      die "unknown argument: $1"
      ;;
  esac
done

repo_root="$(git rev-parse --show-toplevel 2>/dev/null || pwd)"
cd "$repo_root" || exit 1

bin_dir="${SLO_HYGIENE_BIN_DIR:-${repo_root}/.bin}"

detect_linux_arch() {
  local os arch
  os="$(uname -s)"
  [ "$os" = "Linux" ] || die "automatic bootstrap of pinned hygiene binaries requires Linux (got: $os); install gitleaks, mikefarah yq, and promtool on PATH"
  arch="$(uname -m)"
  case "$arch" in
    x86_64|amd64) printf 'amd64\n' ;;
    aarch64|arm64) printf 'arm64\n' ;;
    *) die "unsupported Linux architecture for pinned hygiene binaries: $arch" ;;
  esac
}

require_bootstrap_prereqs() {
  local tool="$1"
  if [ "${SLO_HYGIENE_NO_DOWNLOAD:-0}" = "1" ]; then
    die "${tool} is not installed on PATH or in ${bin_dir} (SLO_HYGIENE_NO_DOWNLOAD=1)"
  fi
  command -v curl >/dev/null 2>&1 || die "curl is required to bootstrap ${tool}"
  command -v sha256sum >/dev/null 2>&1 || die "sha256sum is required to verify ${tool}"
}

atomic_install_bin() {
  local src="$1"
  local dst="$2"
  local staged
  mkdir -p "$(dirname "$dst")"
  staged="$(mktemp "${dst}.tmp.XXXXXX")"
  if install -m 0755 "$src" "$staged" && mv -f "$staged" "$dst"; then
    return 0
  fi
  rm -f "$staged"
  die "failed to install ${dst}"
}

bootstrap_tmpdir=""
cleanup_bootstrap_tmpdir() {
  if [ -n "${bootstrap_tmpdir:-}" ]; then
    rm -rf "$bootstrap_tmpdir"
    bootstrap_tmpdir=""
  fi
}

download_file() {
  local url="$1"
  local dst="$2"
  if curl --help all 2>/dev/null | grep -q -- '--retry-all-errors'; then
    curl -fsSL --retry 5 --retry-delay 2 --connect-timeout 15 --max-time 120 --retry-all-errors "$url" -o "$dst"
  else
    curl -fsSL --retry 5 --retry-delay 2 --connect-timeout 15 --max-time 120 "$url" -o "$dst"
  fi
}

ensure_gitleaks() {
  local candidate pinned arch gl_arch sha url
  if candidate="$(command -v gitleaks 2>/dev/null)" && [ -x "$candidate" ]; then
    printf '%s\n' "$candidate"
    return 0
  fi
  pinned="${bin_dir}/gitleaks-${GITLEAKS_VERSION}"
  if [ -x "$pinned" ]; then
    printf '%s\n' "$pinned"
    return 0
  fi
  require_bootstrap_prereqs "gitleaks"
  command -v tar >/dev/null 2>&1 || die "tar is required to extract gitleaks"
  arch="$(detect_linux_arch)"
  case "$arch" in
    amd64)
      gl_arch="x64"
      sha="$GITLEAKS_SHA_amd64"
      ;;
    arm64)
      gl_arch="arm64"
      sha="$GITLEAKS_SHA_arm64"
      ;;
  esac
  url="https://github.com/gitleaks/gitleaks/releases/download/v${GITLEAKS_VERSION}/gitleaks_${GITLEAKS_VERSION}_linux_${gl_arch}.tar.gz"
  bootstrap_tmpdir="$(mktemp -d)"
  trap 'cleanup_bootstrap_tmpdir' EXIT RETURN
  download_file "$url" "${bootstrap_tmpdir}/gitleaks.tar.gz"
  printf '%s  %s\n' "$sha" "${bootstrap_tmpdir}/gitleaks.tar.gz" | sha256sum -c - >&2
  tar -xzf "${bootstrap_tmpdir}/gitleaks.tar.gz" -C "$bootstrap_tmpdir" gitleaks
  atomic_install_bin "${bootstrap_tmpdir}/gitleaks" "$pinned"
  printf '%s\n' "$pinned"
}

ensure_yq() {
  local candidate pinned arch sha url
  if candidate="$(command -v yq 2>/dev/null)" && [ -x "$candidate" ]; then
    if "$candidate" --version 2>&1 | grep -q 'mikefarah'; then
      printf '%s\n' "$candidate"
      return 0
    fi
  fi
  pinned="${bin_dir}/yq-${YQ_VERSION}"
  if [ -x "$pinned" ]; then
    printf '%s\n' "$pinned"
    return 0
  fi
  require_bootstrap_prereqs "yq"
  arch="$(detect_linux_arch)"
  case "$arch" in
    amd64) sha="$YQ_SHA_amd64" ;;
    arm64) sha="$YQ_SHA_arm64" ;;
  esac
  url="https://github.com/mikefarah/yq/releases/download/v${YQ_VERSION}/yq_linux_${arch}"
  bootstrap_tmpdir="$(mktemp -d)"
  trap 'cleanup_bootstrap_tmpdir' EXIT RETURN
  download_file "$url" "${bootstrap_tmpdir}/yq"
  printf '%s  %s\n' "$sha" "${bootstrap_tmpdir}/yq" | sha256sum -c - >&2
  atomic_install_bin "${bootstrap_tmpdir}/yq" "$pinned"
  printf '%s\n' "$pinned"
}

ensure_promtool() {
  local candidate pinned arch sha url
  if candidate="$(command -v promtool 2>/dev/null)" && [ -x "$candidate" ]; then
    printf '%s\n' "$candidate"
    return 0
  fi
  pinned="${bin_dir}/promtool-${PROMTOOL_VERSION}"
  if [ -x "$pinned" ]; then
    printf '%s\n' "$pinned"
    return 0
  fi
  require_bootstrap_prereqs "promtool"
  command -v tar >/dev/null 2>&1 || die "tar is required to extract promtool"
  arch="$(detect_linux_arch)"
  case "$arch" in
    amd64) sha="$PROMTOOL_SHA_amd64" ;;
    arm64) sha="$PROMTOOL_SHA_arm64" ;;
  esac
  url="https://github.com/prometheus/prometheus/releases/download/v${PROMTOOL_VERSION}/prometheus-${PROMTOOL_VERSION}.linux-${arch}.tar.gz"
  bootstrap_tmpdir="$(mktemp -d)"
  trap 'cleanup_bootstrap_tmpdir' EXIT RETURN
  download_file "$url" "${bootstrap_tmpdir}/prometheus.tar.gz"
  printf '%s  %s\n' "$sha" "${bootstrap_tmpdir}/prometheus.tar.gz" | sha256sum -c - >&2
  tar -xzf "${bootstrap_tmpdir}/prometheus.tar.gz" -C "$bootstrap_tmpdir" "prometheus-${PROMTOOL_VERSION}.linux-${arch}/promtool"
  atomic_install_bin "${bootstrap_tmpdir}/prometheus-${PROMTOOL_VERSION}.linux-${arch}/promtool" "$pinned"
  printf '%s\n' "$pinned"
}

run_gitleaks() {
  local gitleaks_bin="$1"
  local range=""
  if [ "$gitleaks_mode" = "ci" ]; then
    # Only judge the commits this change adds. fetch-depth: 0 leaves every
    # branch in the clone, and an unscoped scan fails a pull request or
    # merge_group for a secret that lives on an unrelated branch or in
    # older history.
    if [ -n "${BASE_REF:-}" ] && git rev-parse --verify --quiet "origin/${BASE_REF}" >/dev/null; then
      range="origin/${BASE_REF}..HEAD"
    elif [ -n "${MERGE_GROUP_BASE_SHA:-}" ] && [ "${MERGE_GROUP_BASE_SHA}" != "0000000000000000000000000000000000000000" ] \
      && git rev-parse --verify --quiet "${MERGE_GROUP_BASE_SHA}^{commit}" >/dev/null; then
      range="${MERGE_GROUP_BASE_SHA}..HEAD"
    elif [ -n "${BEFORE_SHA:-}" ] && [ "${BEFORE_SHA}" != "0000000000000000000000000000000000000000" ] \
      && git rev-parse --verify --quiet "${BEFORE_SHA}^{commit}" >/dev/null; then
      range="${BEFORE_SHA}..HEAD"
    fi
    if [ -z "$range" ]; then
      echo "gitleaks: no comparable range; scanning full history"
      "$gitleaks_bin" detect --source . --no-banner --redact
    else
      echo "gitleaks: scanning ${range}"
      "$gitleaks_bin" detect --source . --no-banner --redact --log-opts="${range}"
    fi
  else
    "$gitleaks_bin" detect --source . --no-banner --redact --no-git
  fi
  echo "PASS: gitleaks"
}

run_yq_validation() {
  local yq_bin="$1"
  local wf_count=0
  local obs_count=0
  local file

  [ -f ".pre-commit-config.yaml" ] || die "missing .pre-commit-config.yaml"
  "$yq_bin" '.' .pre-commit-config.yaml >/dev/null

  for file in .github/workflows/*.yml; do
    [ -f "$file" ] || continue
    "$yq_bin" '.' "$file" >/dev/null
    wf_count=$((wf_count + 1))
  done
  [ "$wf_count" -gt 0 ] || die "no .github/workflows/*.yml files found to validate"

  for file in configs/observability/*.yaml; do
    [ -f "$file" ] || continue
    "$yq_bin" '.' "$file" >/dev/null
    obs_count=$((obs_count + 1))
  done
  [ "$obs_count" -gt 0 ] || die "no configs/observability/*.yaml files found to validate"

  echo "PASS: yaml-hygiene (${wf_count} workflows, ${obs_count} observability configs)"
}

run_promtool_validation() {
  local promtool_bin="$1"
  [ -f "configs/observability/alerts.yaml" ] || die "missing configs/observability/alerts.yaml"
  [ -f "configs/observability/alerts-relay.yaml" ] || die "missing configs/observability/alerts-relay.yaml"
  "$promtool_bin" check rules \
    configs/observability/alerts.yaml \
    configs/observability/alerts-relay.yaml
  echo "PASS: promtool-rules"
}

gitleaks_bin="$(ensure_gitleaks)"
yq_bin="$(ensure_yq)"
promtool_bin="$(ensure_promtool)"

run_gitleaks "$gitleaks_bin"
run_yq_validation "$yq_bin"
run_promtool_validation "$promtool_bin"
echo "OK: shared hygiene checks (gitleaks, yq, promtool)"
