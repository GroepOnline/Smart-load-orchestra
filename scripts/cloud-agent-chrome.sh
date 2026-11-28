#!/usr/bin/env bash
# managed-by: chefgroep continual-learn v1
# Org SSOT copy of chefgroep-os scripts/cloud-agent-chrome.sh
# Persistent Chrome profile for Cursor Cloud agents.
#
# Stay-logged-in: this profile lives under $HOME so an environment snapshot
# keeps cookies/logins across boots. Workspace re-clones do not wipe it.
# Take-with-you: export a tarball (no Cache) to artifacts; import on the next
# VM. Cookies are secrets — never git, never print, never put in LEARNED.md.
#
# Never wipe/recreate a profile unless Joep said so in the current turn.
set -euo pipefail

log() { printf '[cloud-chrome] %s\n' "$*" >&2; }
die() { printf '[cloud-chrome] ERROR: %s\n' "$*" >&2; exit 1; }

PROFILE="${CHEF_CHROME_USER_DATA_DIR:-$HOME/.config/chefgroep/agent-browser-chrome}"
DEFAULT_CHROME="${CHEF_CHROME_DEFAULT_DIR:-$HOME/.config/google-chrome}"
EXPORT_DIR="${CHEF_CHROME_EXPORT_DIR:-}"
if [ -z "$EXPORT_DIR" ]; then
  if [ -d /opt/cursor/artifacts ]; then
    EXPORT_DIR=/opt/cursor/artifacts
  else
    EXPORT_DIR="$HOME/.local/share/chefgroep/chrome-sessions"
  fi
fi
WRAPPER="${CHEF_CHROME_WRAPPER:-$HOME/.local/bin/chef-chrome}"
ENVFILE="${CHEF_CHROME_ENVFILE:-/tmp/chef-chrome.env}"
CHROME_BIN="${CHEF_CHROME_BIN:-}"
if [ -z "$CHROME_BIN" ]; then
  for c in /usr/bin/google-chrome-stable /usr/local/bin/google-chrome /usr/bin/google-chrome /usr/bin/chromium; do
    if [ -x "$c" ]; then CHROME_BIN="$c"; break; fi
  done
fi
PYTHON_BIN=""
if command -v python3 >/dev/null 2>&1; then
  PYTHON_BIN="$(command -v python3)"
fi

usage() {
  cat <<'EOF'
Usage: cloud-agent-chrome.sh <init|status|locate|export|import|wrapper> [args]

  init                 create persistent profile dirs + PATH wrapper (never wipes)
  status [--json]      profile path, cookies present, size, running chrome
  locate [--json]      user-data-dir of running chrome processes (if any)
  export [--yes]       tar the ChefGroep profile (no Cache) to artifacts
  import <tarball> --yes
                       restore a previously exported session into the profile
  wrapper              print the wrapper path (created by init)

Env: CHEF_CHROME_USER_DATA_DIR CHEF_CHROME_EXPORT_DIR CHEF_CHROME_BIN
Cookies/logins never go in git. Do not use incognito when continuity matters.
EOF
}

chrome_dirs() {
  # Print one user-data-dir per line for running Chrome-like processes.
  #
  # Reads /proc directly instead of pgrep+ps: neither is guaranteed on an agent
  # VM (the DSH container has neither), and a missing tool used to make the
  # "is Chrome running?" answer a silent "no". The export then tars a live
  # SQLite/WAL profile, exits 0, and the restore on the next VM is broken.
  [ -n "$PYTHON_BIN" ] || die "python3 is required to inspect running processes"
  "$PYTHON_BIN" - <<'PY'
import os

found = set()
skip = ("cloud-agent-chrome.sh", "chrome-session.sh")
marker = "--user-data-dir="


def looks_like_chrome(argv):
    # Basename match instead of a fixed list: the binary is
    # /opt/google/chrome/chrome on many images, "google-chrome" elsewhere, and
    # "chef-chrome" for the wrapper. A helper that merely mentions a path with
    # "chrome" in it is filtered by the skip list above.
    for arg in argv:
        base = os.path.basename(arg).lower()
        if "chrome" in base or "chromium" in base:
            return True
    return False

try:
    pids = os.listdir("/proc")
except OSError:
    pids = []

for pid in pids:
    if not pid.isdigit():
        continue
    try:
        with open(f"/proc/{pid}/cmdline", "rb") as fh:
            raw = fh.read()
    except OSError:
        continue
    # cmdline is NUL-separated argv. Joining it with spaces and splitting again
    # truncates a profile path that contains a space, so the argument is taken
    # whole.
    argv = [part.decode("utf-8", "replace") for part in raw.split(b"\x00") if part]
    if not argv:
        continue
    if any(s in " ".join(argv) for s in skip):
        continue
    if not looks_like_chrome(argv):
        continue
    for arg in argv:
        if arg.startswith(marker):
            value = arg[len(marker):]
            if value:
                found.add(value)
            break

print("\n".join(sorted(found)))
PY
}

chrome_running_in() {
  local dir="$1" resolved found listing
  resolved="$(readlink -f "$dir" 2>/dev/null || printf '%s' "$dir")"
  # This function is called from an `if`, where `set -e` is suppressed, so a
  # failed probe would silently answer "not running" and let the caller export
  # a live profile. Check the status explicitly and fail closed.
  if ! listing="$(chrome_dirs)"; then
    die "could not inspect running processes; refusing to guess whether Chrome is using $dir"
  fi
  while IFS= read -r found; do
    [ -n "$found" ] || continue
    if [ "$(readlink -f "$found" 2>/dev/null || printf '%s' "$found")" = "$resolved" ]; then
      return 0
    fi
  done <<< "$listing"
  return 1
}

json_escape() {
  # The --json outputs are read by jq and friends; raw %s interpolation breaks
  # them as soon as a path contains a quote, backslash or tab.
  local value="$1"
  value="${value//\\/\\\\}"
  value="${value//\"/\\\"}"
  value="${value//$'\n'/\\n}"
  value="${value//$'\t'/\\t}"
  printf '%s' "$value"
}

cmd_init() {
  umask 077
  mkdir -p "$PROFILE/Default" "$DEFAULT_CHROME" "$(dirname "$WRAPPER")" "$EXPORT_DIR"
  chmod 700 "$PROFILE" "$DEFAULT_CHROME" 2>/dev/null || true
  # Skip the first-run wizard without touching existing cookies.
  : > "$PROFILE/First Run"
  : > "$DEFAULT_CHROME/First Run" 2>/dev/null || true

  cat > "$WRAPPER" <<WRAP
#!/usr/bin/env bash
# ChefGroep persistent Chrome wrapper. Do not launch incognito.
exec ${CHROME_BIN:-/usr/bin/google-chrome-stable} \\
  --user-data-dir="${PROFILE}" \\
  --disable-session-crashed-bubble \\
  --restore-last-session \\
  "\$@"
WRAP
  chmod 755 "$WRAPPER"

  cat > "$ENVFILE" <<ENV
# Generated by cloud-agent-chrome.sh init — source this in agent shells.
export CHEF_CHROME_USER_DATA_DIR="${PROFILE}"
export CHEF_CHROME_BIN="${CHROME_BIN}"
export PLAYWRIGHT_CHROMIUM_USER_DATA_DIR="${PROFILE}"
ENV
  chmod 600 "$ENVFILE" 2>/dev/null || true

  if [ -n "$CHROME_BIN" ]; then
    log "profile=$PROFILE wrapper=$WRAPPER chrome=$CHROME_BIN"
  else
    log "profile=$PROFILE wrapper=$WRAPPER chrome=MISSING (profile still ready)"
  fi
}

cmd_status() {
  local json=0
  [ "${1:-}" = "--json" ] && json=1
  local exists=0 cookies=0 size=0 running=0
  if [ -d "$PROFILE" ]; then exists=1; fi
  if [ -f "$PROFILE/Default/Cookies" ] || [ -f "$PROFILE/Default/Network/Cookies" ]; then
    cookies=1
  fi
  if [ -d "$PROFILE" ]; then
    # `du` returns non-zero for any unreadable entry; under `set -euo pipefail`
    # an unguarded command substitution would end the whole status report.
    size="$(du -sb "$PROFILE" 2>/dev/null | awk '{print $1}' || true)"
    size="${size:-0}"
  fi
  if chrome_running_in "$PROFILE"; then running=1; fi
  if [ "$json" = 1 ]; then
    printf '{"profile":"%s","defaultChrome":"%s","exists":%s,"cookiesDb":%s,"bytes":%s,"running":%s,"wrapper":"%s","chromeBin":"%s","exportDir":"%s"}\n' \
      "$(json_escape "$PROFILE")" "$(json_escape "$DEFAULT_CHROME")" \
      "$([ "$exists" = 1 ] && echo true || echo false)" \
      "$([ "$cookies" = 1 ] && echo true || echo false)" \
      "${size:-0}" \
      "$([ "$running" = 1 ] && echo true || echo false)" \
      "$(json_escape "$WRAPPER")" "$(json_escape "${CHROME_BIN:-}")" "$(json_escape "$EXPORT_DIR")"
    return 0
  fi
  printf 'profile=%s exists=%s cookies=%s bytes=%s running=%s wrapper=%s chrome=%s export=%s\n' \
    "$PROFILE" "$exists" "$cookies" "${size:-0}" "$running" "$WRAPPER" "${CHROME_BIN:-missing}" "$EXPORT_DIR"
}

cmd_locate() {
  local json=0
  [ "${1:-}" = "--json" ] && json=1
  local dirs=""
  dirs="$(chrome_dirs)"
  if [ "$json" = 1 ]; then
    if [ -z "$dirs" ]; then
      printf '{"running":[]}\n'
    else
      printf '{"running":['
      local first=1
      while IFS= read -r d; do
        [ -z "$d" ] && continue
        [ "$first" = 1 ] || printf ','
        first=0
        printf '"%s"' "$(json_escape "$d")"
      done <<< "$dirs"
      printf ']}\n'
    fi
    return 0
  fi
  if [ -z "$dirs" ]; then
    log "no running chrome user-data-dir found"
    return 0
  fi
  printf '%s\n' "$dirs"
}

TAR_EXCLUDES=(
  --exclude=Cache
  --exclude=GPUCache
  --exclude='Code Cache'
  --exclude=Crashpad
  --exclude=ShaderCache
  --exclude=GrShaderCache
  --exclude=BrowserMetrics
  --exclude='*.log'
  --exclude=SingletonLock
  --exclude=SingletonSocket
  --exclude=SingletonCookie
)

cmd_export() {
  local yes=0 src="$PROFILE"
  while [ $# -gt 0 ]; do
    case "$1" in
      --yes) yes=1; shift ;;
      --from-running)
        # This flag used to locate a live profile and then immediately die on
        # the consistency check below, so it never worked. A running Chrome
        # keeps SQLite/WAL files half-written: the tarball restores broken
        # logins, which is worse than refusing. Close Chrome and export.
        die "--from-running is not supported: a live profile exports inconsistent cookies; close Chrome, then run '$0 export --yes'"
        ;;
      *) die "unknown export flag: $1" ;;
    esac
  done
  [ "$yes" = 1 ] || die "refusing to export without --yes (cookies are secrets; tarball goes to $EXPORT_DIR)"
  [ -d "$src" ] || die "profile does not exist: $src"
  if chrome_running_in "$src"; then
    die "chrome is using $src — close it (or export will be inconsistent). locate: $0 locate"
  fi
  mkdir -p "$EXPORT_DIR"
  local stamp dest
  stamp="$(date -u +%Y%m%dT%H%M%SZ)"
  dest="$EXPORT_DIR/chrome-session-$stamp.tgz"
  # chmod after tar would leave the cookies briefly readable (umask 022 -> 0644)
  # in the shared export directory.
  ( umask 077; tar -C "$(dirname "$src")" "${TAR_EXCLUDES[@]}" -czf "$dest" "$(basename "$src")" )
  chmod 600 "$dest"
  local bytes
  bytes="$(du -sb "$dest" 2>/dev/null | awk '{print $1}' || true)"
  bytes="${bytes:-0}"
  log "exported $bytes bytes -> $dest (cookies inside; do not commit, do not print contents)"
}

verify_archive_members() {
  # Reject what a session restore should never contain: absolute or parent
  # relative paths, and anything that is not a file or directory. tar follows a
  # symlink member when a later entry writes through it, so a crafted tarball can
  # create files outside the profile directory — verified with a symlink to /tmp
  # plus an entry writing through it.
  [ -n "$PYTHON_BIN" ] || die "python3 is required to validate the archive"
  "$PYTHON_BIN" - "$1" "$PROFILE" <<'PY'
import os
import sys
import tarfile

path, profile = sys.argv[1], sys.argv[2]
try:
    with tarfile.open(path, "r:gz") as archive:
        members = archive.getmembers()
except (tarfile.TarError, OSError) as exc:
    print(f"cannot read archive: {exc}")
    raise SystemExit(1)

problems = []
for member in members:
    parts = [part for part in member.name.split("/") if part not in ("", ".")]
    if member.name.startswith("/") or ".." in parts:
        problems.append(f"unsafe path: {member.name}")
        continue
    if not (member.isfile() or member.isdir()):
        problems.append(f"unsupported member type {member.type!r}: {member.name}")
        continue
    # The extraction uses --strip-components=1, so mirror that here: the path an
    # entry really lands on is parts[1:], and only that path's existing
    # components matter. A directory that already exists inside the profile can
    # be a symlink elsewhere.
    if len(parts) < 2:
        continue
    current = profile
    for part in parts[1:-1]:
        current = os.path.join(current, part)
        if os.path.islink(current):
            problems.append(f"symlinked profile directory in the way: {current}")
            break
        if os.path.exists(current) and not os.path.isdir(current):
            problems.append(f"profile path is not a directory: {current}")
            break
if problems:
    print("\n".join(problems[:10]))
    raise SystemExit(1)
PY
}

cmd_import() {
  local tarball="" yes=0
  while [ $# -gt 0 ]; do
    case "$1" in
      --yes) yes=1; shift ;;
      -*) die "unknown import flag: $1" ;;
      *) tarball="$1"; shift ;;
    esac
  done
  [ "$yes" = 1 ] || die "refusing to import without --yes"
  [ -n "$tarball" ] || die "usage: import <tarball> --yes"
  [ -f "$tarball" ] || die "tarball not found: $tarball"
  if chrome_running_in "$PROFILE"; then
    die "chrome is using $PROFILE — close it before import"
  fi
  case "$PROFILE" in
    *.git|*/.git/*) die "refusing to import into a git path" ;;
  esac
  local problems=""
  if ! problems="$(verify_archive_members "$tarball")"; then
    die "refusing to import $(basename "$tarball"): ${problems:-not a readable gzip tarball}"
  fi
  mkdir -p "$PROFILE"
  # Restore into the profile directory. Does not rm -rf the profile (never wipe).
  tar -C "$PROFILE" --strip-components=1 -xzf "$tarball"
  chmod 700 "$PROFILE"
  log "imported session into $PROFILE"
}

cmd_wrapper() {
  printf '%s\n' "$WRAPPER"
}

cmd="${1:-}"
shift || true
case "$cmd" in
  init) cmd_init "$@" ;;
  status) cmd_status "$@" ;;
  locate) cmd_locate "$@" ;;
  export) cmd_export "$@" ;;
  import) cmd_import "$@" ;;
  wrapper) cmd_wrapper "$@" ;;
  -h|--help|help|"") usage; [ -n "$cmd" ] || exit 2 ;;
  *) die "unknown command: $cmd" ;;
esac
