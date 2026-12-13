#!/usr/bin/env bash
# verify-smoke.sh — end-to-end smoke proof for verify-chef-orchestrator.
#
# Builds the four cmd/ binaries into an isolated dir, runs doctor probes,
# drives the chef-server --planes / bare-binary contract matrix, lints the
# three OpenAPI specs with vacuum, and optionally runs the race unit slice.
# Also runs the four local structural hygiene scripts by default.
# Every command's stdout/stderr/exit code is appended to smoke-proof.log.
#
# Env overrides:
#   VERIFY_EVIDENCE_DIR  evidence dir   (default: <repo>/runtime/verify-evidence)
#   VERIFY_BIN_DIR       bin dir        (default: fresh mktemp -d, removed on exit)
#   VERIFY_SMOKE_UNIT    1|0            (default: 1 — run go test -race slice)
#   VERIFY_SMOKE_VACUUM  1|0            (default: 1 — run vacuum lint per spec)
#   VERIFY_SMOKE_HYGIENE 1|0            (default: 1 — local hygiene scripts)
#   KEEP_BIN             1              keep the mktemp bin dir for debugging
#
# Exit code: 0 = every assertion passed, 1 = at least one failed.
set -euo pipefail

# chef-server only validates --planes and exits when no listen address is set;
# an inherited CHEF_LISTEN_ADDR would start the /healthz listener instead and
# hang every "exit 0" probe below.
unset CHEF_LISTEN_ADDR

REPO_ROOT="$(git rev-parse --show-toplevel)"
cd "$REPO_ROOT"

RUN_ID="$(date -u +%Y%m%dT%H%M%SZ)-$$"
EVIDENCE_DIR="$(mkdir -p "${VERIFY_EVIDENCE_DIR:-$REPO_ROOT/runtime/verify-evidence}" && cd "${VERIFY_EVIDENCE_DIR:-$REPO_ROOT/runtime/verify-evidence}" && pwd)"
LOG="$EVIDENCE_DIR/smoke-proof.log"
HEAD_SHA="$(git rev-parse HEAD)"

if [ -n "${VERIFY_BIN_DIR:-}" ]; then
	BIN_DIR="$VERIFY_BIN_DIR"
	CREATED_BIN=0
else
	BIN_DIR="$(mktemp -d /tmp/chef-verify-bin.XXXXXX)"
	CREATED_BIN=1
fi
mkdir -p "$BIN_DIR"

UNIT="${VERIFY_SMOKE_UNIT:-1}"
VACUUM="${VERIFY_SMOKE_VACUUM:-1}"
HYGIENE="${VERIFY_SMOKE_HYGIENE:-1}"
KEEP_BIN="${KEEP_BIN:-0}"

pass=0
fail=0

log() { printf '%s\n' "$*" | tee -a "$LOG"; }

cleanup() {
	if [ "$CREATED_BIN" = 1 ] && [ "$KEEP_BIN" != 1 ] && [ -n "$BIN_DIR" ]; then
		rm -rf "$BIN_DIR"
		log "cleanup: removed bin dir $BIN_DIR"
	fi
}
trap cleanup EXIT

# drive <label> <want_rc> <want_stderr> <cmd...>
#   want_stderr: '-' = don't check, 'EMPTY' = require empty stdout+stderr,
#                otherwise a fixed substring that must appear in stderr.
drive() {
	local label="$1" want_rc="$2" want_err="$3"
	shift 3
	local out err rc
	out="$(mktemp)"
	err="$(mktemp)"
	set +e
	"$@" >"$out" 2>"$err"
	rc=$?
	set -e
	{
		echo
		echo "### $label"
		echo "\$ $*"
		echo "exit=$rc (want $want_rc)"
		echo "-- stdout --"
		cat "$out"
		echo "-- stderr --"
		cat "$err"
	} | tee -a "$LOG"
	local ok=1
	if [ "$rc" != "$want_rc" ]; then
		ok=0
	fi
	case "$want_err" in
	-)
		;;
	EMPTY)
		[ ! -s "$out" ] && [ ! -s "$err" ] || ok=0
		;;
	*)
		grep -qF "$want_err" "$err" || ok=0
		;;
	esac
	if [ "$ok" = 1 ]; then
		pass=$((pass + 1))
		echo "PASS $label" | tee -a "$LOG"
	else
		fail=$((fail + 1))
		echo "FAIL $label" | tee -a "$LOG"
	fi
	rm -f "$out" "$err"
}

# doctor <label> <cmd...> — like drive but expects rc 0 and no stderr contract.
doctor() {
	drive "$1" 0 - "${@:2}"
}

{
	echo "========================================"
	echo "verify-chef-orchestrator smoke proof"
	echo "run_id=$RUN_ID"
	echo "date=$(date -u +%Y-%m-%dT%H:%M:%SZ)"
	echo "repo_root=$REPO_ROOT"
	echo "head=$HEAD_SHA"
	echo "go=$(go version)"
	echo "host=$(uname -srm)"
	echo "bin_dir=$BIN_DIR"
	echo "evidence_dir=$EVIDENCE_DIR"
	echo "git_status:"
	git status --porcelain | sed 's/^/  /'
	echo "========================================"
} | tee -a "$LOG"

# --- Launch ---------------------------------------------------------------
doctor "launch: build four binaries (CGO_ENABLED=0)" \
	env CGO_ENABLED=0 go build -o "$BIN_DIR" ./cmd/...

# --- Doctor ---------------------------------------------------------------
for b in chef-server chef-runner chef-bridge chef-cli; do
	doctor "doctor: $b exists and is executable" test -x "$BIN_DIR/$b"
done

go version -m "$BIN_DIR/chef-server" >"$EVIDENCE_DIR/buildinfo-chef-server.txt" 2>&1 || true
{
	echo
	echo "### doctor: go version -m chef-server"
	cat "$EVIDENCE_DIR/buildinfo-chef-server.txt"
} | tee -a "$LOG"

drive "doctor: CGO_ENABLED=0 build stamp" 0 - grep -q 'CGO_ENABLED=0' \
	"$EVIDENCE_DIR/buildinfo-chef-server.txt"
drive "doctor: vcs.revision == HEAD" 0 - grep -qF "vcs.revision=$HEAD_SHA" \
	"$EVIDENCE_DIR/buildinfo-chef-server.txt"
HOST_ARCH="$(go env GOHOSTARCH)"
drive "doctor: GOARCH matches host" 0 - grep -qF "GOARCH=$HOST_ARCH" \
	"$EVIDENCE_DIR/buildinfo-chef-server.txt"

# --- Drive: chef-server planes contract ------------------------------------
drive "planes: default (no flag)" 0 EMPTY "$BIN_DIR/chef-server"
drive "planes: explicit full set" 0 EMPTY "$BIN_DIR/chef-server" --planes=control,node,telemetry
drive "planes: subset" 0 EMPTY "$BIN_DIR/chef-server" --planes=control
drive "planes: reorder" 0 EMPTY "$BIN_DIR/chef-server" --planes=telemetry,control,node
drive "planes: space-separated value" 0 EMPTY "$BIN_DIR/chef-server" --planes control
drive "planes: single-dash form" 0 EMPTY "$BIN_DIR/chef-server" -planes=telemetry
drive "planes: repeated flag last-wins" 0 EMPTY "$BIN_DIR/chef-server" --planes control --planes node
drive "planes: unknown plane" 1 'unknown plane "bogus"' "$BIN_DIR/chef-server" --planes=bogus
drive "planes: duplicate plane" 1 'duplicate plane "control"' "$BIN_DIR/chef-server" --planes=control,control
drive "planes: empty value" 1 'unknown plane ""' "$BIN_DIR/chef-server" --planes=
drive "planes: trailing positional arg" 1 'unexpected arguments: [node]' "$BIN_DIR/chef-server" --planes control node
drive "planes: --help exits 1" 1 'flag: help requested' "$BIN_DIR/chef-server" --help

# --- Drive: CLI usage ---------------------------------------------------
drive "usage: chef-runner requires action" 2 "an action flag is required" "$BIN_DIR/chef-runner"
drive "usage: chef-bridge no-arg usage" 1 'Usage:' "$BIN_DIR/chef-bridge"
drive "usage: chef-cli no-arg usage" 1 'Usage:' "$BIN_DIR/chef-cli"

# --- Drive: openapi-contract slice ------------------------------------------
if [ "$VACUUM" = 1 ]; then
	for spec in api/openapi/*-v1.yaml; do
		doctor "openapi: vacuum lint $spec" \
			go tool vacuum lint -d -e -r api/vacuum-ruleset.yaml "$spec"
	done
fi

# --- Drive: unit/contract slice ---------------------------------------------
if [ "$UNIT" = 1 ]; then
	doctor "unit: go test -race ./..." \
		env CGO_ENABLED=1 go test -race -count=1 ./...
fi

# --- Drive: structural hygiene slice ---------------------------------------
if [ "$HYGIENE" = 1 ]; then
	for gate in tools/check-agent-skills.sh tools/check-agents-md.sh tools/check-large-files.sh tools/check-todo-debt.sh; do
		doctor "hygiene: $gate" "$gate"
	done
fi

# --- Summary -----------------------------------------------------------------
{
	echo
	echo "========================================"
	echo "smoke-proof summary: PASS=$pass FAIL=$fail"
	echo "log=$LOG"
	echo "bin_dir=$BIN_DIR (removed on exit unless KEEP_BIN=1 or VERIFY_BIN_DIR set)"
	echo "========================================"
} | tee -a "$LOG"

[ "$fail" = 0 ]
