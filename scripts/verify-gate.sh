#!/bin/sh
# Fail-closed local CI parity gate and tree-bound receipt manager.
# POSIX shell only (zero Python dependencies).
#
# Subcommands:
#   install-hooks
#   check-clean
#   run [--skip-openapi] [--skip-lint] [--skip-cluster] [--write-manifest]
#   write-review --reviewer <id> [--verdict APPROVE] [--summary <text>] [--tree <sha>]
#   write-manifest [--base <ref>] [--output <path>] [--proof-artifacts <csv>]
#   check-manifest [--base <ref>] [--manifest <path>] [--ref <sha>]
#   check-verify [--tree <sha>]
#   check-review [--tree <sha>]
#   check-receipts [--tree <sha>]
set -eu

SECRET_PATTERN='(ghp|gho|ghu|ghs|ghr)_[A-Za-z0-9_]{20,}|github_pat_[A-Za-z0-9_]{20,}|AKIA[0-9A-Z]{16}|-----BEGIN ([A-Z0-9]+ )*PRIVATE KEY( BLOCK)?-----|sk-[A-Za-z0-9]{20,}|xox[baprs]-[A-Za-z0-9-]{10,}|AIza[0-9A-Za-z_-]{35}|glpat-[A-Za-z0-9_-]{20,}'
CONFLICT_PATTERN='^(<{7} |={7}$|>{7} )'

die() {
  printf 'BLOCKED: %s\n' "$*" >&2
  exit 1
}

repo_root() {
  git rev-parse --show-toplevel 2>/dev/null || die "not inside a git repository"
}

receipt_dir() {
  if [ -n "${SLO_GATE_RECEIPT_DIR:-}" ]; then
    printf '%s\n' "$SLO_GATE_RECEIPT_DIR"
    return 0
  fi
  git_dir="$(git rev-parse --git-dir 2>/dev/null)" || die "cannot resolve git dir"
  printf '%s/slo-gate\n' "$git_dir"
}

is_hex40() {
  case "$1" in
    *[!0-9a-fA-F]*|'') return 1 ;;
  esac
  [ "${#1}" -eq 40 ]
}

read_field() {
  file="$1"
  key="$2"
  awk -F= -v k="$key" '$1 == k { print substr($0, length(k) + 2); exit }' "$file"
}

ensure_clean_tree() {
  expected_head="$1"
  status="$(git status --porcelain --untracked-files=all)"
  current_head="$(git rev-parse HEAD 2>/dev/null)" || die "cannot resolve HEAD"
  if [ -n "$status" ]; then
    printf 'BLOCKED: working tree is not clean; commit or stash all changes before running the gate:\n%s\n' "$status" >&2
    exit 1
  fi
  if [ -n "$expected_head" ] && [ "$current_head" != "$expected_head" ]; then
    die "HEAD changed during verification ($expected_head -> $current_head)"
  fi
}

setup_safe_tmpdir() {
  root_real="$(cd "$(repo_root)" || exit 1; pwd -P)"
  if [ -n "${TMPDIR:-}" ]; then
    tmpdir_real=""
    if [ -d "$TMPDIR" ]; then
      tmpdir_real="$(cd "$TMPDIR" || exit 1; pwd -P)"
    fi
    case "$TMPDIR" in
      "$root_real"|"$root_real"/*) inside=1 ;;
      *) inside=0 ;;
    esac
    case "$tmpdir_real" in
      "$root_real"|"$root_real"/*) inside=1 ;;
    esac
    if [ "$inside" -eq 1 ]; then
      SAFE_TMPDIR="$(mktemp -d /tmp/slo-gate-XXXXXX)" || die "cannot create temp dir outside repository"
      export TMPDIR="$SAFE_TMPDIR"
      trap 'rm -rf "$SAFE_TMPDIR"' EXIT
    fi
  fi
}

cmd_install_hooks() {
  root="$(repo_root)"
  cd "$root" || exit 1
  [ -x ".githooks/pre-commit" ] || die ".githooks/pre-commit is missing or not executable"
  [ -x ".githooks/pre-push" ] || die ".githooks/pre-push is missing or not executable"
  git config core.hooksPath .githooks
  configured="$(git config --get core.hooksPath)"
  [ "$configured" = ".githooks" ] || die "failed to set core.hooksPath to .githooks"
  printf 'OK: configured core.hooksPath=%s (pre-commit and pre-push active)\n' "$configured"
}

cmd_check_clean() {
  root="$(repo_root)"
  cd "$root" || exit 1
  status="$(git status --porcelain --untracked-files=all)"
  if [ -n "$status" ]; then
    printf 'BLOCKED: working tree is not clean (git status --porcelain is non-empty); commit code and derived proof artifacts into the same atomic commit SHA before pushing:\n%s\n' "$status" >&2
    exit 1
  fi
  printf 'OK: working tree is clean\n'
}

check_gofmt() {
  command -v gofmt >/dev/null 2>&1 || die "gofmt not found on PATH"
  tmp_list="$(mktemp "${TMPDIR:-/tmp}/slo-gofmt-XXXXXX")"
  if ! git ls-files -z -- '*.go' ':!*.gen.go' ':!*_gen.go' >"$tmp_list"; then
    rm -f "$tmp_list"
    die "could not list tracked Go files"
  fi
  if [ -s "$tmp_list" ]; then
    if ! unformatted="$(xargs -0 gofmt -l <"$tmp_list" 2>&1)"; then
      rm -f "$tmp_list"
      printf 'BLOCKED: gofmt failed:\n%s\n' "$unformatted" >&2
      exit 1
    fi
    if [ -n "$unformatted" ]; then
      rm -f "$tmp_list"
      printf 'BLOCKED: unformatted Go files detected (run gofmt -w):\n%s\n' "$unformatted" >&2
      exit 1
    fi
  fi
  rm -f "$tmp_list"
  printf 'PASS: gofmt\n'
}

check_secrets_and_hygiene() {
  tmp_files="$(mktemp "${TMPDIR:-/tmp}/slo-scan-XXXXXX")"
  if ! git ls-files -z -- \
    ':!.githooks/pre-commit' \
    ':!.githooks/pre-push' \
    ':!scripts/verify-gate.sh' \
    ':!.gitleaks.toml' >"$tmp_files"; then
    rm -f "$tmp_files"
    die "could not list tracked files for secret/hygiene scan"
  fi

  if [ -s "$tmp_files" ]; then
    rc=0
    # shellcheck disable=SC2016
    hits="$(xargs -0 sh -c 'pat="$1"; shift; grc=0; grep -nEI -e "$pat" -- "$@" || grc=$?; case "$grc" in 0) exit 1 ;; 1) exit 0 ;; *) exit 255 ;; esac' _ "$SECRET_PATTERN" <"$tmp_files" 2>&1)" || rc=$?
    case "$rc" in
      0) ;;
      123)
        rm -f "$tmp_files"
        printf 'BLOCKED: potential hardcoded secret detected in tracked files:\n%s\n' "$hits" >&2
        exit 1
        ;;
      *)
        rm -f "$tmp_files"
        printf 'BLOCKED: secret scanner failed (exit %s): %s\n' "$rc" "$hits" >&2
        exit 1
        ;;
    esac

    rc=0
    # shellcheck disable=SC2016
    conflict_hits="$(xargs -0 sh -c 'pat="$1"; shift; grc=0; grep -nEI -e "$pat" -- "$@" || grc=$?; case "$grc" in 0) exit 1 ;; 1) exit 0 ;; *) exit 255 ;; esac' _ "$CONFLICT_PATTERN" <"$tmp_files" 2>&1)" || rc=$?
    case "$rc" in
      0) ;;
      123)
        rm -f "$tmp_files"
        printf 'BLOCKED: unresolved merge conflict markers detected:\n%s\n' "$conflict_hits" >&2
        exit 1
        ;;
      *)
        rm -f "$tmp_files"
        printf 'BLOCKED: conflict marker scanner failed (exit %s): %s\n' "$rc" "$conflict_hits" >&2
        exit 1
        ;;
    esac
  fi
  rm -f "$tmp_files"

  if command -v gitleaks >/dev/null 2>&1; then
    gitleaks detect --source . --no-banner --redact --no-git
    printf 'PASS: gitleaks\n'
  else
    printf 'INFO: gitleaks not installed on PATH; built-in POSIX secret scan passed\n'
  fi

  if [ -x "tools/check-agents-md.sh" ]; then
    tools/check-agents-md.sh
  fi
  if [ -x "tools/check-large-files.sh" ]; then
    tools/check-large-files.sh
  fi
  if [ -x "tools/check-todo-debt.sh" ]; then
    tools/check-todo-debt.sh
  fi
  if [ -f "tools/check-tooling-hygiene.sh" ]; then
    if [ ! -x "tools/check-tooling-hygiene.sh" ]; then
      die "tools/check-tooling-hygiene.sh exists but is not executable (chmod +x)"
    fi
    tools/check-tooling-hygiene.sh
  fi
  if command -v yq >/dev/null 2>&1; then
    if [ -f ".pre-commit-config.yaml" ]; then
      yq '.' .pre-commit-config.yaml >/dev/null
    fi
    for wf in .github/workflows/*.yml; do
      [ -f "$wf" ] || continue
      yq '.' "$wf" >/dev/null
    done
    printf 'PASS: yaml-hygiene\n'
  fi
  printf 'PASS: secret-and-hygiene\n'
}

check_govulncheck() {
  if [ -f "go.mod" ] && grep -q 'golang\.org/x/vuln/cmd/govulncheck' go.mod; then
    go tool govulncheck ./...
    printf 'PASS: govulncheck (go tool)\n'
  elif command -v govulncheck >/dev/null 2>&1; then
    govulncheck ./...
    printf 'PASS: govulncheck\n'
  elif [ "${SLO_GATE_ALLOW_MISSING_GOVULNCHECK:-0}" = "1" ]; then
    printf 'SKIP: govulncheck not installed or configured (SLO_GATE_ALLOW_MISSING_GOVULNCHECK=1)\n'
  else
    die "govulncheck is not installed or configured in go.mod"
  fi
}

run_strict_go_test_subset() {
  label="$1"
  pkg="$2"
  pattern="$3"
  out_file="$(mktemp "${TMPDIR:-/tmp}/slo-proof-XXXXXX")"
  if ! CGO_ENABLED=1 go test -v -race -count=1 "$pkg" -run "$pattern" >"$out_file" 2>&1; then
    cat "$out_file" >&2
    rm -f "$out_file"
    die "domain proof (${label}) failed"
  fi
  if grep -q '\[no tests to run\]' "$out_file"; then
    cat "$out_file" >&2
    rm -f "$out_file"
    die "domain proof (${label}) matched zero tests"
  fi
  if grep -q -- '--- SKIP:' "$out_file"; then
    cat "$out_file" >&2
    rm -f "$out_file"
    die "domain proof (${label}) had skipped tests (skipped=0 required)"
  fi
  rm -f "$out_file"
  printf 'PASS: domain-proof (%s)\n' "$label"
}

check_domain_proof() {
  if [ ! -d "internal/ilb" ] || [ ! -d "internal/bootstrap" ] || [ ! -d "tests" ]; then
    return 0
  fi
  run_strict_go_test_subset "ilb-simulation-determinism" "./internal/ilb" \
    '^Test(SimulatorDeterminism|SimulatorLearningAndSafety|DeterministicRepeat|ScorePoolDeterministicRepeat|ScheduleOptimizedEquivalence)$'
  run_strict_go_test_subset "bootstrap-golden-determinism" "./internal/bootstrap" \
    '^Test(GoldenFixtures|ImportIsDeterministic)$'
  run_strict_go_test_subset "ilb-numeric-boundaries" "./internal/ilb" \
    '^Test(DeterministicNumericBoundaries|ISqrtBoundaries|ScorePoolSingleRoundingBoundary|ScorePoolSaturatedBonus|TopKPerBudgetRefEdgeCases)$'
  run_strict_go_test_subset "contract-timer-byte-boundaries" "./tests" \
    '^Test(LeaseTimerBoundaries|BootstrapByteLimits)$'
  run_strict_go_test_subset "config-schema-fallback-parity" "./internal/bootstrap" \
    '^Test(BootstrapConfigsValidateAgainstSchemas|DefaultPoolFallbackAndPoolMetadataSource|DeploymentContractAcceptsCanonicalBootstrap|LoadBootstrapDir)$'
  run_strict_go_test_subset "contract-schema-hardcode-parity" "./tests" \
    '^Test(BootstrapConfigsValidateAgainstSchemas|OpenAPISchemaParity|ControlSchemaWriteContract|ZeroHardcodeCompliance|CI03ShadowFixtures)$'
  printf 'PASS: domain-proof\n'
}

cmd_run() {
  skip_openapi=0
  skip_lint=0
  skip_cluster=0
  write_manifest=0
  while [ "$#" -gt 0 ]; do
    case "$1" in
      --skip-openapi) skip_openapi=1; shift ;;
      --skip-lint) skip_lint=1; shift ;;
      --skip-cluster) skip_cluster=1; shift ;;
      --write-manifest) write_manifest=1; shift ;;
      *) die "unknown option for run: $1" ;;
    esac
  done

  root="$(repo_root)"
  cd "$root" || exit 1
  setup_safe_tmpdir

  head_sha="$(git rev-parse HEAD 2>/dev/null)" || die "cannot resolve HEAD (commit changes first)"
  tree_sha="$(git rev-parse 'HEAD^{tree}' 2>/dev/null)" || die "cannot resolve HEAD^{tree}"
  branch="$(git symbolic-ref --short HEAD 2>/dev/null || printf 'detached')"
  ensure_clean_tree "$head_sha"

  command -v go >/dev/null 2>&1 || die "go toolchain not found on PATH"

  checks="gofmt,go-vet,go-build,go-test-race,govulncheck,secret-hygiene"

  printf '=== [verify-gate] tree=%s head=%s branch=%s ===\n' "$tree_sha" "$head_sha" "$branch"

  check_gofmt

  go vet ./...
  printf 'PASS: go-vet\n'

  build_tmp="$(mktemp -d "${TMPDIR:-/tmp}/slo-build-XXXXXX")"
  go build -o "${build_tmp}/" ./...
  if [ -d "cmd" ]; then
    CGO_ENABLED=0 go build -o "${build_tmp}/" ./cmd/...
  fi
  rm -rf "$build_tmp"
  printf 'PASS: go-build\n'

  if [ -f "GNUmakefile" ]; then
    make verify-unit-pbt-cov
    checks="${checks},verify-unit-pbt-cov"
  else
    CGO_ENABLED=1 go test -race -count=1 ./...
  fi
  printf 'PASS: go-test-race\n'

  if [ -d "internal/ilb" ] && [ -d "internal/bootstrap" ] && [ -d "tests" ]; then
    check_domain_proof
    checks="${checks},domain-proof"
  fi

  check_govulncheck
  check_secrets_and_hygiene

  if [ -f "GNUmakefile" ]; then
    if [ "$skip_openapi" -eq 0 ]; then
      make verify-openapi
      checks="${checks},verify-openapi"
    fi
    if [ "$skip_lint" -eq 0 ]; then
      make verify-lint
      checks="${checks},verify-lint"
    fi
    if [ "$skip_cluster" -eq 0 ]; then
      if command -v docker >/dev/null 2>&1 && docker info >/dev/null 2>&1; then
        make verify-cluster
        checks="${checks},verify-cluster"
      elif [ "${SLO_GATE_REQUIRE_CLUSTER:-0}" = "1" ]; then
        die "Docker daemon is unavailable and SLO_GATE_REQUIRE_CLUSTER=1"
      else
        printf 'SKIP: verify-cluster (Docker daemon unreachable; set SLO_GATE_REQUIRE_CLUSTER=1 to fail closed)\n'
      fi
    fi
  fi

  ensure_clean_tree "$head_sha"

  rdir="$(receipt_dir)"
  mkdir -p "$rdir"
  tmp_receipt="$(mktemp "${rdir}/verify.receipt.XXXXXX")"
  now_utc="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  cat >"$tmp_receipt" <<EOF
schema_version=1
kind=verify
tree_sha=${tree_sha}
head_sha=${head_sha}
branch=${branch}
timestamp_utc=${now_utc}
checks=${checks}
status=PASS
EOF
  mv "$tmp_receipt" "${rdir}/verify.receipt"
  printf 'OK: wrote tree-bound verification receipt %s/verify.receipt (tree=%s)\n' "$rdir" "$tree_sha"
  if [ "$write_manifest" -eq 1 ]; then
    [ -f "tools/verify-manifest/main.go" ] || die "tools/verify-manifest/main.go is missing"
    go run ./tools/verify-manifest generate --checks "$checks"
  fi
}

cmd_write_review() {
  reviewer=""
  verdict="APPROVE"
  summary=""
  target_tree=""
  while [ "$#" -gt 0 ]; do
    case "$1" in
      --reviewer)
        [ "$#" -ge 2 ] || die "--reviewer requires a value"
        reviewer="$2"
        shift 2
        ;;
      --verdict)
        [ "$#" -ge 2 ] || die "--verdict requires a value"
        verdict="$2"
        shift 2
        ;;
      --summary)
        [ "$#" -ge 2 ] || die "--summary requires a value"
        summary="$2"
        shift 2
        ;;
      --tree)
        [ "$#" -ge 2 ] || die "--tree requires a value"
        target_tree="$2"
        shift 2
        ;;
      *) die "unknown option for write-review: $1" ;;
    esac
  done

  root="$(repo_root)"
  cd "$root" || exit 1

  [ -n "$reviewer" ] || die "--reviewer is required (independent reviewer identity)"
  case "$reviewer" in
    none|skip|self-skip) die "invalid reviewer identity: $reviewer" ;;
  esac
  [ "$verdict" = "APPROVE" ] || die "review receipt verdict must be APPROVE (got: $verdict)"

  head_sha="$(git rev-parse HEAD 2>/dev/null)" || die "cannot resolve HEAD"
  if [ -z "$target_tree" ]; then
    ensure_clean_tree "$head_sha"
    target_tree="$(git rev-parse 'HEAD^{tree}' 2>/dev/null)" || die "cannot resolve HEAD^{tree}"
  fi
  is_hex40 "$target_tree" || die "invalid tree SHA: $target_tree"

  rdir="$(receipt_dir)"
  mkdir -p "$rdir"
  tmp_receipt="$(mktemp "${rdir}/review.receipt.XXXXXX")"
  now_utc="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  clean_summary="$(printf '%s' "$summary" | tr '\r\n' '  ')"
  cat >"$tmp_receipt" <<EOF
schema_version=1
kind=review
tree_sha=${target_tree}
head_sha=${head_sha}
reviewer=${reviewer}
verdict=${verdict}
timestamp_utc=${now_utc}
summary=${clean_summary}
EOF
  mv "$tmp_receipt" "${rdir}/review.receipt"
  printf 'OK: wrote tree-bound review receipt %s/review.receipt (tree=%s reviewer=%s)\n' "$rdir" "$target_tree" "$reviewer"
}

resolve_target_tree() {
  target_tree=""
  while [ "$#" -gt 0 ]; do
    case "$1" in
      --tree)
        [ "$#" -ge 2 ] || die "--tree requires a value"
        target_tree="$2"
        shift 2
        ;;
      *) die "unknown option: $1" ;;
    esac
  done
  if [ -z "$target_tree" ]; then
    target_tree="$(git rev-parse 'HEAD^{tree}' 2>/dev/null)" || die "cannot resolve HEAD^{tree}"
  fi
  is_hex40 "$target_tree" || die "invalid target tree SHA: $target_tree"
  printf '%s\n' "$target_tree"
}

validate_verify_receipt() {
  target_tree="$1"
  rdir="$(receipt_dir)"
  file="${rdir}/verify.receipt"
  if [ ! -f "$file" ] || [ ! -s "$file" ]; then
    die "missing verification receipt (${file}) for tree ${target_tree}; run 'make verify-gate'"
  fi
  schema="$(read_field "$file" schema_version)"
  kind="$(read_field "$file" kind)"
  status="$(read_field "$file" status)"
  got_tree="$(read_field "$file" tree_sha)"
  [ "$schema" = "1" ] || die "invalid verify receipt schema_version=${schema:-<empty>}"
  [ "$kind" = "verify" ] || die "invalid verify receipt kind=${kind:-<empty>}"
  [ "$status" = "PASS" ] || die "verify receipt status is not PASS (${status:-<empty>})"
  is_hex40 "$got_tree" || die "verify receipt has malformed tree_sha=${got_tree:-<empty>}"
  if [ "$got_tree" != "$target_tree" ]; then
    die "stale verification receipt: receipt tree_sha=${got_tree} != pushed tree=${target_tree}; re-run 'make verify-gate'"
  fi
  printf 'OK: verify.receipt matches tree %s\n' "$target_tree"
}

validate_review_receipt() {
  target_tree="$1"
  rdir="$(receipt_dir)"
  file="${rdir}/review.receipt"
  if [ ! -f "$file" ] || [ ! -s "$file" ]; then
    die "missing independent pre-push review receipt (${file}) for tree ${target_tree}; run 'make review-receipt REVIEWER=<name>'"
  fi
  schema="$(read_field "$file" schema_version)"
  kind="$(read_field "$file" kind)"
  verdict="$(read_field "$file" verdict)"
  reviewer="$(read_field "$file" reviewer)"
  got_tree="$(read_field "$file" tree_sha)"
  [ "$schema" = "1" ] || die "invalid review receipt schema_version=${schema:-<empty>}"
  [ "$kind" = "review" ] || die "invalid review receipt kind=${kind:-<empty>}"
  [ "$verdict" = "APPROVE" ] || die "review receipt verdict is not APPROVE (${verdict:-<empty>})"
  [ -n "$reviewer" ] || die "review receipt is missing reviewer identity"
  case "$reviewer" in
    none|skip|self-skip) die "review receipt has invalid reviewer identity: $reviewer" ;;
  esac
  is_hex40 "$got_tree" || die "review receipt has malformed tree_sha=${got_tree:-<empty>}"
  if [ "$got_tree" != "$target_tree" ]; then
    die "stale review receipt: receipt tree_sha=${got_tree} != pushed tree=${target_tree}; complete review and re-run 'make review-receipt REVIEWER=<name>'"
  fi
  printf 'OK: review.receipt matches tree %s (reviewer=%s)\n' "$target_tree" "$reviewer"
}

cmd_check_verify() {
  target_tree="$(resolve_target_tree "$@")"
  validate_verify_receipt "$target_tree"
}

cmd_check_review() {
  target_tree="$(resolve_target_tree "$@")"
  validate_review_receipt "$target_tree"
}

cmd_check_receipts() {
  target_tree="$(resolve_target_tree "$@")"
  validate_verify_receipt "$target_tree"
  validate_review_receipt "$target_tree"
}

cmd_write_manifest() {
  root="$(repo_root)"
  cd "$root" || exit 1
  [ -f "tools/verify-manifest/main.go" ] || die "tools/verify-manifest/main.go is missing"
  target_tree="$(git rev-parse 'HEAD^{tree}' 2>/dev/null)" || die "cannot resolve HEAD^{tree}"
  validate_verify_receipt "$target_tree" >/dev/null
  rdir="$(receipt_dir)"
  checks="$(read_field "${rdir}/verify.receipt" checks)"
  [ -n "$checks" ] || checks="verify-gate"
  go run ./tools/verify-manifest generate --checks "$checks" "$@"
}

cmd_check_manifest() {
  root="$(repo_root)"
  cd "$root" || exit 1
  [ -f "tools/verify-manifest/main.go" ] || die "tools/verify-manifest/main.go is missing"
  go run ./tools/verify-manifest verify "$@"
}

subcmd="${1:-}"
[ -n "$subcmd" ] || die "usage: $0 <install-hooks|check-clean|run|write-review|write-manifest|check-manifest|check-verify|check-review|check-receipts> [args...]"
shift

case "$subcmd" in
  install-hooks) cmd_install_hooks "$@" ;;
  check-clean) cmd_check_clean "$@" ;;
  run) cmd_run "$@" ;;
  write-review) cmd_write_review "$@" ;;
  write-manifest) cmd_write_manifest "$@" ;;
  check-manifest) cmd_check_manifest "$@" ;;
  check-verify) cmd_check_verify "$@" ;;
  check-review) cmd_check_review "$@" ;;
  check-receipts) cmd_check_receipts "$@" ;;
  *) die "unknown subcommand: $subcmd" ;;
esac
