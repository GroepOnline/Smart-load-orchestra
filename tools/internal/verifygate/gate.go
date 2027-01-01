package verifygate

import (
	"errors"
	"fmt"
	"github.com/GroepOnline/Smart-load-orchestra/internal/clock"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
)

// Run executes a verify-gate subcommand and returns an exit code.
func Run(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		return blocked(stderr, "usage: verify-gate <install-hooks|check-clean|run|write-review|write-manifest|check-manifest|check-verify|check-review|check-receipts> [args...]")
	}
	subcmd, rest := args[0], args[1:]
	var err error
	switch subcmd {
	case "install-hooks":
		err = cmdInstallHooks(stdout)
	case "check-clean":
		err = cmdCheckClean(stdout)
	case "run":
		err = cmdRun(rest, stdout, stderr)
	case "write-review":
		err = cmdWriteReview(rest, stdout)
	case "write-manifest":
		err = cmdWriteManifest(rest, stdout, stderr)
	case "check-manifest":
		err = cmdCheckManifest(rest, stdout, stderr)
	case "check-verify":
		err = cmdCheckReceipt(rest, true, false, stdout)
	case "check-review":
		err = cmdCheckReceipt(rest, false, true, stdout)
	case "check-receipts":
		err = cmdCheckReceipt(rest, true, true, stdout)
	default:
		err = fmt.Errorf("unknown subcommand: %s", subcmd)
	}
	if err != nil {
		return blocked(stderr, err.Error())
	}
	return 0
}

func blocked(stderr io.Writer, msg string) int {
	_, _ = fmt.Fprintf(stderr, "BLOCKED: %s\n", msg)
	return 1
}

func repoRoot() (string, error) {
	out, err := gitOutput("", "rev-parse", "--show-toplevel")
	if err != nil {
		return "", errors.New("not inside a git repository")
	}
	return out, nil
}

func cmdInstallHooks(stdout io.Writer) error {
	root, err := repoRoot()
	if err != nil {
		return err
	}
	if !isExecutable(filepath.Join(root, ".githooks", "pre-commit")) {
		return errors.New(".githooks/pre-commit is missing or not executable")
	}
	if !isExecutable(filepath.Join(root, ".githooks", "pre-push")) {
		return errors.New(".githooks/pre-push is missing or not executable")
	}
	if _, err := gitOutput(root, "config", "core.hooksPath", ".githooks"); err != nil {
		return fmt.Errorf("git config core.hooksPath: %w", err)
	}
	configured, err := gitOutput(root, "config", "--get", "core.hooksPath")
	if err != nil || configured != ".githooks" {
		return errors.New("failed to set core.hooksPath to .githooks")
	}
	_, _ = fmt.Fprintf(stdout, "OK: configured core.hooksPath=%s (pre-commit and pre-push active)\n", configured)
	return nil
}

func cmdCheckClean(stdout io.Writer) error {
	root, err := repoRoot()
	if err != nil {
		return err
	}
	status, err := gitOutput(root, "status", "--porcelain", "--untracked-files=all")
	if err != nil {
		return fmt.Errorf("git status failed: %w", err)
	}
	if status != "" {
		return fmt.Errorf("working tree is not clean (git status --porcelain is non-empty); commit code and derived proof artifacts into the same atomic commit SHA before pushing:\n%s", status)
	}
	_, _ = fmt.Fprintln(stdout, "OK: working tree is clean")
	return nil
}

type runOptions struct {
	skipOpenAPI   bool
	skipLint      bool
	skipCluster   bool
	writeManifest bool
}

func parseRunOptions(args []string) (runOptions, error) {
	var opts runOptions
	for _, arg := range args {
		switch arg {
		case "--skip-openapi":
			opts.skipOpenAPI = true
		case "--skip-lint":
			opts.skipLint = true
		case "--skip-cluster":
			opts.skipCluster = true
		case "--write-manifest":
			opts.writeManifest = true
		default:
			return opts, fmt.Errorf("unknown option for run: %s", arg)
		}
	}
	return opts, nil
}

func cmdRun(args []string, stdout, stderr io.Writer) error {
	opts, err := parseRunOptions(args)
	if err != nil {
		return err
	}
	root, err := repoRoot()
	if err != nil {
		return err
	}
	safeTmp, cleanupTmp, err := setupSafeTmpdir(root)
	if err != nil {
		return err
	}
	defer cleanupTmp()
	env := envWithTmpdir(safeTmp)

	headSHA, treeSHA, branch, err := resolveGitMetadata(root)
	if err != nil {
		return err
	}
	if err := ensureCleanTree(root, headSHA); err != nil {
		return err
	}
	if _, err := exec.LookPath("go"); err != nil {
		return errors.New("go toolchain not found on PATH")
	}

	_, _ = fmt.Fprintf(stdout, "=== [verify-gate] tree=%s head=%s branch=%s ===\n", treeSHA, headSHA, branch)
	checks, err := executeGateChecks(root, env, opts, stdout, stderr)
	if err != nil {
		return err
	}
	if err := ensureCleanTree(root, headSHA); err != nil {
		return err
	}
	rdir, err := receiptDir(root)
	if err != nil {
		return err
	}
	if err := WriteVerifyReceipt(rdir, treeSHA, headSHA, branch, checks, clock.Now()); err != nil {
		return err
	}
	_, _ = fmt.Fprintf(stdout, "OK: wrote tree-bound verification receipt %s/verify.receipt (tree=%s)\n", rdir, treeSHA)
	if opts.writeManifest {
		if !isFilePath(filepath.Join(root, "tools/verify-manifest/main.go")) {
			return errors.New("tools/verify-manifest/main.go is missing")
		}
		return runStreaming(root, env, stdout, stderr, "go", "run", "./tools/verify-manifest", "generate", "--checks", checks)
	}
	return nil
}

func executeGateChecks(root string, env []string, opts runOptions, stdout, stderr io.Writer) (string, error) {
	checks := []string{"gofmt", "go-vet", "go-build"}
	if err := checkGofmt(root, env, stdout); err != nil {
		return "", err
	}
	if err := runGoVet(root, env, stdout, stderr); err != nil {
		return "", err
	}
	if err := runGoBuilds(root, env, stdout, stderr); err != nil {
		return "", err
	}
	hasMakefile := isFilePath(filepath.Join(root, "GNUmakefile"))
	unitCheck, err := runUnitChecks(root, env, hasMakefile, stdout, stderr)
	if err != nil {
		return "", err
	}
	checks = append(checks, unitCheck)

	if hasAnyDomainProofDir(root) {
		if err := checkDomainProof(root, env, stdout, stderr); err != nil {
			return "", err
		}
		checks = append(checks, "domain-proof")
	}
	if ran, err := runILBAutoresearch(root, env, stdout, stderr); err != nil {
		return "", err
	} else if ran {
		checks = append(checks, "ilb-autoresearch")
	}
	if err := checkGovulncheck(root, env, stdout, stderr); err != nil {
		return "", err
	}
	checks = append(checks, "govulncheck")
	if err := checkSecretsAndHygiene(root, env, stdout, stderr); err != nil {
		return "", err
	}
	checks = append(checks, "secret-hygiene")
	if hasMakefile {
		extra, err := runMakefilePhases(root, env, opts, stdout, stderr)
		if err != nil {
			return "", err
		}
		checks = append(checks, extra...)
	} else if ran, err := runTSSDKDirect(root, env, stdout, stderr); err != nil {
		return "", err
	} else if ran {
		checks = append(checks, "verify-ts-sdk")
	}
	return strings.Join(checks, ","), nil
}

func runUnitChecks(root string, env []string, hasMakefile bool, stdout, stderr io.Writer) (string, error) {
	if hasMakefile {
		if err := runStreaming(root, env, stdout, stderr, "make", "verify-unit-pbt-cov"); err != nil {
			return "", fmt.Errorf("make verify-unit-pbt-cov failed: %w", err)
		}
		_, _ = fmt.Fprintln(stdout, "PASS: verify-unit-pbt-cov")
		return "verify-unit-pbt-cov", nil
	}
	cgoEnv := append(append([]string{}, env...), "CGO_ENABLED=1")
	if err := runStreaming(root, cgoEnv, stdout, stderr, "go", "test", "-race", "-count=1", "./..."); err != nil {
		return "", fmt.Errorf("go test -race failed: %w", err)
	}
	_, _ = fmt.Fprintln(stdout, "PASS: go-test-race")
	return "go-test-race", nil
}

func runILBAutoresearch(root string, env []string, stdout, stderr io.Writer) (bool, error) {
	hasTool := isDirPath(filepath.Join(root, "tools/ilb-autoresearch"))
	hasBaseline := isFilePath(filepath.Join(root, "configs/ilb-autoresearch-baseline.jsonl"))
	if !hasTool && !hasBaseline {
		return false, nil
	}
	if !hasTool || !hasBaseline {
		return false, errors.New("ilb-autoresearch requires both tools/ilb-autoresearch and configs/ilb-autoresearch-baseline.jsonl")
	}
	if err := runStreaming(root, env, stdout, stderr, "go", "run", "./tools/ilb-autoresearch", "--deterministic-only", "--baseline", "configs/ilb-autoresearch-baseline.jsonl"); err != nil {
		return false, fmt.Errorf("ilb-autoresearch failed: %w", err)
	}
	_, _ = fmt.Fprintln(stdout, "PASS: ilb-autoresearch")
	return true, nil
}

func runGoVet(root string, env []string, stdout, stderr io.Writer) error {
	if err := runStreaming(root, env, stdout, stderr, "go", "vet", "./..."); err != nil {
		return fmt.Errorf("go vet failed: %w", err)
	}
	for _, rel := range []string{"third_party/auth-go", "third_party/status-go"} {
		modDir := filepath.Join(root, filepath.FromSlash(rel))
		if isFilePath(filepath.Join(modDir, "go.mod")) {
			if err := runStreaming(modDir, env, stdout, stderr, "go", "vet", "./..."); err != nil {
				return fmt.Errorf("go vet (%s) failed: %w", rel, err)
			}
		}
	}
	_, _ = fmt.Fprintln(stdout, "PASS: go-vet")
	return nil
}

func runGoBuilds(root string, env []string, stdout, stderr io.Writer) error {
	buildTmp, err := os.MkdirTemp("", "slo-build-*")
	if err != nil {
		return fmt.Errorf("create build temp dir: %w", err)
	}
	defer func() { _ = os.RemoveAll(buildTmp) }()
	outDir := buildTmp + string(filepath.Separator)
	if err := runStreaming(root, env, stdout, stderr, "go", "build", "-o", outDir, "./..."); err != nil {
		return fmt.Errorf("go build ./... failed: %w", err)
	}
	if isDirPath(filepath.Join(root, "cmd")) {
		noCgo := append(append([]string{}, env...), "CGO_ENABLED=0")
		if err := runStreaming(root, noCgo, stdout, stderr, "go", "build", "-o", outDir, "./cmd/..."); err != nil {
			return fmt.Errorf("go build ./cmd/... failed: %w", err)
		}
	}
	_, _ = fmt.Fprintln(stdout, "PASS: go-build")
	return nil
}

func runMakefilePhases(root string, env []string, opts runOptions, stdout, stderr io.Writer) ([]string, error) {
	var extra []string
	if !opts.skipOpenAPI {
		if err := runStreaming(root, env, stdout, stderr, "make", "verify-openapi"); err != nil {
			return nil, fmt.Errorf("make verify-openapi failed: %w", err)
		}
		extra = append(extra, "verify-openapi")
	}
	if !opts.skipLint {
		if err := runStreaming(root, env, stdout, stderr, "make", "verify-lint"); err != nil {
			return nil, fmt.Errorf("make verify-lint failed: %w", err)
		}
		extra = append(extra, "verify-lint")
	}
	makefilePath := filepath.Join(root, "GNUmakefile")
	sdkDir := filepath.Join(root, "packages/orchestra-sdk")
	sdkManifest := filepath.Join(sdkDir, "package.json")
	if isFilePath(makefilePath) && (isDirPath(sdkDir) || makefileHasTarget(makefilePath, "verify-ts-sdk")) {
		if !isFilePath(sdkManifest) {
			return nil, errors.New("packages/orchestra-sdk/package.json is required for verify-ts-sdk")
		}
		if err := runStreaming(root, env, stdout, stderr, "make", "verify-ts-sdk"); err != nil {
			return nil, fmt.Errorf("make verify-ts-sdk failed: %w", err)
		}
		extra = append(extra, "verify-ts-sdk")
		_, _ = fmt.Fprintln(stdout, "PASS: verify-ts-sdk")
	}
	if !opts.skipCluster {
		if dockerReachable(env) {
			if err := runStreaming(root, env, stdout, stderr, "make", "verify-cluster"); err != nil {
				return nil, fmt.Errorf("make verify-cluster failed: %w", err)
			}
			extra = append(extra, "verify-cluster")
		} else if os.Getenv("SLO_GATE_REQUIRE_CLUSTER") == "1" {
			return nil, errors.New("docker daemon is unavailable and SLO_GATE_REQUIRE_CLUSTER=1")
		} else {
			_, _ = fmt.Fprintln(stdout, "SKIP: verify-cluster (Docker daemon unreachable; set SLO_GATE_REQUIRE_CLUSTER=1 to fail closed)")
		}
	}
	return extra, nil
}

func cmdWriteReview(args []string, stdout io.Writer) error {
	reviewer, verdict, summary, targetTree, err := parseWriteReviewArgs(args)
	if err != nil {
		return err
	}
	root, err := repoRoot()
	if err != nil {
		return err
	}
	if reviewer == "" {
		return errors.New("--reviewer is required (independent reviewer identity)")
	}
	if _, bad := invalidReviewers[reviewer]; bad {
		return fmt.Errorf("invalid reviewer identity: %s", reviewer)
	}
	if verdict != "APPROVE" {
		return fmt.Errorf("review receipt verdict must be APPROVE (got: %s)", verdict)
	}
	headSHA, err := gitOutput(root, "rev-parse", "HEAD")
	if err != nil {
		return errors.New("cannot resolve HEAD")
	}
	if targetTree == "" {
		if err := ensureCleanTree(root, headSHA); err != nil {
			return err
		}
		targetTree, err = gitOutput(root, "rev-parse", "HEAD^{tree}")
		if err != nil {
			return errors.New("cannot resolve HEAD^{tree}")
		}
	}
	if !isHex40(targetTree) {
		return fmt.Errorf("invalid tree SHA: %s", targetTree)
	}
	rdir, err := receiptDir(root)
	if err != nil {
		return err
	}
	if err := WriteReviewReceipt(rdir, targetTree, headSHA, reviewer, verdict, summary, clock.Now()); err != nil {
		return err
	}
	_, _ = fmt.Fprintf(stdout, "OK: wrote tree-bound review receipt %s/review.receipt (tree=%s reviewer=%s)\n", rdir, targetTree, reviewer)
	return nil
}

func parseWriteReviewArgs(args []string) (string, string, string, string, error) {
	var reviewer, summary, targetTree string
	verdict := "APPROVE"
	for i := 0; i < len(args); i++ {
		switch args[i] {
		case "--reviewer", "--verdict", "--summary", "--tree":
			flag := args[i]
			if i+1 >= len(args) {
				return "", "", "", "", fmt.Errorf("%s requires a value", flag)
			}
			i++
			val := args[i] //nolint:gosec // slice index bounds checked on preceding line
			switch flag {
			case "--reviewer":
				reviewer = val
			case "--verdict":
				verdict = val
			case "--summary":
				summary = val
			case "--tree":
				targetTree = val
			}
		default:
			return "", "", "", "", fmt.Errorf("unknown option for write-review: %s", args[i])
		}
	}
	return reviewer, verdict, summary, targetTree, nil
}

func cmdCheckReceipt(args []string, checkVerify, checkReview bool, stdout io.Writer) error {
	root, err := repoRoot()
	if err != nil {
		return err
	}
	targetTree, err := resolveTargetTree(root, args)
	if err != nil {
		return err
	}
	rdir, err := receiptDir(root)
	if err != nil {
		return err
	}
	if checkVerify {
		if err := ValidateVerifyReceipt(rdir, targetTree, stdout); err != nil {
			return err
		}
	}
	if checkReview {
		if err := ValidateReviewReceipt(rdir, targetTree, stdout); err != nil {
			return err
		}
	}
	return nil
}

func resolveTargetTree(root string, args []string) (string, error) {
	var targetTree string
	for i := 0; i < len(args); i++ {
		if args[i] != "--tree" {
			return "", fmt.Errorf("unknown option: %s", args[i])
		}
		if i+1 >= len(args) {
			return "", errors.New("--tree requires a value")
		}
		i++
		targetTree = args[i] //nolint:gosec // slice index bounds checked on preceding line
	}
	if targetTree == "" {
		var err error
		targetTree, err = gitOutput(root, "rev-parse", "HEAD^{tree}")
		if err != nil {
			return "", errors.New("cannot resolve HEAD^{tree}")
		}
	}
	if !isHex40(targetTree) {
		return "", fmt.Errorf("invalid target tree SHA: %s", targetTree)
	}
	return targetTree, nil
}

func cmdWriteManifest(args []string, stdout, stderr io.Writer) error {
	root, err := repoRoot()
	if err != nil {
		return err
	}
	if !isFilePath(filepath.Join(root, "tools/verify-manifest/main.go")) {
		return errors.New("tools/verify-manifest/main.go is missing")
	}
	targetTree, err := gitOutput(root, "rev-parse", "HEAD^{tree}")
	if err != nil {
		return errors.New("cannot resolve HEAD^{tree}")
	}
	rdir, err := receiptDir(root)
	if err != nil {
		return err
	}
	if err := ValidateVerifyReceipt(rdir, targetTree, nil); err != nil {
		return err
	}
	checks, _ := readField(filepath.Join(rdir, "verify.receipt"), "checks")
	if checks == "" {
		checks = "verify-gate"
	}
	cmdArgs := append([]string{"run", "./tools/verify-manifest", "generate", "--checks", checks}, args...)
	return runStreaming(root, os.Environ(), stdout, stderr, "go", cmdArgs...)
}

func cmdCheckManifest(args []string, stdout, stderr io.Writer) error {
	root, err := repoRoot()
	if err != nil {
		return err
	}
	if !isFilePath(filepath.Join(root, "tools/verify-manifest/main.go")) {
		return errors.New("tools/verify-manifest/main.go is missing")
	}
	cmdArgs := append([]string{"run", "./tools/verify-manifest", "verify"}, args...)
	return runStreaming(root, os.Environ(), stdout, stderr, "go", cmdArgs...)
}
