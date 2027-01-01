package verifygate

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"

	"go.yaml.in/yaml/v3"
)

var (
	secretPattern        = regexp.MustCompile(`(ghp|gho|ghu|ghs|ghr)_[A-Za-z0-9_]{20,}|github_pat_[A-Za-z0-9_]{20,}|AKIA[0-9A-Z]{16}|sk-[A-Za-z0-9]{20,}|xox[baprs]-[A-Za-z0-9-]{10,}|AIza[0-9A-Za-z_-]{35}|glpat-[A-Za-z0-9_-]{20,}`)
	pemPrivateKeyBegin   = regexp.MustCompile(`-----BEGIN ([A-Z0-9]+ )*PRIVATE KEY( BLOCK)?-----`)
	pemPrivateKeyEnd     = regexp.MustCompile(`-----END ([A-Z0-9]+ )*PRIVATE KEY( BLOCK)?-----`)
	pemArmorHeaderLine   = regexp.MustCompile(`^[A-Za-z0-9-]+:\s*`)
	pemBase64PayloadLine = regexp.MustCompile(`^[A-Za-z0-9+/]{16,}={0,2}$`)
	pemEscapedNewlines   = strings.NewReplacer(`\r\n`, "\n", `\n`, "\n", `\r`, "\n")
	conflictPattern      = regexp.MustCompile(`^(<{7} |={7}$|>{7} )`)
)

type domainProofSpec struct {
	label   string
	pkg     string
	pattern string
}

var domainProofSpecs = []domainProofSpec{
	{
		label:   "ilb-simulation-determinism",
		pkg:     "./internal/ilb",
		pattern: `^Test(SimulatorDeterminism|SimulatorLearningAndSafety|DeterministicRepeat|ScorePoolDeterministicRepeat|ScheduleOptimizedEquivalence)$`,
	},
	{
		label:   "bootstrap-golden-determinism",
		pkg:     "./internal/bootstrap",
		pattern: `^Test(GoldenFixtures|ImportIsDeterministic)$`,
	},
	{
		label:   "ilb-numeric-boundaries",
		pkg:     "./internal/ilb",
		pattern: `^Test(DeterministicNumericBoundaries|ISqrtBoundaries|ScorePoolSingleRoundingBoundary|ScorePoolSaturatedBonus|TopKPerBudgetRefEdgeCases)$`,
	},
	{
		label:   "contract-timer-byte-boundaries",
		pkg:     "./tests",
		pattern: `^Test(LeaseTimerBoundaries|BootstrapByteLimits)$`,
	},
	{
		label:   "config-schema-fallback-parity",
		pkg:     "./internal/bootstrap",
		pattern: `^Test(BootstrapConfigsValidateAgainstSchemas|DefaultPoolFallbackAndPoolMetadataSource|DeploymentContractAcceptsCanonicalBootstrap|LoadBootstrapDir)$`,
	},
	{
		label:   "contract-schema-hardcode-parity",
		pkg:     "./tests",
		pattern: `^Test(BootstrapConfigsValidateAgainstSchemas|OpenAPISchemaParity|ControlSchemaWriteContract|ZeroHardcodeCompliance|CI03ShadowFixtures)$`,
	},
}

func setupSafeTmpdir(root string) (string, func(), error) {
	noop := func() {}
	curTmp := os.Getenv("TMPDIR")
	if curTmp == "" {
		return "", noop, nil
	}
	rootReal := evalSymlinksOrClean(root)
	tmpReal := evalSymlinksOrClean(curTmp)
	if !isInsideDir(curTmp, rootReal) && !isInsideDir(tmpReal, rootReal) {
		return curTmp, noop, nil
	}
	safeDir, err := os.MkdirTemp("/tmp", "slo-gate-*")
	if err != nil {
		return "", noop, fmt.Errorf("cannot create temp dir outside repository: %w", err)
	}
	return safeDir, func() { _ = os.RemoveAll(safeDir) }, nil
}

func isInsideDir(candidate, dir string) bool {
	return candidate == dir || strings.HasPrefix(candidate, dir+string(filepath.Separator))
}

func evalSymlinksOrClean(p string) string {
	if resolved, err := filepath.EvalSymlinks(p); err == nil {
		return resolved
	}
	return filepath.Clean(p)
}

func ensureCleanTree(root, expectedHead string) error {
	status, err := gitOutput(root, "status", "--porcelain", "--untracked-files=all")
	if err != nil {
		return fmt.Errorf("git status failed: %w", err)
	}
	currentHead, err := gitOutput(root, "rev-parse", "HEAD")
	if err != nil {
		return fmt.Errorf("cannot resolve HEAD: %w", err)
	}
	if status != "" {
		return fmt.Errorf("working tree is not clean; commit or stash all changes before running the gate:\n%s", status)
	}
	if expectedHead != "" && currentHead != expectedHead {
		return fmt.Errorf("HEAD changed during verification (%s -> %s)", expectedHead, currentHead)
	}
	return nil
}

func checkGofmt(root string, env []string, stdout io.Writer) error {
	if _, err := exec.LookPath("gofmt"); err != nil {
		return errors.New("gofmt not found on PATH")
	}
	raw, err := gitOutputRaw(root, "ls-files", "-z", "--", "*.go", ":!*.gen.go", ":!*_gen.go")
	if err != nil {
		return fmt.Errorf("could not list tracked Go files: %w", err)
	}
	files := splitNullSeparated(raw)
	if len(files) > 0 {
		cmd := exec.CommandContext(context.Background(), "gofmt", append([]string{"-l"}, files...)...) //nolint:gosec // internal developer tool invokes controlled subprocess
		cmd.Dir = root
		cmd.Env = env
		out, runErr := cmd.CombinedOutput()
		if runErr != nil {
			return fmt.Errorf("gofmt failed:\n%s", strings.TrimSpace(string(out)))
		}
		if trimmed := strings.TrimSpace(string(out)); trimmed != "" {
			return fmt.Errorf("unformatted Go files detected (run gofmt -w):\n%s", trimmed)
		}
	}
	_, _ = fmt.Fprintln(stdout, "PASS: gofmt")
	return nil
}

func checkSecretsAndHygiene(root string, env []string, stdout, stderr io.Writer) error {
	raw, err := gitOutputRaw(root, "ls-files", "-z", "--",
		":!.githooks/pre-commit",
		":!.githooks/pre-push",
		":!scripts/verify-gate.sh",
		":!.gitleaks.toml",
		":!tools/internal/verifygate/checks.go",
	)
	if err != nil {
		return fmt.Errorf("could not list tracked files for secret/hygiene scan: %w", err)
	}
	files := splitNullSeparated(raw)
	if err := scanFilesForPatterns(root, files); err != nil {
		return err
	}
	if _, err := exec.LookPath("gitleaks"); err == nil {
		if err := runStreaming(root, env, stdout, stderr, "gitleaks", "detect", "--source", ".", "--no-banner", "--redact", "--no-git"); err != nil {
			return fmt.Errorf("gitleaks failed: %w", err)
		}
		_, _ = fmt.Fprintln(stdout, "PASS: gitleaks")
	} else {
		_, _ = fmt.Fprintln(stdout, "INFO: gitleaks not installed on PATH; built-in secret scan passed")
	}
	if err := runOptionalHygieneScripts(root, env, stdout, stderr); err != nil {
		return err
	}
	if err := validateRepoYAML(root, stdout); err != nil {
		return err
	}
	_, _ = fmt.Fprintln(stdout, "PASS: secret-and-hygiene")
	return nil
}

func scanFilesForPatterns(root string, files []string) error {
	var secretHits, conflictHits []string
	for _, rel := range files {
		sHits, cHits, err := scanSingleFile(filepath.Join(root, rel), rel)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			return fmt.Errorf("secret/conflict scanner failed on %s: %w", rel, err)
		}
		secretHits = append(secretHits, sHits...)
		conflictHits = append(conflictHits, cHits...)
	}
	if len(secretHits) > 0 {
		return fmt.Errorf("potential hardcoded secret detected in tracked files:\n%s", strings.Join(secretHits, "\n"))
	}
	if len(conflictHits) > 0 {
		return fmt.Errorf("unresolved merge conflict markers detected:\n%s", strings.Join(conflictHits, "\n"))
	}
	return nil
}

func scanSingleFile(absPath, relPath string) ([]string, []string, error) {
	data, err := os.ReadFile(absPath) //nolint:gosec // internal tool reads workspace file path
	if err != nil || bytes.IndexByte(data, 0) >= 0 {
		return nil, nil, err
	}
	var sHits, cHits []string
	scanner := bufio.NewScanner(bytes.NewReader(data))
	scanner.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	lineNo := 0
	var pemState pendingPEMBlock
	for scanner.Scan() {
		lineNo++
		line := scanner.Text()
		if secretPattern.MatchString(line) {
			sHits = append(sHits, fmt.Sprintf("%s:%d:%s", relPath, lineNo, line))
		}
		if hit, ok := pemState.inspectLine(relPath, lineNo, line); ok {
			sHits = append(sHits, hit)
		}
		if conflictPattern.MatchString(line) {
			cHits = append(cHits, fmt.Sprintf("%s:%d:%s", relPath, lineNo, line))
		}
	}
	if err := scanner.Err(); err != nil {
		return sHits, cHits, fmt.Errorf("scan lines: %w", err)
	}
	return sHits, cHits, nil
}

type pendingPEMBlock struct {
	active     bool
	headerLine int
	headerText string
}

func (p *pendingPEMBlock) inspectLine(relPath string, lineNo int, line string) (string, bool) {
	if loc := pemPrivateKeyBegin.FindStringIndex(line); loc != nil {
		after := line[loc[1]:]
		if hasInlinePEMKeyMaterial(after) {
			p.active = false
			return fmt.Sprintf("%s:%d:%s", relPath, lineNo, line), true
		}
		if pemPrivateKeyEnd.MatchString(after) {
			p.active = false
			return "", false
		}
		p.active = true
		p.headerLine = lineNo
		p.headerText = line
		return "", false
	}
	if !p.active {
		return "", false
	}
	candidate := line
	hasEnd := false
	if endLoc := pemPrivateKeyEnd.FindStringIndex(line); endLoc != nil {
		candidate = line[:endLoc[0]]
		hasEnd = true
	}
	norm := normalizePEMLine(candidate)
	if norm == "" || pemArmorHeaderLine.MatchString(norm) {
		if hasEnd {
			p.active = false
		}
		return "", false
	}
	p.active = false
	if pemBase64PayloadLine.MatchString(norm) {
		return fmt.Sprintf("%s:%d:%s", relPath, p.headerLine, p.headerText), true
	}
	return "", false
}

func hasInlinePEMKeyMaterial(afterHeader string) bool {
	body := afterHeader
	if endLoc := pemPrivateKeyEnd.FindStringIndex(body); endLoc != nil {
		body = body[:endLoc[0]]
	}
	for seg := range strings.SplitSeq(pemEscapedNewlines.Replace(body), "\n") {
		seg = strings.TrimSpace(seg)
		if seg == "" || pemArmorHeaderLine.MatchString(seg) {
			continue
		}
		return pemBase64PayloadLine.MatchString(leadingPEMToken(seg))
	}
	return false
}

func leadingPEMToken(s string) string {
	idx := strings.IndexAny(s, " \t\"'`")
	if idx < 0 {
		return s
	}
	return s[:idx]
}

func normalizePEMLine(line string) string {
	s := strings.TrimSpace(line)
	for _, prefix := range []string{"//", "#", "*"} {
		if trimmed, ok := strings.CutPrefix(s, prefix); ok {
			s = strings.TrimSpace(trimmed)
			break
		}
	}
	s = strings.TrimSpace(strings.TrimRight(s, "+,;"))
	if len(s) >= 2 && ((s[0] == '"' && s[len(s)-1] == '"') ||
		(s[0] == '\'' && s[len(s)-1] == '\'') ||
		(s[0] == '`' && s[len(s)-1] == '`')) {
		s = s[1 : len(s)-1]
	}
	for {
		switch {
		case strings.HasSuffix(s, `\n`):
			s = strings.TrimSuffix(s, `\n`)
		case strings.HasSuffix(s, `\r`):
			s = strings.TrimSuffix(s, `\r`)
		default:
			return strings.TrimSpace(s)
		}
	}
}

func runOptionalHygieneScripts(root string, env []string, stdout, stderr io.Writer) error {
	for _, script := range []string{
		"tools/check-agents-md.sh",
		"tools/check-large-files.sh",
		"tools/check-todo-debt.sh",
	} {
		full := filepath.Join(root, script)
		if isExecutable(full) {
			if err := runStreaming(root, env, stdout, stderr, full); err != nil {
				return fmt.Errorf("%s failed: %w", script, err)
			}
		}
	}
	hygieneScript := filepath.Join(root, "tools/check-tooling-hygiene.sh")
	if info, err := os.Stat(hygieneScript); err == nil && !info.IsDir() {
		if info.Mode()&0o111 == 0 {
			return errors.New("tools/check-tooling-hygiene.sh exists but is not executable (chmod +x)")
		}
		if err := runStreaming(root, env, stdout, stderr, hygieneScript); err != nil {
			return fmt.Errorf("tools/check-tooling-hygiene.sh failed: %w", err)
		}
	}
	sharedHygieneScript := filepath.Join(root, "tools/check-hygiene.sh")
	if info, err := os.Stat(sharedHygieneScript); err == nil && !info.IsDir() {
		if info.Mode()&0o111 == 0 {
			return errors.New("tools/check-hygiene.sh exists but is not executable (chmod +x)")
		}
		if err := runStreaming(root, env, stdout, stderr, sharedHygieneScript); err != nil {
			return fmt.Errorf("tools/check-hygiene.sh failed: %w", err)
		}
	}
	return nil
}

func validateRepoYAML(root string, stdout io.Writer) error {
	var paths []string
	preCommit := filepath.Join(root, ".pre-commit-config.yaml")
	if _, err := os.Stat(preCommit); err == nil {
		paths = append(paths, preCommit)
	}
	wfMatches, _ := filepath.Glob(filepath.Join(root, ".github", "workflows", "*.yml"))
	paths = append(paths, wfMatches...)
	if len(paths) == 0 {
		return nil
	}
	for _, p := range paths {
		raw, err := os.ReadFile(p) //nolint:gosec // internal tool reads workspace file path
		if err != nil {
			return fmt.Errorf("read yaml %s: %w", p, err)
		}
		var doc any
		if err := yaml.Unmarshal(raw, &doc); err != nil {
			return fmt.Errorf("invalid yaml %s: %w", p, err)
		}
	}
	_, _ = fmt.Fprintln(stdout, "PASS: yaml-hygiene")
	return nil
}

func checkGovulncheck(root string, env []string, stdout, stderr io.Writer) error {
	goModPath := filepath.Join(root, "go.mod")
	nestedMods := []string{"third_party/auth-go", "third_party/status-go"}
	if raw, err := os.ReadFile(goModPath); err == nil && strings.Contains(string(raw), "golang.org/x/vuln/cmd/govulncheck") { //nolint:gosec // internal tool reads workspace file path
		if err := runStreaming(root, env, stdout, stderr, "go", "tool", "govulncheck", "./..."); err != nil {
			return fmt.Errorf("govulncheck (go tool) failed: %w", err)
		}
		for _, rel := range nestedMods {
			if isFilePath(filepath.Join(root, filepath.FromSlash(rel), "go.mod")) {
				if err := runStreaming(root, env, stdout, stderr, "go", "tool", "govulncheck", "-C", rel, "./..."); err != nil {
					return fmt.Errorf("govulncheck (go tool, %s) failed: %w", rel, err)
				}
			}
		}
		_, _ = fmt.Fprintln(stdout, "PASS: govulncheck (go tool)")
		return nil
	}
	if _, err := exec.LookPath("govulncheck"); err == nil {
		if err := runStreaming(root, env, stdout, stderr, "govulncheck", "./..."); err != nil {
			return fmt.Errorf("govulncheck failed: %w", err)
		}
		for _, rel := range nestedMods {
			if isFilePath(filepath.Join(root, filepath.FromSlash(rel), "go.mod")) {
				if err := runStreaming(root, env, stdout, stderr, "govulncheck", "-C", rel, "./..."); err != nil {
					return fmt.Errorf("govulncheck (%s) failed: %w", rel, err)
				}
			}
		}
		_, _ = fmt.Fprintln(stdout, "PASS: govulncheck")
		return nil
	}
	if os.Getenv("SLO_GATE_ALLOW_MISSING_GOVULNCHECK") == "1" {
		_, _ = fmt.Fprintln(stdout, "SKIP: govulncheck not installed or configured (SLO_GATE_ALLOW_MISSING_GOVULNCHECK=1)")
		return nil
	}
	return errors.New("govulncheck is not installed or configured in go.mod")
}

func checkDomainProof(root string, env []string, stdout, stderr io.Writer) error {
	if !isDirPath(filepath.Join(root, "internal/ilb")) ||
		!isDirPath(filepath.Join(root, "internal/bootstrap")) ||
		!isDirPath(filepath.Join(root, "tests")) {
		return nil
	}
	return runDomainProofSpecs(root, env, domainProofSpecs, stdout, stderr)
}

func runDomainProofSpecs(root string, env []string, specs []domainProofSpec, stdout, stderr io.Writer) error {
	cgoEnv := append(append([]string{}, env...), "CGO_ENABLED=1")
	for _, spec := range specs {
		cmd := exec.CommandContext(context.Background(), "go", "test", "-v", "-race", "-count=1", spec.pkg, "-run", spec.pattern) //nolint:gosec // internal developer tool invokes controlled subprocess
		cmd.Dir = root
		cmd.Env = cgoEnv
		out, err := cmd.CombinedOutput()
		text := string(out)
		if err != nil {
			_, _ = io.WriteString(stderr, text)
			return fmt.Errorf("domain proof (%s) failed", spec.label)
		}
		if strings.Contains(text, "[no tests to run]") {
			_, _ = io.WriteString(stderr, text)
			return fmt.Errorf("domain proof (%s) matched zero tests", spec.label)
		}
		if strings.Contains(text, "--- SKIP:") {
			_, _ = io.WriteString(stderr, text)
			return fmt.Errorf("domain proof (%s) had skipped tests (skipped=0 required)", spec.label)
		}
		_, _ = fmt.Fprintf(stdout, "PASS: domain-proof (%s)\n", spec.label)
	}
	_, _ = fmt.Fprintln(stdout, "PASS: domain-proof")
	return nil
}
