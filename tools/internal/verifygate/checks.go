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
	"golang.org/x/mod/modfile"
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

var hygieneScripts = []string{
	"tools/check-agents-md.sh",
	"tools/check-large-files.sh",
	"tools/check-todo-debt.sh",
	"tools/check-tooling-hygiene.sh",
	"tools/check-hygiene.sh",
}

func runOptionalHygieneScripts(root string, env []string, stdout, stderr io.Writer) error {
	for _, script := range hygieneScripts {
		full := filepath.Join(root, script)
		info, err := os.Stat(full)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			return fmt.Errorf("stat %s: %w", script, err)
		}
		if info.IsDir() {
			continue
		}
		if info.Mode()&0o111 == 0 {
			return fmt.Errorf("%s exists but is not executable (chmod +x)", script)
		}
		if err := runStreaming(root, env, stdout, stderr, full); err != nil {
			return fmt.Errorf("%s failed: %w", script, err)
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

func checkNoLocalGroepOnlineSDKReplaces(root string, stdout io.Writer) error {
	goModPath := filepath.Join(root, "go.mod")
	raw, err := os.ReadFile(goModPath) //nolint:gosec // internal tool reads workspace go.mod
	if err != nil {
		return fmt.Errorf("read go.mod: %w", err)
	}
	parsed, err := modfile.Parse(goModPath, raw, nil)
	if err != nil {
		return fmt.Errorf("parse go.mod: %w", err)
	}
	for _, rep := range parsed.Replace {
		if !strings.HasPrefix(rep.Old.Path, "github.com/GroepOnline/") {
			continue
		}
		if rep.New.Version == "" {
			return fmt.Errorf("forbidden local replace directive in go.mod: %s => %s", rep.Old.Path, rep.New.Path)
		}
	}
	_, _ = fmt.Fprintln(stdout, "PASS: no-local-sdk-replace")
	return nil
}

func checkGovulncheck(root string, env []string, stdout, stderr io.Writer) error {
	goModPath := filepath.Join(root, "go.mod")
	if raw, err := os.ReadFile(goModPath); err == nil && strings.Contains(string(raw), "golang.org/x/vuln/cmd/govulncheck") { //nolint:gosec // internal tool reads workspace file path
		if err := runStreaming(root, env, stdout, stderr, "go", "tool", "govulncheck", "./..."); err != nil {
			return fmt.Errorf("govulncheck (go tool) failed: %w", err)
		}
		_, _ = fmt.Fprintln(stdout, "PASS: govulncheck (go tool)")
		return nil
	}
	if _, err := exec.LookPath("govulncheck"); err == nil {
		if err := runStreaming(root, env, stdout, stderr, "govulncheck", "./..."); err != nil {
			return fmt.Errorf("govulncheck failed: %w", err)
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

func runDirectNodePhases(root string, env []string, stdout, stderr io.Writer) ([]string, error) {
	var extra []string
	if ran, err := runTSSDKDirect(root, env, stdout, stderr); err != nil {
		return nil, err
	} else if ran {
		extra = append(extra, "verify-ts-sdk")
	}
	if ran, err := runMobileUIDirect(root, env, stdout, stderr); err != nil {
		return nil, err
	} else if ran {
		extra = append(extra, "verify-mobile-ui")
	}
	return extra, nil
}

func runTSSDKDirect(root string, env []string, stdout, stderr io.Writer) (bool, error) {
	sdkDir := filepath.Join(root, "packages/orchestra-sdk")
	if !isDirPath(sdkDir) {
		return false, nil
	}
	if !isFilePath(filepath.Join(sdkDir, "package.json")) {
		return false, errors.New("packages/orchestra-sdk/package.json is required for verify-ts-sdk")
	}
	if err := runStreaming(sdkDir, env, stdout, stderr, "npm", "ci", "--ignore-scripts", "--no-audit", "--no-fund"); err != nil {
		return false, fmt.Errorf("verify-ts-sdk npm ci failed: %w", err)
	}
	if err := runStreaming(sdkDir, env, stdout, stderr, "npm", "test"); err != nil {
		return false, fmt.Errorf("verify-ts-sdk npm test failed: %w", err)
	}
	_, _ = fmt.Fprintln(stdout, "PASS: verify-ts-sdk")
	return true, nil
}

func runMobileUIDirect(root string, env []string, stdout, stderr io.Writer) (bool, error) {
	mobileDir := filepath.Join(root, "web/mobile")
	if !isDirPath(mobileDir) {
		return false, nil
	}
	if !isFilePath(filepath.Join(mobileDir, "package.json")) {
		return false, errors.New("web/mobile/package.json is required for verify-mobile-ui")
	}
	steps := []struct {
		label string
		args  []string
	}{
		{label: "npm ci", args: []string{"ci", "--ignore-scripts", "--no-audit", "--no-fund"}},
		{label: "npm run lint", args: []string{"run", "lint"}},
		{label: "npm run check", args: []string{"run", "check"}},
		{label: "npm run build", args: []string{"run", "build"}},
		{label: "npm test", args: []string{"test"}},
	}
	for _, step := range steps {
		if err := runStreaming(mobileDir, env, stdout, stderr, "npm", step.args...); err != nil {
			return false, fmt.Errorf("verify-mobile-ui %s failed: %w", step.label, err)
		}
	}
	_, _ = fmt.Fprintln(stdout, "PASS: verify-mobile-ui")
	return true, nil
}
