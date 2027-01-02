package tests

import (
	"encoding/json"
	"fmt"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"golang.org/x/mod/modfile"
)

var (
	dockerfileGoModDownloadRe = regexp.MustCompile(`(^|[;&|(\s])go\s+mod\s+download(\s|$|[;&|)])`)
	dockerfileEscapeRe        = regexp.MustCompile(`(?i)^#\s*escape\s*=\s*([\\` + "`" + `])\s*$`)
)

type localReplaceTarget struct {
	modPath     string
	rawPath     string
	relPath     string
	hasGoSum    bool
	outsideRoot bool
}

type dockerCopyOp struct {
	sources []string
	dest    string
	workdir string
}

type dockerignoreRule struct {
	negated bool
	re      *regexp.Regexp
}

// TestGoDockerfilesCopyLocalReplaceModules ensures every Go Dockerfile in the
// repository copies all local filesystem go.mod replace targets before running
// `go mod download`, and that .dockerignore does not exclude them.
func TestGoDockerfilesCopyLocalReplaceModules(t *testing.T) {
	t.Parallel()
	root := filepath.Clean("..")

	targets, err := parseLocalGoModReplaces(root)
	if err != nil {
		t.Fatalf("parse go.mod local replaces: %v", err)
	}

	dockerfiles, err := findRepoDockerfiles(root)
	if err != nil {
		t.Fatalf("discover Dockerfiles: %v", err)
	}
	if len(dockerfiles) == 0 {
		t.Fatalf("expected at least one Dockerfile in repository")
	}

	rules, err := loadDockerignoreRules(filepath.Join(root, ".dockerignore"))
	if err != nil {
		t.Fatalf("load .dockerignore: %v", err)
	}

	for _, target := range targets {
		for _, finding := range checkDockerignoreTarget(rules, target) {
			t.Errorf(".dockerignore: %s", finding)
		}
	}

	checkedGoDockerfiles := 0
	for _, relDockerfile := range dockerfiles {
		raw, err := os.ReadFile(filepath.Join(root, relDockerfile))
		if err != nil {
			t.Fatalf("read %s: %v", relDockerfile, err)
		}
		isGo, findings := auditDockerfileLocalReplaces(string(raw), targets)
		if isGo {
			checkedGoDockerfiles++
		}
		for _, finding := range findings {
			t.Errorf("%s: %s", relDockerfile, finding)
		}
	}
	if checkedGoDockerfiles == 0 {
		t.Fatalf("expected at least one Go Dockerfile running `go mod download`")
	}
}

func TestGoModForbidsLocalGroepOnlineSDKReplaces(t *testing.T) {
	t.Parallel()
	root := filepath.Clean("..")
	targets, err := parseLocalGoModReplaces(root)
	if err != nil {
		t.Fatalf("parse go.mod local replaces: %v", err)
	}
	for _, target := range targets {
		if strings.HasPrefix(target.modPath, "github.com/GroepOnline/") {
			t.Errorf("go.mod contains forbidden local replace directive for internal SDK %s => %s", target.modPath, target.rawPath)
		}
	}
}

func TestGoDockerfilesConfigureGoPrivateAndBuildKitSecret(t *testing.T) {
	t.Parallel()
	root := filepath.Clean("..")
	dockerfiles, err := findRepoDockerfiles(root)
	if err != nil {
		t.Fatalf("discover Dockerfiles: %v", err)
	}
	checked := 0
	for _, relDockerfile := range dockerfiles {
		raw, err := os.ReadFile(filepath.Join(root, relDockerfile))
		if err != nil {
			t.Fatalf("read %s: %v", relDockerfile, err)
		}
		content := string(raw)
		if !dockerfileGoModDownloadRe.MatchString(content) {
			continue
		}
		checked++
		if !strings.Contains(content, "GOPRIVATE=github.com/GroepOnline/*") {
			t.Errorf("%s: missing ENV GOPRIVATE=github.com/GroepOnline/*", relDockerfile)
		}
		if !strings.Contains(content, "--mount=type=secret,id=github_token") {
			t.Errorf("%s: missing BuildKit secret mount (--mount=type=secret,id=github_token) for go mod download", relDockerfile)
		}
		if strings.Contains(content, "ARG GITHUB_TOKEN") || strings.Contains(content, "ARG GH_TOKEN") {
			t.Errorf("%s: must not pass GitHub tokens via build ARG", relDockerfile)
		}
	}
	if checked == 0 {
		t.Fatalf("expected at least one Go Dockerfile running `go mod download`")
	}
}

func TestDockerfileLocalReplaceAuditFixtures(t *testing.T) {
	t.Parallel()
	targets := []localReplaceTarget{
		{
			modPath: "github.com/GroepOnline/chefgroep-auth/packages/auth-go",
			rawPath: "./third_party/auth-go",
			relPath: "third_party/auth-go",
		},
	}

	cases := []struct {
		name           string
		dockerfile     string
		wantGo         bool
		wantFindingSub string
	}{
		{
			name: "copies replace dir before go mod download",
			dockerfile: "FROM golang:1.27 AS builder\nWORKDIR /src\n" +
				"COPY go.mod go.sum ./\n" +
				"COPY third_party/auth-go/ ./third_party/auth-go/\n" +
				"RUN go mod download\n",
			wantGo: true,
		},
		{
			name: "copies go.mod file to matching subdir before go mod download",
			dockerfile: "FROM golang:1.27 AS builder\nWORKDIR /src\n" +
				"COPY go.mod go.sum ./\n" +
				"COPY third_party/auth-go/go.mod ./third_party/auth-go/\n" +
				"RUN --mount=type=cache,target=/go/pkg/mod go mod download\n",
			wantGo: true,
		},
		{
			name: "copies ancestor dir before go mod download",
			dockerfile: "FROM golang:1.27 AS builder\nWORKDIR /src\n" +
				"COPY go.mod go.sum ./\n" +
				"COPY third_party /src/third_party\n" +
				"RUN go mod download\n",
			wantGo: true,
		},
		{
			name: "copies entire context before go mod download",
			dockerfile: "FROM golang:1.27 AS builder\nWORKDIR /src\n" +
				"COPY . .\n" +
				"RUN go mod download\n",
			wantGo: true,
		},
		{
			name: "missing replace copy before go mod download (1GR-2821 regression)",
			dockerfile: "FROM golang:1.27 AS builder\nWORKDIR /src\n" +
				"COPY go.mod go.sum ./\n" +
				"RUN go mod download\n" +
				"COPY . .\n",
			wantGo:         true,
			wantFindingSub: "third_party/auth-go",
		},
		{
			name: "flattening replace dir into workdir root fails",
			dockerfile: "FROM golang:1.27 AS builder\nWORKDIR /src\n" +
				"COPY go.mod go.sum ./\n" +
				"COPY third_party/auth-go/ ./\n" +
				"RUN go mod download\n",
			wantGo:         true,
			wantFindingSub: "third_party/auth-go",
		},
		{
			name: "copy in previous stage does not satisfy next stage",
			dockerfile: "FROM alpine AS prep\nWORKDIR /src\n" +
				"COPY third_party/auth-go/ ./third_party/auth-go/\n" +
				"FROM golang:1.27 AS builder\nWORKDIR /src\n" +
				"COPY go.mod go.sum ./\n" +
				"RUN go mod download\n",
			wantGo:         true,
			wantFindingSub: "third_party/auth-go",
		},
		{
			name: "non-go dockerfile is skipped",
			dockerfile: "FROM alpine:3.21\n" +
				"COPY configs/relay.json /etc/chef-relay/relay.json\n",
			wantGo: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			isGo, findings := auditDockerfileLocalReplaces(tc.dockerfile, targets)
			if isGo != tc.wantGo {
				t.Fatalf("isGo=%v, want %v (findings=%v)", isGo, tc.wantGo, findings)
			}
			if tc.wantFindingSub == "" {
				if len(findings) != 0 {
					t.Fatalf("unexpected findings: %v", findings)
				}
				return
			}
			if !slices.ContainsFunc(findings, func(f string) bool {
				return strings.Contains(f, tc.wantFindingSub)
			}) {
				t.Fatalf("expected finding containing %q, got %v", tc.wantFindingSub, findings)
			}
		})
	}
}

func TestDockerignoreMatcher(t *testing.T) {
	t.Parallel()
	target := localReplaceTarget{
		modPath:  "github.com/GroepOnline/chefgroep-auth/packages/auth-go",
		rawPath:  "./third_party/auth-go",
		relPath:  "third_party/auth-go",
		hasGoSum: true,
	}

	cases := []struct {
		name      string
		content   string
		wantError bool
	}{
		{
			name:      "unrelated ignores allow replace target",
			content:   ".git\n.bin\ndist-release\n",
			wantError: false,
		},
		{
			name:      "ignoring parent directory blocks replace target",
			content:   "# comment\nthird_party\n",
			wantError: true,
		},
		{
			name:      "ignoring exact replace directory blocks target",
			content:   "third_party/auth-go/\n",
			wantError: true,
		},
		{
			name:      "ignoring go.mod glob blocks target",
			content:   "**/*.mod\n",
			wantError: true,
		},
		{
			name:      "negation re-includes replace target",
			content:   "third_party/*\n!third_party/auth-go\n",
			wantError: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			rules, err := parseDockerignoreRules(tc.content)
			if err != nil {
				t.Fatalf("parseDockerignoreRules: %v", err)
			}
			findings := checkDockerignoreTarget(rules, target)
			if tc.wantError && len(findings) == 0 {
				t.Fatalf("expected dockerignore finding for %q, got none", tc.content)
			}
			if !tc.wantError && len(findings) != 0 {
				t.Fatalf("expected no dockerignore findings for %q, got %v", tc.content, findings)
			}
		})
	}
}

func parseLocalGoModReplaces(root string) ([]localReplaceTarget, error) {
	goModPath := filepath.Join(root, "go.mod")
	raw, err := os.ReadFile(goModPath)
	if err != nil {
		return nil, err
	}
	parsed, err := modfile.Parse(goModPath, raw, nil)
	if err != nil {
		return nil, err
	}

	var targets []localReplaceTarget
	for _, rep := range parsed.Replace {
		if rep.New.Version != "" {
			continue
		}
		rawTarget := rep.New.Path
		if !isLocalFilesystemReplace(rawTarget) {
			continue
		}
		cleaned := path.Clean(filepath.ToSlash(rawTarget))
		outside := cleaned == ".." || strings.HasPrefix(cleaned, "../")
		hasGoSum := false
		if !outside {
			if _, err := os.Stat(filepath.Join(root, filepath.FromSlash(cleaned), "go.sum")); err == nil {
				hasGoSum = true
			}
		}
		targets = append(targets, localReplaceTarget{
			modPath:     rep.Old.Path,
			rawPath:     rawTarget,
			relPath:     strings.TrimPrefix(cleaned, "./"),
			hasGoSum:    hasGoSum,
			outsideRoot: outside,
		})
	}
	return targets, nil
}

func isLocalFilesystemReplace(p string) bool {
	return p == "." || p == ".." || strings.HasPrefix(p, "./") || strings.HasPrefix(p, "../")
}

func findRepoDockerfiles(root string) ([]string, error) {
	skipDirs := map[string]bool{
		".git":         true,
		".bin":         true,
		".stitch":      true,
		"dist-release": true,
		"node_modules": true,
		"vendor":       true,
	}
	var found []string
	err := filepath.WalkDir(root, func(p string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() {
			if skipDirs[d.Name()] {
				return filepath.SkipDir
			}
			return nil
		}
		name := d.Name()
		if name == "Dockerfile" || strings.HasPrefix(name, "Dockerfile.") || strings.HasSuffix(name, ".Dockerfile") {
			rel, err := filepath.Rel(root, p)
			if err != nil {
				return err
			}
			found = append(found, filepath.ToSlash(rel))
		}
		return nil
	})
	slices.Sort(found)
	return found, err
}

func auditDockerfileLocalReplaces(content string, targets []localReplaceTarget) (bool, []string) {
	instructions := parseDockerfileInstructions(content)
	var (
		isGoDockerfile bool
		findings       []string
		workdir        = "/"
		copies         []dockerCopyOp
	)

	for _, instr := range instructions {
		keyword, rest := splitDockerfileInstruction(instr)
		switch keyword {
		case "FROM":
			workdir = "/"
			copies = nil
		case "WORKDIR":
			workdir = resolveWorkdir(workdir, strings.TrimSpace(rest))
		case "COPY", "ADD":
			if op, ok := parseCopyOp(rest, workdir); ok {
				copies = append(copies, op)
			}
		case "RUN":
			if !dockerfileGoModDownloadRe.MatchString(rest) {
				continue
			}
			isGoDockerfile = true
			for _, target := range targets {
				if target.outsideRoot {
					findings = append(findings, fmt.Sprintf("local replace %q (%s) escapes build context and cannot be copied before `RUN go mod download`", target.rawPath, target.modPath))
					continue
				}
				if !replaceTargetCopied(copies, target) {
					findings = append(findings, fmt.Sprintf("local replace %q (%s) is not copied to its relative path before `RUN go mod download`", target.relPath, target.modPath))
				}
			}
		}
	}
	return isGoDockerfile, findings
}

func parseDockerfileInstructions(content string) []string {
	escapeChar := byte('\\')
	rawLines := strings.Split(strings.ReplaceAll(content, "\r\n", "\n"), "\n")
	var (
		instructions []string
		buf          strings.Builder
		continuing   bool
	)
	for i, rawLine := range rawLines {
		trimmed := strings.TrimSpace(rawLine)
		if i == 0 && !continuing {
			if m := dockerfileEscapeRe.FindStringSubmatch(trimmed); len(m) == 2 {
				escapeChar = m[1][0]
				continue
			}
		}
		if trimmed == "" || strings.HasPrefix(trimmed, "#") {
			continue
		}
		if continuing {
			buf.WriteByte(' ')
		}
		if len(trimmed) > 0 && trimmed[len(trimmed)-1] == escapeChar {
			buf.WriteString(strings.TrimSpace(trimmed[:len(trimmed)-1]))
			continuing = true
			continue
		}
		buf.WriteString(trimmed)
		instructions = append(instructions, buf.String())
		buf.Reset()
		continuing = false
	}
	if buf.Len() > 0 {
		instructions = append(instructions, buf.String())
	}
	return instructions
}

func splitDockerfileInstruction(instr string) (string, string) {
	fields := strings.Fields(instr)
	if len(fields) == 0 {
		return "", ""
	}
	keyword := strings.ToUpper(fields[0])
	rest := strings.TrimSpace(instr[len(fields[0]):])
	return keyword, rest
}

func resolveWorkdir(current, next string) string {
	if next == "" {
		return current
	}
	next = strings.Trim(next, `"'`)
	if strings.HasPrefix(next, "/") {
		return path.Clean(next)
	}
	return path.Clean(path.Join(current, next))
}

func parseCopyOp(rest, workdir string) (dockerCopyOp, bool) {
	tokens := parseCopyTokens(rest)
	var positional []string
	for _, tok := range tokens {
		if len(positional) == 0 && strings.HasPrefix(tok, "--") {
			if strings.HasPrefix(tok, "--from=") {
				return dockerCopyOp{}, false
			}
			continue
		}
		positional = append(positional, tok)
	}
	if len(positional) < 2 {
		return dockerCopyOp{}, false
	}
	return dockerCopyOp{
		sources: positional[:len(positional)-1],
		dest:    positional[len(positional)-1],
		workdir: workdir,
	}, true
}

func parseCopyTokens(rest string) []string {
	trimmed := strings.TrimSpace(rest)
	if strings.HasPrefix(trimmed, "[") {
		var jsonTokens []string
		if err := json.Unmarshal([]byte(trimmed), &jsonTokens); err == nil {
			return jsonTokens
		}
	}
	return strings.Fields(trimmed)
}

func replaceTargetCopied(copies []dockerCopyOp, target localReplaceTarget) bool {
	goModFile := path.Join(target.relPath, "go.mod")
	goSumFile := path.Join(target.relPath, "go.sum")
	goModCopied := false
	goSumCopied := !target.hasGoSum

	for _, op := range copies {
		if copyCoversFile(op, goModFile) {
			goModCopied = true
		}
		if !goSumCopied && copyCoversFile(op, goSumFile) {
			goSumCopied = true
		}
	}
	return goModCopied && goSumCopied
}

func copyCoversFile(op dockerCopyOp, wantRelFile string) bool {
	destRel, ok := normalizeCopyDest(op.dest, op.workdir)
	if !ok {
		return false
	}
	destIsDir := strings.HasSuffix(op.dest, "/") || op.dest == "." || op.dest == "./" || len(op.sources) > 1
	for _, rawSrc := range op.sources {
		src := normalizeContextPath(rawSrc)
		if src == "." {
			if destRel == "." {
				return true
			}
			continue
		}
		if src == wantRelFile {
			if destRel == wantRelFile || (destIsDir && destRel == path.Dir(wantRelFile)) {
				return true
			}
			continue
		}
		if !strings.HasPrefix(wantRelFile, src+"/") {
			continue
		}
		remainder := strings.TrimPrefix(wantRelFile, src+"/")
		var placed string
		if destRel == "." {
			placed = remainder
		} else {
			placed = path.Join(destRel, remainder)
		}
		if placed == wantRelFile {
			return true
		}
	}
	return false
}

func normalizeContextPath(raw string) string {
	cleaned := path.Clean(strings.TrimPrefix(filepath.ToSlash(raw), "/"))
	if cleaned == "" {
		return "."
	}
	return cleaned
}

func normalizeCopyDest(dest, workdir string) (string, bool) {
	slashDest := filepath.ToSlash(dest)
	if !strings.HasPrefix(slashDest, "/") {
		cleaned := path.Clean(slashDest)
		if cleaned == ".." || strings.HasPrefix(cleaned, "../") {
			return "", false
		}
		return cleaned, true
	}
	cleanDest := path.Clean(slashDest)
	cleanWD := path.Clean(workdir)
	if cleanDest == cleanWD {
		return ".", true
	}
	prefix := cleanWD
	if !strings.HasSuffix(prefix, "/") {
		prefix += "/"
	}
	if !strings.HasPrefix(cleanDest, prefix) {
		return "", false
	}
	return strings.TrimPrefix(cleanDest, prefix), true
}

func loadDockerignoreRules(ignorePath string) ([]dockerignoreRule, error) {
	raw, err := os.ReadFile(ignorePath)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	return parseDockerignoreRules(string(raw))
}

func parseDockerignoreRules(content string) ([]dockerignoreRule, error) {
	var rules []dockerignoreRule
	for rawLine := range strings.SplitSeq(strings.ReplaceAll(content, "\r\n", "\n"), "\n") {
		line := strings.TrimSpace(rawLine)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		negated := false
		if strings.HasPrefix(line, "!") {
			negated = true
			line = strings.TrimSpace(strings.TrimPrefix(line, "!"))
		}
		line = strings.TrimPrefix(line, "./")
		line = strings.TrimPrefix(line, "/")
		line = strings.TrimSuffix(line, "/")
		if line == "" {
			continue
		}
		re, err := dockerignoreGlobToRegexp(line)
		if err != nil {
			return nil, fmt.Errorf("compile .dockerignore pattern %q: %w", rawLine, err)
		}
		rules = append(rules, dockerignoreRule{negated: negated, re: re})
	}
	return rules, nil
}

func dockerignoreGlobToRegexp(pattern string) (*regexp.Regexp, error) {
	var b strings.Builder
	b.WriteString("^")
	for i := 0; i < len(pattern); i++ {
		if pattern[i] == '*' {
			if i+1 < len(pattern) && pattern[i+1] == '*' {
				if i+2 < len(pattern) && pattern[i+2] == '/' {
					b.WriteString("(?:.*/)?")
					i += 2
				} else {
					b.WriteString(".*")
					i++
				}
				continue
			}
			b.WriteString("[^/]*")
			continue
		}
		if pattern[i] == '?' {
			b.WriteString("[^/]")
			continue
		}
		b.WriteString(regexp.QuoteMeta(pattern[i : i+1]))
	}
	b.WriteString("(?:/.*)?$")
	return regexp.Compile(b.String())
}

func checkDockerignoreTarget(rules []dockerignoreRule, target localReplaceTarget) []string {
	if target.outsideRoot {
		return nil
	}
	pathsToCheck := []string{
		target.relPath,
		path.Join(target.relPath, "go.mod"),
	}
	if target.hasGoSum {
		pathsToCheck = append(pathsToCheck, path.Join(target.relPath, "go.sum"))
	}
	var findings []string
	for _, p := range pathsToCheck {
		if isDockerignored(rules, p) {
			findings = append(findings, fmt.Sprintf("path %q required by local replace %s is excluded by .dockerignore", p, target.modPath))
		}
	}
	return findings
}

func isDockerignored(rules []dockerignoreRule, relPath string) bool {
	ignored := false
	for _, rule := range rules {
		if rule.re.MatchString(relPath) {
			ignored = !rule.negated
		}
	}
	return ignored
}
