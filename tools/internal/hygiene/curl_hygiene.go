package hygiene

import (
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
)

// CurlHygieneOptions configures the curl retry/timeout hygiene check.
type CurlHygieneOptions struct {
	RepoRoot string
}

// CheckCurlHygiene verifies that curl downloads in GNUmakefile, .github/actions/*,
// .github/workflows/*, and tools/*.sh specify both --retry and --max-time flags.
// Returns 0 if all files pass, or 1 if any bare curl download is found or cannot be read.
func CheckCurlHygiene(opts CurlHygieneOptions, stderr io.Writer) int {
	root := opts.RepoRoot
	if root == "" {
		root = "."
	}

	targets, err := collectCurlHygieneTargets(root)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "FAIL: cannot collect curl hygiene targets: %v\n", err)
		return 1
	}

	var problems []string
	for _, rel := range targets {
		raw, readErr := os.ReadFile(filepath.Join(root, rel))
		if readErr != nil {
			problems = append(problems, fmt.Sprintf("cannot read %s: %v", rel, readErr))
			continue
		}
		problems = append(problems, ScanCurlHygiene(rel, string(raw))...)
	}

	if len(problems) > 0 {
		for _, p := range problems {
			_, _ = fmt.Fprintf(stderr, "FAIL: %s\n", p)
		}
		return 1
	}
	return 0
}

func collectCurlHygieneTargets(root string) ([]string, error) {
	seen := make(map[string]struct{})
	add := func(rel string) {
		seen[filepath.ToSlash(rel)] = struct{}{}
	}

	if info, err := os.Stat(filepath.Join(root, "GNUmakefile")); err == nil && !info.IsDir() {
		add("GNUmakefile")
	}
	for _, dir := range []string{filepath.Join(".github", "actions"), filepath.Join(".github", "workflows")} {
		if err := walkYAMLAndShellFiles(root, dir, add); err != nil {
			return nil, err
		}
	}
	collectToolsShellScripts(root, add)

	targets := make([]string, 0, len(seen))
	for rel := range seen {
		targets = append(targets, rel)
	}
	slices.Sort(targets)
	return targets, nil
}

func walkYAMLAndShellFiles(root, relDir string, add func(string)) error {
	absDir := filepath.Join(root, relDir)
	info, err := os.Stat(absDir)
	if err != nil || !info.IsDir() {
		return nil
	}
	return filepath.WalkDir(absDir, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil || d.IsDir() {
			return walkErr
		}
		if !isWorkflowOrShellExt(filepath.Ext(d.Name())) {
			return nil
		}
		rel, relErr := filepath.Rel(root, path)
		if relErr != nil {
			return relErr
		}
		add(rel)
		return nil
	})
}

func isWorkflowOrShellExt(ext string) bool {
	switch strings.ToLower(ext) {
	case ".yml", ".yaml", ".sh":
		return true
	default:
		return false
	}
}

func collectToolsShellScripts(root string, add func(string)) {
	entries, err := os.ReadDir(filepath.Join(root, "tools"))
	if err != nil {
		return
	}
	for _, entry := range entries {
		if !entry.IsDir() && strings.EqualFold(filepath.Ext(entry.Name()), ".sh") {
			add(filepath.Join("tools", entry.Name()))
		}
	}
}

type logicalLine struct {
	startLine int
	text      string
}

// ScanCurlHygiene scans a single file's contents and returns hygiene violations
// for any curl download invocation missing --retry or --max-time.
func ScanCurlHygiene(relPath, content string) []string {
	var problems []string
	for _, ll := range joinContinuationLines(content) {
		for _, seg := range splitShellSegments(ll.text) {
			if violation := checkCurlSegment(relPath, ll.startLine, seg); violation != "" {
				problems = append(problems, violation)
			}
		}
	}
	return problems
}

func joinContinuationLines(content string) []logicalLine {
	rawLines := strings.Split(strings.ReplaceAll(content, "\r\n", "\n"), "\n")
	var out []logicalLine
	var buf strings.Builder
	startLine := 0

	for idx, raw := range rawLines {
		trimmed := strings.TrimSpace(raw)
		if buf.Len() == 0 {
			if trimmed == "" || strings.HasPrefix(trimmed, "#") {
				continue
			}
			startLine = idx + 1
		}
		if strings.HasSuffix(trimmed, `\`) {
			appendSpaced(&buf, strings.TrimSpace(strings.TrimSuffix(trimmed, `\`)))
			continue
		}
		appendSpaced(&buf, trimmed)
		out = append(out, logicalLine{startLine: startLine, text: buf.String()})
		buf.Reset()
	}
	if buf.Len() > 0 {
		out = append(out, logicalLine{startLine: startLine, text: buf.String()})
	}
	return out
}

func appendSpaced(buf *strings.Builder, piece string) {
	if buf.Len() > 0 {
		buf.WriteByte(' ')
	}
	buf.WriteString(piece)
}

type shellSegmentSplitter struct {
	segments   []string
	cur        strings.Builder
	inSingle   bool
	inDouble   bool
	substDepth int
}

func (s *shellSegmentSplitter) flush() {
	if seg := strings.TrimSpace(s.cur.String()); seg != "" {
		s.segments = append(s.segments, seg)
	}
	s.cur.Reset()
}

func (s *shellSegmentSplitter) handleDoubleQuoted(line string, i int) int {
	ch := line[i]
	if ch == '\\' && i+1 < len(line) {
		s.cur.WriteByte(ch)
		s.cur.WriteByte(line[i+1])
		return i + 1
	}
	if ch == '$' && i+1 < len(line) && line[i+1] == '(' {
		s.flush()
		s.substDepth++
		return i + 1
	}
	if ch == '`' {
		s.flush()
		return i
	}
	if ch == '"' {
		s.inDouble = false
	}
	s.cur.WriteByte(ch)
	return i
}

func (s *shellSegmentSplitter) handleUnquoted(line string, i int) (int, bool) {
	ch := line[i]
	switch ch {
	case '\'':
		s.inSingle = true
		s.cur.WriteByte(ch)
	case '"':
		if s.substDepth == 0 {
			s.inDouble = true
		}
		s.cur.WriteByte(ch)
	case '#':
		s.flush()
		return i, true
	case ';', '|', '`':
		s.flush()
	case '(':
		s.flush()
		if s.substDepth > 0 {
			s.substDepth++
		}
	case ')':
		s.flush()
		if s.substDepth > 0 {
			s.substDepth--
		}
	case '&':
		return s.handleAmpersand(line, i), false
	case '$':
		return s.handleDollar(line, i), false
	default:
		s.cur.WriteByte(ch)
	}
	return i, false
}

func (s *shellSegmentSplitter) handleAmpersand(line string, i int) int {
	if i+1 < len(line) && line[i+1] == '&' {
		s.flush()
		return i + 1
	}
	s.cur.WriteByte('&')
	return i
}

func (s *shellSegmentSplitter) handleDollar(line string, i int) int {
	if i+1 < len(line) && line[i+1] == '(' {
		s.flush()
		if s.inDouble {
			s.substDepth++
		}
		return i + 1
	}
	s.cur.WriteByte('$')
	return i
}

func splitShellSegments(line string) []string {
	var splitter shellSegmentSplitter
	for i := 0; i < len(line); i++ {
		if splitter.inSingle {
			if line[i] == '\'' {
				splitter.inSingle = false
			}
			splitter.cur.WriteByte(line[i])
			continue
		}
		if splitter.inDouble && splitter.substDepth == 0 {
			i = splitter.handleDoubleQuoted(line, i)
			continue
		}
		nextIdx, done := splitter.handleUnquoted(line, i)
		if done {
			return splitter.segments
		}
		i = nextIdx
	}
	splitter.flush()
	return splitter.segments
}

var shellControlKeywords = map[string]struct{}{
	"if":    {},
	"elif":  {},
	"then":  {},
	"else":  {},
	"do":    {},
	"while": {},
	"until": {},
	"!":     {},
}

func stripCommandPrefixes(seg string) []string {
	cleaned := strings.TrimSpace(strings.TrimLeft(strings.TrimSpace(seg), "@-+"))
	if strings.HasPrefix(cleaned, "run:") {
		cleaned = strings.TrimSpace(strings.TrimPrefix(cleaned, "run:"))
	}
	tokens := strings.Fields(cleaned)
	for len(tokens) > 0 {
		tok := tokens[0]
		if _, isKeyword := shellControlKeywords[tok]; isKeyword || isEnvAssignment(tok) {
			tokens = tokens[1:]
			continue
		}
		break
	}
	return tokens
}

func inspectCurlFlags(args []string) (bool, []string) {
	hasRetry := false
	hasMaxTime := false
	for _, arg := range args {
		if arg == "--help" || arg == "-h" || arg == "--version" || arg == "-V" {
			return true, nil
		}
		if arg == "--retry" || strings.HasPrefix(arg, "--retry=") {
			hasRetry = true
		}
		if arg == "--max-time" || strings.HasPrefix(arg, "--max-time=") {
			hasMaxTime = true
		}
	}
	var missing []string
	if !hasRetry {
		missing = append(missing, "--retry")
	}
	if !hasMaxTime {
		missing = append(missing, "--max-time")
	}
	return false, missing
}

func checkCurlSegment(relPath string, lineNum int, seg string) string {
	tokens := stripCommandPrefixes(seg)
	if len(tokens) == 0 {
		return ""
	}
	cmd := strings.TrimLeft(tokens[0], "@-+")
	if cmd != "curl" && !strings.HasSuffix(cmd, "/curl") {
		return ""
	}
	skip, missing := inspectCurlFlags(tokens[1:])
	if skip || len(missing) == 0 {
		return ""
	}
	return fmt.Sprintf(
		"%s:%d invokes curl without required %s flag(s); harden remote downloads with --retry 5 --retry-delay 2 --connect-timeout 15 --max-time 120",
		relPath,
		lineNum,
		strings.Join(missing, " and "),
	)
}

func isEnvAssignment(tok string) bool {
	eq := strings.IndexByte(tok, '=')
	if eq <= 0 {
		return false
	}
	name := tok[:eq]
	for i := 0; i < len(name); i++ {
		c := name[i]
		isAlpha := (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || c == '_'
		isDigit := c >= '0' && c <= '9'
		if (i == 0 && !isAlpha) || (!isAlpha && !isDigit) {
			return false
		}
	}
	return true
}
