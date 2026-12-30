package hygiene

import (
	"fmt"
	"io"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
)

// CurlHygieneOptions configures the curl retry/timeout hygiene check.
type CurlHygieneOptions struct {
	RepoRoot string
}

// CheckCurlHygiene verifies that curl downloads in GNUmakefile, .github/actions/*,
// .github/workflows/*, and tools/*.sh specify effective positive --retry and finite
// positive --max-time flags.
// Returns 0 if all files pass, or 1 if any unhardened curl download is found or cannot be read.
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
		raw, readErr := os.ReadFile(filepath.Join(root, rel)) //nolint:gosec // internal tool reads workspace file path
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
		return nil //nolint:nilerr // skip missing or non-directory target paths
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
// for any curl download invocation missing an effective positive --retry or finite
// positive --max-time value.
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
		if before, ok := strings.CutSuffix(trimmed, `\`); ok {
			appendSpaced(&buf, strings.TrimSpace(before))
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
	if after, ok := strings.CutPrefix(cleaned, "run:"); ok {
		cleaned = strings.TrimSpace(after)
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
	retryValid := false
	maxTimeValid := false
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "--" {
			break
		}
		if arg == "--help" || arg == "-h" || arg == "--version" || arg == "-V" {
			return true, nil
		}
		if val, consumed, ok := matchCurlOptionValue(args, i, "--retry", ""); ok {
			retryValid = isPositiveInt(val)
			i += consumed
			continue
		}
		if val, consumed, ok := matchCurlOptionValue(args, i, "--max-time", "-m"); ok {
			maxTimeValid = isPositiveFiniteFloat(val)
			i += consumed
		}
	}
	var missing []string
	if !retryValid {
		missing = append(missing, "--retry")
	}
	if !maxTimeValid {
		missing = append(missing, "--max-time")
	}
	return false, missing
}

func matchCurlOptionValue(args []string, idx int, longFlag, shortFlag string) (string, int, bool) {
	arg := args[idx]
	if arg == longFlag {
		if idx+1 < len(args) {
			return stripShellQuotes(args[idx+1]), 1, true
		}
		return "", 0, true
	}
	if val, ok := strings.CutPrefix(arg, longFlag+"="); ok {
		return stripShellQuotes(val), 0, true
	}
	if shortFlag != "" {
		if arg == shortFlag {
			if idx+1 < len(args) {
				return stripShellQuotes(args[idx+1]), 1, true
			}
			return "", 0, true
		}
		if val, ok := strings.CutPrefix(arg, shortFlag); ok {
			return stripShellQuotes(val), 0, true
		}
	}
	return "", 0, false
}

func stripShellQuotes(s string) string {
	if len(s) >= 2 {
		if (s[0] == '"' && s[len(s)-1] == '"') || (s[0] == '\'' && s[len(s)-1] == '\'') {
			return s[1 : len(s)-1]
		}
	}
	return s
}

func isPositiveInt(s string) bool {
	if s == "" {
		return false
	}
	n, err := strconv.ParseInt(s, 10, 64)
	return err == nil && n > 0
}

func isPositiveFiniteFloat(s string) bool {
	if s == "" || strings.ContainsRune(s, '_') {
		return false
	}
	v, err := strconv.ParseFloat(s, 64)
	return err == nil && !math.IsNaN(v) && !math.IsInf(v, 0) && v > 0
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
		"%s:%d invokes curl without required %s flag(s) (positive --retry and finite positive --max-time); harden remote downloads with --retry 5 --retry-delay 2 --connect-timeout 15 --max-time 120",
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
