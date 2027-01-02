package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
)

const (
	defaultMaxLines         = 500
	defaultTestMaxLines     = 800
	defaultBaselinePath     = "tools/check-file-budgets/baseline.json"
	defaultTestBaselinePath = "tools/check-file-budgets/test-baseline.json"
)

var trackedGoRoots = []string{"cmd", "internal", "tools", "tests"}

type baselineFile struct {
	DefaultMaxLines     int                              `json:"default_max_lines,omitempty"`
	MaxFuncLines        int                              `json:"max_func_lines,omitempty"`
	MaxStructFields     int                              `json:"max_struct_fields,omitempty"`
	MaxStructSync       int                              `json:"max_struct_sync,omitempty"`
	MaxTypeMethods      int                              `json:"max_type_methods,omitempty"`
	MaxInternalPkgFiles int                              `json:"max_internal_pkg_files,omitempty"`
	MaxInternalPkgLines int                              `json:"max_internal_pkg_lines,omitempty"`
	Files               map[string]int                   `json:"files"`
	Functions           map[string]int                   `json:"functions,omitempty"`
	Structs             map[string]structBudget          `json:"structs,omitempty"`
	InternalPackages    map[string]internalPackageBudget `json:"internal_packages,omitempty"`
}

func isUnderTrackedGoRoot(p string) bool {
	for _, root := range trackedGoRoots {
		if strings.HasPrefix(p, root+"/") {
			return true
		}
	}
	return false
}

const (
	orchestraSDKSrcPrefix   = "packages/orchestra-sdk/src/"
	orchestraSDKTestsPrefix = "packages/orchestra-sdk/tests/"
	mobileUISrcPrefix       = "web/mobile/src/"
	mobileUITestsPrefix     = "web/mobile/tests/"
)

var mobileUIRootFiles = map[string]struct{}{
	"web/mobile/public/sw.js":     {},
	"web/mobile/vite.config.ts":   {},
	"web/mobile/svelte.config.js": {},
}

func isCheckedMobileUIFile(p string) bool {
	if _, ok := mobileUIRootFiles[p]; ok {
		return true
	}
	if !strings.HasPrefix(p, mobileUISrcPrefix) {
		return false
	}
	return strings.HasSuffix(p, ".svelte") || strings.HasSuffix(p, ".ts") || strings.HasSuffix(p, ".css")
}

var orchestraSDKGeneratedFiles = map[string]struct{}{
	"packages/orchestra-sdk/src/generated.ts":           {},
	"packages/orchestra-sdk/src/generated-control.ts":   {},
	"packages/orchestra-sdk/src/generated-node.ts":      {},
	"packages/orchestra-sdk/src/generated-telemetry.ts": {},
	"packages/orchestra-sdk/src/generated-types.ts":     {},
}

func isGeneratedOrchestraSDKFile(p string) bool {
	if _, ok := orchestraSDKGeneratedFiles[p]; ok {
		return true
	}
	if strings.Contains(p, "/generated/") {
		return true
	}
	base := filepath.Base(p)
	return strings.HasSuffix(base, ".gen.ts") || strings.HasSuffix(base, "_gen.ts")
}

func isCheckedBudgetFile(relPath string) bool {
	p := filepath.ToSlash(strings.TrimPrefix(relPath, "./"))
	if strings.HasSuffix(p, ".sh") || strings.HasSuffix(p, ".lua") {
		return true
	}
	if strings.HasPrefix(p, orchestraSDKSrcPrefix) && strings.HasSuffix(p, ".ts") {
		return !isGeneratedOrchestraSDKFile(p)
	}
	if isCheckedMobileUIFile(p) {
		return true
	}
	if !strings.HasSuffix(p, ".go") {
		return false
	}
	if strings.HasSuffix(p, "_test.go") || strings.HasSuffix(p, ".gen.go") || strings.HasSuffix(p, "_gen.go") {
		return false
	}
	return isUnderTrackedGoRoot(p)
}

func isCheckedTestBudgetFile(relPath string) bool {
	p := filepath.ToSlash(strings.TrimPrefix(relPath, "./"))
	if strings.HasPrefix(p, orchestraSDKTestsPrefix) && strings.HasSuffix(p, ".mjs") {
		return true
	}
	if strings.HasPrefix(p, mobileUITestsPrefix) && strings.HasSuffix(p, ".mjs") {
		return true
	}
	if !strings.HasSuffix(p, "_test.go") {
		return false
	}
	if strings.HasSuffix(p, "_gen_test.go") || strings.HasSuffix(p, ".gen_test.go") {
		return false
	}
	return isUnderTrackedGoRoot(p)
}

func countLines(data []byte) int {
	if len(data) == 0 {
		return 0
	}
	n := bytes.Count(data, []byte{'\n'})
	if data[len(data)-1] != '\n' {
		n++
	}
	return n
}

func loadBaselineFile(path string) (baselineFile, error) {
	raw, err := os.ReadFile(path) //nolint:gosec // internal tool reads workspace file path
	if err != nil {
		return baselineFile{}, fmt.Errorf("read baseline %s: %w", path, err)
	}
	var parsed baselineFile
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return baselineFile{}, fmt.Errorf("parse baseline %s: %w", path, err)
	}
	normalizedFiles := make(map[string]int, len(parsed.Files))
	for name, limit := range parsed.Files {
		normalizedFiles[filepath.ToSlash(strings.TrimPrefix(name, "./"))] = limit
	}
	parsed.Files = normalizedFiles
	if parsed.Functions == nil {
		parsed.Functions = map[string]int{}
	}
	if parsed.Structs == nil {
		parsed.Structs = map[string]structBudget{}
	}
	normalizedPkgs := make(map[string]internalPackageBudget, len(parsed.InternalPackages))
	for pkg, budget := range parsed.InternalPackages {
		normalizedPkgs[filepath.ToSlash(strings.TrimPrefix(pkg, "./"))] = budget
	}
	parsed.InternalPackages = normalizedPkgs
	return parsed, nil
}

func listTrackedFiles(root string) ([]string, []string, error) {
	args := append([]string{"-C", root, "ls-files", "-z", "--"}, trackedGoRoots...)
	args = append(args,
		"*.sh", "*.lua",
		"packages/orchestra-sdk/src", "packages/orchestra-sdk/tests",
		"web/mobile/src", "web/mobile/tests",
		"web/mobile/public/sw.js", "web/mobile/vite.config.ts", "web/mobile/svelte.config.js",
	)
	cmd := exec.CommandContext(context.Background(), "git", args...) //nolint:gosec // internal developer tool invokes controlled subprocess
	out, err := cmd.Output()
	if err != nil {
		return nil, nil, fmt.Errorf("git ls-files in %s: %w", root, err)
	}
	if len(out) == 0 {
		return nil, nil, nil
	}
	parts := bytes.Split(out, []byte{0})
	prodFiles := make([]string, 0, len(parts))
	testFiles := make([]string, 0, len(parts))
	for _, part := range parts {
		if len(part) == 0 {
			continue
		}
		rel := filepath.ToSlash(string(part))
		if isCheckedBudgetFile(rel) {
			prodFiles = append(prodFiles, rel)
		} else if isCheckedTestBudgetFile(rel) {
			testFiles = append(testFiles, rel)
		}
	}
	slices.Sort(prodFiles)
	slices.Sort(testFiles)
	return prodFiles, testFiles, nil
}

func countTrackedFiles(root string, files []string, match func(string) bool) (map[string]int, error) {
	counts := make(map[string]int, len(files))
	for _, rel := range files {
		if !match(rel) {
			continue
		}
		fullPath := filepath.Join(root, filepath.FromSlash(rel))
		info, err := os.Lstat(fullPath)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("stat %s: %w", rel, err)
		}
		if info.Mode()&os.ModeSymlink != 0 || info.IsDir() {
			continue
		}
		data, err := os.ReadFile(fullPath) //nolint:gosec // internal tool reads workspace file path
		if err != nil {
			return nil, fmt.Errorf("read %s: %w", rel, err)
		}
		counts[rel] = countLines(data)
	}
	return counts, nil
}

func validateFileBudget(rel string, lines, maxLines int, capValue int, ratcheted bool) string {
	if !ratcheted {
		if lines > maxLines {
			return fmt.Sprintf("%s: %d lines exceeds default budget of %d lines", rel, lines, maxLines)
		}
		return ""
	}
	if capValue <= maxLines {
		return fmt.Sprintf("%s: ratchet cap %d is at or below default budget %d; remove entry from baseline", rel, capValue, maxLines)
	}
	if lines > capValue {
		return fmt.Sprintf("%s: %d lines exceeds ratchet cap of %d lines", rel, lines, capValue)
	}
	if lines < capValue {
		if lines <= maxLines {
			return fmt.Sprintf("%s: %d lines is now within default budget %d (ratchet cap %d); remove entry from baseline", rel, lines, maxLines, capValue)
		}
		return fmt.Sprintf("%s: %d lines is below ratchet cap %d; lower ratchet cap to %d in baseline", rel, lines, capValue, lines)
	}
	return ""
}

func collectFileViolations(counts, baseline map[string]int, maxLines int) ([]string, []string) {
	names := make([]string, 0, len(counts))
	for name := range counts {
		names = append(names, name)
	}
	slices.Sort(names)

	var violations []string
	for _, rel := range names {
		capValue, ratcheted := baseline[rel]
		if msg := validateFileBudget(rel, counts[rel], maxLines, capValue, ratcheted); msg != "" {
			violations = append(violations, msg)
		}
	}

	baselineNames := make([]string, 0, len(baseline))
	for name := range baseline {
		baselineNames = append(baselineNames, name)
	}
	slices.Sort(baselineNames)
	for _, rel := range baselineNames {
		if _, ok := counts[rel]; !ok {
			violations = append(violations, fmt.Sprintf("%s: stale ratchet entry (file missing or out of scope); remove entry from baseline", rel))
		}
	}
	return names, violations
}

func writeViolations(out io.Writer, violations []string, label string) error {
	for _, msg := range violations {
		if _, err := fmt.Fprintf(out, "FAIL: %s\n", msg); err != nil {
			return err
		}
	}
	return fmt.Errorf("%s check failed with %d violation(s)", label, len(violations))
}

type fileKindCounts struct {
	goCount     int
	shCount     int
	luaCount    int
	tsCount     int
	svelteCount int
	cssCount    int
	jsCount     int
}

func countByKind(names []string) fileKindCounts {
	var c fileKindCounts
	for _, rel := range names {
		switch {
		case strings.HasSuffix(rel, ".sh"):
			c.shCount++
		case strings.HasSuffix(rel, ".lua"):
			c.luaCount++
		case strings.HasSuffix(rel, ".ts"):
			c.tsCount++
		case strings.HasSuffix(rel, ".svelte"):
			c.svelteCount++
		case strings.HasSuffix(rel, ".css"):
			c.cssCount++
		case strings.HasSuffix(rel, ".js"):
			c.jsCount++
		default:
			c.goCount++
		}
	}
	return c
}

func validateAll(out io.Writer, counts map[string]int, astScanned astScanResult, internalPkgs map[string]internalPackageBudget, b baselineFile, maxLines int) error {
	names, violations := collectFileViolations(counts, b.Files, maxLines)
	violations = append(violations, validateASTBudgets(astScanned, b)...)
	violations = append(violations, validateInternalPackageBudgets(internalPkgs, b)...)
	if len(violations) > 0 {
		return writeViolations(out, violations, "budget")
	}
	kinds := countByKind(names)
	_, err := fmt.Fprintf(out, "OK: %d tracked files (%d Go, %d shell, %d Lua, %d TS, %d Svelte, %d CSS, %d JS) within %d-line budget (%d ratcheted); %d funcs (%d ratcheted), %d types (%d ratcheted), %d internal pkgs (%d ratcheted)\n",
		len(counts), kinds.goCount, kinds.shCount, kinds.luaCount, kinds.tsCount, kinds.svelteCount, kinds.cssCount, kinds.jsCount, maxLines, len(b.Files),
		len(astScanned.Funcs), len(b.Functions), len(astScanned.Structs), len(b.Structs),
		len(internalPkgs), len(b.InternalPackages))
	return err
}

func validateTests(out io.Writer, counts map[string]int, baseline map[string]int, maxLines int) error {
	_, violations := collectFileViolations(counts, baseline, maxLines)
	if len(violations) > 0 {
		return writeViolations(out, violations, "test file line-budget")
	}
	_, err := fmt.Fprintf(out, "OK: %d tracked test files within %d-line budget (%d ratcheted)\n", len(counts), maxLines, len(baseline))
	return err
}

func resolveBaselinePath(root, path string) string {
	if filepath.IsAbs(path) {
		return path
	}
	return filepath.Join(root, path)
}

func run(args []string, out io.Writer) error {
	flags := flag.NewFlagSet("check-file-budgets", flag.ContinueOnError)
	flags.SetOutput(out)
	root := flags.String("root", ".", "repository root directory")
	maxLines := flags.Int("max-lines", defaultMaxLines, "default maximum lines per tracked Go or shell file")
	baselinePath := flags.String("baseline", defaultBaselinePath, "path to JSON ratchet baseline for production files")
	testMaxLines := flags.Int("test-max-lines", defaultTestMaxLines, "default maximum lines per tracked hand-written Go test file")
	testBaselinePath := flags.String("test-baseline", defaultTestBaselinePath, "path to JSON ratchet baseline for test files")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 || *maxLines <= 0 || *testMaxLines <= 0 || *baselinePath == "" || *testBaselinePath == "" {
		return fmt.Errorf("expected --max-lines > 0, --test-max-lines > 0, non-empty baselines, and no positional arguments")
	}

	baseline, err := loadBaselineFile(resolveBaselinePath(*root, *baselinePath))
	if err != nil {
		return err
	}
	testBaseline, err := loadBaselineFile(resolveBaselinePath(*root, *testBaselinePath))
	if err != nil {
		return err
	}
	prodFiles, testFiles, err := listTrackedFiles(*root)
	if err != nil {
		return err
	}
	prodCounts, err := countTrackedFiles(*root, prodFiles, isCheckedBudgetFile)
	if err != nil {
		return err
	}
	testCounts, err := countTrackedFiles(*root, testFiles, isCheckedTestBudgetFile)
	if err != nil {
		return err
	}
	astScanned, err := scanGoAST(*root, prodFiles)
	if err != nil {
		return err
	}
	internalPkgs, err := scanInternalPackages(*root, prodFiles)
	if err != nil {
		return err
	}
	prodErr := validateAll(out, prodCounts, astScanned, internalPkgs, baseline, *maxLines)
	testErr := validateTests(out, testCounts, testBaseline.Files, *testMaxLines)
	if prodErr != nil {
		return prodErr
	}
	return testErr
}

func main() {
	if err := run(os.Args[1:], os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
