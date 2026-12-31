package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
)

const (
	defaultMaxComplexity = 30
	defaultBaselinePath  = "tools/check-test-complexity/baseline.json"
)

var trackedGoRoots = []string{"cmd", "internal", "tools", "tests"}

type baselineFile struct {
	DefaultMaxComplexity int            `json:"default_max_complexity,omitempty"`
	Functions            map[string]int `json:"functions"`
}

func isCheckedTestFile(relPath string) bool {
	p := filepath.ToSlash(strings.TrimPrefix(relPath, "./"))
	if !strings.HasSuffix(p, "_test.go") {
		return false
	}
	if strings.HasSuffix(p, "_gen_test.go") || strings.HasSuffix(p, ".gen_test.go") {
		return false
	}
	for _, root := range trackedGoRoots {
		if strings.HasPrefix(p, root+"/") {
			return true
		}
	}
	return false
}

func loadBaseline(path string) (map[string]int, error) {
	raw, err := os.ReadFile(path) //nolint:gosec // internal tool reads workspace file path
	if err != nil {
		return nil, fmt.Errorf("read baseline %s: %w", path, err)
	}
	var parsed baselineFile
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return nil, fmt.Errorf("parse baseline %s: %w", path, err)
	}
	if parsed.Functions == nil {
		return map[string]int{}, nil
	}
	normalized := make(map[string]int, len(parsed.Functions))
	for key, limit := range parsed.Functions {
		normalized[strings.TrimPrefix(key, "./")] = limit
	}
	return normalized, nil
}

func listTrackedTestFiles(root string) ([]string, error) {
	args := append([]string{"-C", root, "ls-files", "-z", "--"}, trackedGoRoots...)
	cmd := exec.CommandContext(context.Background(), "git", args...) //nolint:gosec // internal developer tool invokes controlled subprocess
	out, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("git ls-files in %s: %w", root, err)
	}
	if len(out) == 0 {
		return nil, nil
	}
	parts := bytes.Split(out, []byte{0})
	files := make([]string, 0, len(parts))
	for _, part := range parts {
		if len(part) == 0 {
			continue
		}
		rel := filepath.ToSlash(string(part))
		if isCheckedTestFile(rel) {
			files = append(files, rel)
		}
	}
	slices.Sort(files)
	return files, nil
}

func formatExprType(expr ast.Expr) string {
	switch t := expr.(type) {
	case *ast.Ident:
		return t.Name
	case *ast.StarExpr:
		return "*" + formatExprType(t.X)
	case *ast.IndexExpr:
		return formatExprType(t.X)
	case *ast.IndexListExpr:
		return formatExprType(t.X)
	case *ast.SelectorExpr:
		return formatExprType(t.X) + "." + t.Sel.Name
	default:
		return ""
	}
}

func funcDeclName(fn *ast.FuncDecl) string {
	if fn.Recv == nil || len(fn.Recv.List) == 0 {
		return fn.Name.Name
	}
	recv := formatExprType(fn.Recv.List[0].Type)
	return fmt.Sprintf("(%s).%s", recv, fn.Name.Name)
}

func cyclomaticComplexity(body *ast.BlockStmt) int {
	if body == nil {
		return 1
	}
	complexity := 1
	ast.Inspect(body, func(n ast.Node) bool {
		switch node := n.(type) {
		case *ast.IfStmt, *ast.ForStmt, *ast.RangeStmt:
			complexity++
		case *ast.CaseClause:
			if node.List != nil {
				complexity++
			}
		case *ast.CommClause:
			if node.Comm != nil {
				complexity++
			}
		case *ast.BinaryExpr:
			if node.Op == token.LAND || node.Op == token.LOR {
				complexity++
			}
		}
		return true
	})
	return complexity
}

func scanTestFileComplexities(relPath, fullPath string, out map[string]int) error {
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, fullPath, nil, 0)
	if err != nil {
		return fmt.Errorf("parse %s: %w", relPath, err)
	}
	for _, decl := range file.Decls {
		fn, ok := decl.(*ast.FuncDecl)
		if !ok || fn.Body == nil {
			continue
		}
		key := relPath + ":" + funcDeclName(fn)
		c := cyclomaticComplexity(fn.Body)
		if prev, exists := out[key]; !exists || c > prev {
			out[key] = c
		}
	}
	return nil
}

func collectComplexities(root string, files []string) (map[string]int, error) {
	results := make(map[string]int)
	for _, rel := range files {
		if !isCheckedTestFile(rel) {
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
		if err := scanTestFileComplexities(rel, fullPath, results); err != nil {
			return nil, err
		}
	}
	return results, nil
}

func validateFuncComplexity(key string, complexity, maxComplexity, capValue int, ratcheted bool) string {
	if !ratcheted {
		if complexity > maxComplexity {
			return fmt.Sprintf("%s: complexity %d exceeds default cap of %d", key, complexity, maxComplexity)
		}
		return ""
	}
	if capValue <= maxComplexity {
		return fmt.Sprintf("%s: ratchet cap %d is at or below default cap %d; remove entry from baseline", key, capValue, maxComplexity)
	}
	if complexity > capValue {
		return fmt.Sprintf("%s: complexity %d exceeds ratchet cap of %d", key, complexity, capValue)
	}
	if complexity < capValue {
		if complexity <= maxComplexity {
			return fmt.Sprintf("%s: complexity %d is now within default cap %d (ratchet cap %d); remove entry from baseline", key, complexity, maxComplexity, capValue)
		}
		return fmt.Sprintf("%s: complexity %d is below ratchet cap %d; lower ratchet cap to %d in baseline", key, complexity, capValue, complexity)
	}
	return ""
}

func validate(out io.Writer, complexities, baseline map[string]int, maxComplexity int) error {
	keys := make([]string, 0, len(complexities))
	for k := range complexities {
		keys = append(keys, k)
	}
	slices.Sort(keys)

	var violations []string
	for _, key := range keys {
		capValue, ratcheted := baseline[key]
		if msg := validateFuncComplexity(key, complexities[key], maxComplexity, capValue, ratcheted); msg != "" {
			violations = append(violations, msg)
		}
	}

	baselineKeys := make([]string, 0, len(baseline))
	for k := range baseline {
		baselineKeys = append(baselineKeys, k)
	}
	slices.Sort(baselineKeys)
	for _, key := range baselineKeys {
		if _, ok := complexities[key]; !ok {
			violations = append(violations, fmt.Sprintf("%s: stale ratchet entry (function missing or renamed); remove entry from baseline", key))
		}
	}

	if len(violations) > 0 {
		for _, msg := range violations {
			if _, err := fmt.Fprintf(out, "FAIL: %s\n", msg); err != nil {
				return err
			}
		}
		return fmt.Errorf("test complexity check failed with %d violation(s)", len(violations))
	}
	_, err := fmt.Fprintf(out, "OK: %d test functions within complexity cap %d (%d ratcheted)\n", len(complexities), maxComplexity, len(baseline))
	return err
}

func run(args []string, out io.Writer) error {
	flags := flag.NewFlagSet("check-test-complexity", flag.ContinueOnError)
	flags.SetOutput(out)
	root := flags.String("root", ".", "repository root directory")
	maxComplexity := flags.Int("max-complexity", defaultMaxComplexity, "default maximum cyclomatic complexity per tracked test function")
	baselinePath := flags.String("baseline", defaultBaselinePath, "path to JSON ratchet baseline")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 || *maxComplexity <= 0 || *baselinePath == "" {
		return fmt.Errorf("expected --max-complexity > 0, non-empty --baseline, and no positional arguments")
	}

	resolvedBaseline := *baselinePath
	if !filepath.IsAbs(resolvedBaseline) {
		resolvedBaseline = filepath.Join(*root, resolvedBaseline)
	}
	baseline, err := loadBaseline(resolvedBaseline)
	if err != nil {
		return err
	}
	files, err := listTrackedTestFiles(*root)
	if err != nil {
		return err
	}
	complexities, err := collectComplexities(*root, files)
	if err != nil {
		return err
	}
	return validate(out, complexities, baseline, *maxComplexity)
}

func main() {
	if err := run(os.Args[1:], os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
