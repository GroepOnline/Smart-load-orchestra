package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"
)

const (
	defaultBaselinePath = "tools/check-runtime-flake-guards/baseline.json"
	allowMarker         = "flake-guard:allow"
)

type fileCounts struct {
	SubsecondSleeps int `json:"subsecond_sleeps,omitempty"`
	RealClocks      int `json:"real_clocks,omitempty"`
}

type baselineFile struct {
	Files map[string]fileCounts `json:"files"`
}

func loadBaseline(path string) (map[string]fileCounts, error) {
	raw, err := os.ReadFile(path) //nolint:gosec // internal lint tool reads workspace baseline path
	if err != nil {
		return nil, fmt.Errorf("read baseline %s: %w", path, err)
	}
	var parsed baselineFile
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return nil, fmt.Errorf("parse baseline %s: %w", path, err)
	}
	out := make(map[string]fileCounts, len(parsed.Files))
	for name, counts := range parsed.Files {
		out[filepath.ToSlash(strings.TrimPrefix(name, "./"))] = counts
	}
	return out, nil
}

func collectAllowLines(fset *token.FileSet, file *ast.File) map[int]bool {
	allowed := map[int]bool{}
	for _, cg := range file.Comments {
		for _, c := range cg.List {
			if strings.Contains(c.Text, allowMarker) {
				allowed[fset.Position(c.Pos()).Line] = true
			}
		}
	}
	return allowed
}

var timeDurationUnits = map[string]time.Duration{
	"Nanosecond":  time.Nanosecond,
	"Microsecond": time.Microsecond,
	"Millisecond": time.Millisecond,
	"Second":      time.Second,
	"Minute":      time.Minute,
	"Hour":        time.Hour,
}

func evalDurationBinary(e *ast.BinaryExpr) (float64, bool) {
	left, okL := evalDurationFloat(e.X)
	right, okR := evalDurationFloat(e.Y)
	if !okL || !okR {
		return 0, false
	}
	switch e.Op {
	case token.MUL:
		return left * right, true
	case token.QUO:
		if right == 0 {
			return 0, false
		}
		return left / right, true
	default:
		return 0, false
	}
}

func evalDurationFloat(expr ast.Expr) (float64, bool) {
	switch e := expr.(type) {
	case *ast.ParenExpr:
		return evalDurationFloat(e.X)
	case *ast.SelectorExpr:
		pkg, ok := e.X.(*ast.Ident)
		if !ok || pkg.Name != "time" {
			return 0, false
		}
		unit, ok := timeDurationUnits[e.Sel.Name]
		return float64(unit), ok
	case *ast.BasicLit:
		switch e.Kind {
		case token.INT:
			v, err := strconv.ParseInt(e.Value, 0, 64)
			return float64(v), err == nil
		case token.FLOAT:
			v, err := strconv.ParseFloat(e.Value, 64)
			return v, err == nil
		default:
			return 0, false
		}
	case *ast.BinaryExpr:
		return evalDurationBinary(e)
	}
	return 0, false
}

func evalDurationExpr(expr ast.Expr) (time.Duration, bool) {
	val, ok := evalDurationFloat(expr)
	if !ok || math.IsNaN(val) || math.IsInf(val, 0) || val > float64(math.MaxInt64) || val < float64(math.MinInt64) {
		return 0, false
	}
	return time.Duration(val), true
}

func isSubsecondSleep(call *ast.CallExpr) bool {
	if len(call.Args) != 1 {
		return false
	}
	sel, ok := call.Fun.(*ast.SelectorExpr)
	if !ok || sel.Sel.Name != "Sleep" {
		return false
	}
	pkg, ok := sel.X.(*ast.Ident)
	if !ok || pkg.Name != "time" {
		return false
	}
	dur, ok := evalDurationExpr(call.Args[0])
	return ok && dur > 0 && dur < time.Second
}

func isUnguardedRealClock(lit *ast.CompositeLit) bool {
	id, ok := lit.Type.(*ast.Ident)
	if !ok {
		return false
	}
	return id.Name == "realClock" || id.Name == "daemonTestClock"
}

func scanTestFile(fullPath string) (fileCounts, error) {
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, fullPath, nil, parser.ParseComments)
	if err != nil {
		return fileCounts{}, err
	}
	allowed := collectAllowLines(fset, file)
	var counts fileCounts
	ast.Inspect(file, func(n ast.Node) bool {
		switch node := n.(type) {
		case *ast.CallExpr:
			line := fset.Position(node.Pos()).Line
			if !allowed[line] && isSubsecondSleep(node) {
				counts.SubsecondSleeps++
			}
		case *ast.CompositeLit:
			line := fset.Position(node.Pos()).Line
			if !allowed[line] && isUnguardedRealClock(node) {
				counts.RealClocks++
			}
		}
		return true
	})
	return counts, nil
}

func validateMetric(rel, label string, got, capVal int) string {
	if got > capVal {
		if capVal == 0 {
			return fmt.Sprintf("%s: found %d %s (use fakeTimerClock/barriers or annotate // %s)", rel, got, label, allowMarker)
		}
		return fmt.Sprintf("%s: %d %s exceeds ratchet cap %d", rel, got, label, capVal)
	}
	if got < capVal {
		return fmt.Sprintf("%s: %d %s is below ratchet cap %d; lower ratchet in baseline", rel, got, label, capVal)
	}
	return ""
}

func validateCounts(out io.Writer, scanned, baseline map[string]fileCounts, extraViolations []string) error {
	names := make([]string, 0, len(scanned))
	for name := range scanned {
		names = append(names, name)
	}
	slices.Sort(names)

	var violations []string
	for _, rel := range names {
		got := scanned[rel]
		capCounts := baseline[rel]
		if msg := validateMetric(rel, "sub-second time.Sleep call(s)", got.SubsecondSleeps, capCounts.SubsecondSleeps); msg != "" {
			violations = append(violations, msg)
		}
		if msg := validateMetric(rel, "unguarded realClock/daemonTestClock literal(s)", got.RealClocks, capCounts.RealClocks); msg != "" {
			violations = append(violations, msg)
		}
	}

	baselineNames := make([]string, 0, len(baseline))
	for name := range baseline {
		baselineNames = append(baselineNames, name)
	}
	slices.Sort(baselineNames)
	for _, rel := range baselineNames {
		if _, ok := scanned[rel]; !ok {
			violations = append(violations, fmt.Sprintf("%s: stale ratchet entry; remove from baseline", rel))
		} else if baseline[rel] == (fileCounts{}) {
			violations = append(violations, fmt.Sprintf("%s: zero ratchet entry; remove from baseline", rel))
		}
	}
	violations = append(violations, extraViolations...)

	if len(violations) > 0 {
		for _, msg := range violations {
			if _, err := fmt.Fprintf(out, "FAIL: %s\n", msg); err != nil {
				return err
			}
		}
		return fmt.Errorf("runtime flake-guard check failed with %d violation(s)", len(violations))
	}
	_, err := fmt.Fprintf(out, "OK: %d runtime test files verified against flake-guard ratchet (%d ratcheted)\n", len(scanned), len(baseline))
	return err
}

func run(args []string, out io.Writer) error {
	flags := flag.NewFlagSet("check-runtime-flake-guards", flag.ContinueOnError)
	flags.SetOutput(out)
	root := flags.String("root", ".", "repository root directory")
	baselinePath := flags.String("baseline", defaultBaselinePath, "path to flake-guard ratchet baseline JSON")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 || *baselinePath == "" {
		return fmt.Errorf("expected non-empty --baseline and no positional arguments")
	}
	resolvedBaseline := *baselinePath
	if !filepath.IsAbs(resolvedBaseline) {
		resolvedBaseline = filepath.Join(*root, resolvedBaseline)
	}
	baseline, err := loadBaseline(resolvedBaseline)
	if err != nil {
		return err
	}
	pattern := filepath.Join(*root, "internal", "runtime", "*_test.go")
	matches, err := filepath.Glob(pattern)
	if err != nil {
		return fmt.Errorf("glob %s: %w", pattern, err)
	}
	slices.Sort(matches)
	scanned := make(map[string]fileCounts, len(matches))
	for _, fullPath := range matches {
		rel, err := filepath.Rel(*root, fullPath)
		if err != nil {
			return err
		}
		counts, err := scanTestFile(fullPath)
		if err != nil {
			return fmt.Errorf("scan %s: %w", rel, err)
		}
		scanned[filepath.ToSlash(rel)] = counts
	}
	socketViolations, err := scanRepoUnixSocketTempDirs(*root)
	if err != nil {
		return err
	}
	integrationViolations, err := scanIntegrationTimeoutGuards(*root)
	if err != nil {
		return err
	}
	extraViolations := append(socketViolations, integrationViolations...)
	return validateCounts(out, scanned, baseline, extraViolations)
}

func main() {
	if err := run(os.Args[1:], os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
