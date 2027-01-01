package main

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
)

const (
	harnessImportPath = "github.com/GroepOnline/Smart-load-orchestra/tests/integration/harness"
	harnessRelDir     = "tests/integration/harness"
	harnessDeadlineGo = "tests/integration/harness/deadline.go"
)

type integrationFileContext struct {
	rel              string
	inHarnessPkg     bool
	timeIdents       map[string]bool
	timeDotImport    bool
	harnessIdents    map[string]bool
	harnessDotImport bool
}

func newIntegrationFileContext(file *ast.File, rel string) integrationFileContext {
	slashRel := filepath.ToSlash(rel)
	ctx := integrationFileContext{
		rel:           slashRel,
		inHarnessPkg:  path.Dir(slashRel) == harnessRelDir && file.Name != nil && file.Name.Name == "harness",
		timeIdents:    map[string]bool{},
		harnessIdents: map[string]bool{},
	}
	for _, imp := range file.Imports {
		importPath, err := strconv.Unquote(imp.Path.Value)
		if err != nil {
			continue
		}
		var alias string
		if imp.Name != nil {
			alias = imp.Name.Name
		} else {
			alias = path.Base(importPath)
		}
		if alias == "_" {
			continue
		}
		switch importPath {
		case "time":
			if alias == "." {
				ctx.timeDotImport = true
			} else {
				ctx.timeIdents[alias] = true
			}
		case harnessImportPath:
			if alias == "." {
				ctx.harnessDotImport = true
			} else {
				ctx.harnessIdents[alias] = true
			}
		}
	}
	return ctx
}

func (ctx integrationFileContext) isTimeCall(expr ast.Expr, funcName string) bool {
	switch fun := unwrapParens(expr).(type) {
	case *ast.SelectorExpr:
		if fun.Sel.Name != funcName {
			return false
		}
		pkg, ok := fun.X.(*ast.Ident)
		return ok && pkg.Obj == nil && ctx.timeIdents[pkg.Name]
	case *ast.Ident:
		return ctx.timeDotImport && fun.Name == funcName && fun.Obj == nil
	}
	return false
}

func (ctx integrationFileContext) isHarnessScaledTimeoutCall(call *ast.CallExpr) bool {
	switch fun := unwrapParens(call.Fun).(type) {
	case *ast.Ident:
		if fun.Name != "ScaledTimeout" {
			return false
		}
		if ctx.inHarnessPkg {
			if fun.Obj == nil {
				return true
			}
			if ctx.rel == harnessDeadlineGo && fun.Obj.Kind == ast.Fun {
				if decl, ok := fun.Obj.Decl.(*ast.FuncDecl); ok && decl.Recv == nil {
					return true
				}
			}
			return false
		}
		return ctx.harnessDotImport && fun.Obj == nil
	case *ast.SelectorExpr:
		if fun.Sel.Name != "ScaledTimeout" {
			return false
		}
		pkg, ok := fun.X.(*ast.Ident)
		return ok && pkg.Obj == nil && ctx.harnessIdents[pkg.Name]
	}
	return false
}

func scanIntegrationTimeoutGuards(root string) ([]string, error) {
	integrationRoot := filepath.Join(root, "tests", "integration")
	info, err := os.Stat(integrationRoot)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("stat %s: %w", integrationRoot, err)
	}
	if !info.IsDir() {
		return nil, nil
	}

	var goFiles []string
	err = filepath.WalkDir(integrationRoot, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() {
			if path != integrationRoot && skippedSocketScanDirs[d.Name()] {
				return filepath.SkipDir
			}
			return nil
		}
		if strings.HasSuffix(d.Name(), ".go") {
			goFiles = append(goFiles, path)
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("walk %s: %w", integrationRoot, err)
	}
	slices.Sort(goFiles)

	var violations []string
	for _, fullPath := range goFiles {
		rel, err := filepath.Rel(root, fullPath)
		if err != nil {
			return nil, err
		}
		fileViolations, err := scanFileIntegrationTimeouts(fullPath, filepath.ToSlash(rel))
		if err != nil {
			return nil, fmt.Errorf("scan %s: %w", rel, err)
		}
		violations = append(violations, fileViolations...)
	}
	return violations, nil
}

func scanFileIntegrationTimeouts(fullPath, rel string) ([]string, error) {
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, fullPath, nil, parser.ParseComments)
	if err != nil {
		return nil, err
	}
	allowed := collectAllowLines(fset, file)
	fileCtx := newIntegrationFileContext(file, rel)
	flaggedControl := map[int]bool{}
	flaggedDeadline := map[int]bool{}
	var violations []string

	ast.Inspect(file, func(n ast.Node) bool {
		switch node := n.(type) {
		case *ast.CallExpr:
			checkControlTimeoutExprList(fset, rel, node.Args, allowed, flaggedControl, &violations)
			line := fset.Position(node.Pos()).Line
			if allowed[line] || flaggedDeadline[line] {
				return true
			}
			if isUnscaledTimeAfterCall(node, fileCtx) {
				flaggedDeadline[line] = true
				violations = append(violations, formatIntegrationDeadlineViolation(rel, line, "time.After"))
			} else if isUnscaledTimeNowAddCall(node, fileCtx) {
				flaggedDeadline[line] = true
				violations = append(violations, formatIntegrationDeadlineViolation(rel, line, "time.Now().Add"))
			}
		case *ast.CompositeLit:
			checkControlTimeoutExprList(fset, rel, node.Elts, allowed, flaggedControl, &violations)
		}
		return true
	})
	return violations, nil
}

func checkControlTimeoutExprList(fset *token.FileSet, rel string, exprs []ast.Expr, allowed, flagged map[int]bool, violations *[]string) {
	for i, expr := range exprs {
		val, ok := stringLiteralValue(expr)
		if !ok {
			continue
		}
		if strings.HasPrefix(val, "--control-timeout=") {
			line := fset.Position(expr.Pos()).Line
			if !allowed[line] && !flagged[line] {
				flagged[line] = true
				*violations = append(*violations, formatControlTimeoutViolation(rel, line))
			}
			continue
		}
		if val != "--control-timeout" || i+1 >= len(exprs) {
			continue
		}
		if _, isLit := stringLiteralValue(exprs[i+1]); !isLit {
			continue
		}
		flagLine := fset.Position(expr.Pos()).Line
		valLine := fset.Position(exprs[i+1].Pos()).Line
		if allowed[flagLine] || allowed[valLine] || flagged[valLine] {
			continue
		}
		flagged[valLine] = true
		*violations = append(*violations, formatControlTimeoutViolation(rel, valLine))
	}
}

func formatControlTimeoutViolation(rel string, line int) string {
	return fmt.Sprintf(
		"%s:%d: unscaled literal --control-timeout in integration test (use harness.ScaledTimeout(...).String() or annotate // %s)",
		rel, line, allowMarker,
	)
}

func formatIntegrationDeadlineViolation(rel string, line int, callName string) string {
	return fmt.Sprintf(
		"%s:%d: unscaled %s wait deadline in integration test (use harness.TestDeadline/harness.ScaledTimeout or annotate // %s)",
		rel, line, callName, allowMarker,
	)
}

func isUnscaledTimeAfterCall(call *ast.CallExpr, ctx integrationFileContext) bool {
	if len(call.Args) != 1 {
		return false
	}
	if !ctx.isTimeCall(call.Fun, "After") {
		return false
	}
	return !isScaledTimeoutExpr(call.Args[0], ctx) && !isNonPositiveDurationExpr(call.Args[0])
}

func isUnscaledTimeNowAddCall(call *ast.CallExpr, ctx integrationFileContext) bool {
	if len(call.Args) != 1 {
		return false
	}
	sel, ok := call.Fun.(*ast.SelectorExpr)
	if !ok || sel.Sel.Name != "Add" {
		return false
	}
	if !isTimeNowCall(sel.X, ctx) {
		return false
	}
	return !isScaledTimeoutExpr(call.Args[0], ctx) && !isNonPositiveDurationExpr(call.Args[0])
}

func isTimeNowCall(expr ast.Expr, ctx integrationFileContext) bool {
	call, ok := unwrapParens(expr).(*ast.CallExpr)
	if !ok || len(call.Args) != 0 {
		return false
	}
	return ctx.isTimeCall(call.Fun, "Now")
}

func isScaledTimeoutExpr(expr ast.Expr, ctx integrationFileContext) bool {
	switch node := unwrapParens(expr).(type) {
	case *ast.CallExpr:
		return ctx.isHarnessScaledTimeoutCall(node)
	case *ast.BinaryExpr:
		switch node.Op {
		case token.ADD, token.SUB, token.QUO:
			return isScaledTimeoutExpr(node.X, ctx) || isScaledTimeoutExpr(node.Y, ctx)
		case token.MUL:
			if dur, ok := evalDurationExpr(node.X); ok && dur == 0 {
				return false
			}
			if dur, ok := evalDurationExpr(node.Y); ok && dur == 0 {
				return false
			}
			return isScaledTimeoutExpr(node.X, ctx) || isScaledTimeoutExpr(node.Y, ctx)
		default:
			return false
		}
	case *ast.UnaryExpr:
		switch node.Op {
		case token.ADD, token.SUB:
			return isScaledTimeoutExpr(node.X, ctx)
		default:
			return false
		}
	}
	return false
}

func isNonPositiveDurationExpr(expr ast.Expr) bool {
	unwrapped := unwrapParens(expr)
	if unary, ok := unwrapped.(*ast.UnaryExpr); ok && unary.Op == token.SUB {
		return true
	}
	dur, ok := evalDurationExpr(unwrapped)
	return ok && dur <= 0
}

func unwrapParens(expr ast.Expr) ast.Expr {
	for {
		paren, ok := expr.(*ast.ParenExpr)
		if !ok {
			return expr
		}
		expr = paren.X
	}
}
