package main

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
)

var skippedSocketScanDirs = map[string]bool{
	".git":         true,
	".bin":         true,
	"vendor":       true,
	"node_modules": true,
	"third_party":  true,
}

func scanRepoUnixSocketTempDirs(root string) ([]string, error) {
	var testFiles []string
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() {
			if path != root && skippedSocketScanDirs[d.Name()] {
				return filepath.SkipDir
			}
			return nil
		}
		if strings.HasSuffix(d.Name(), "_test.go") {
			testFiles = append(testFiles, path)
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("walk %s: %w", root, err)
	}
	slices.Sort(testFiles)

	var violations []string
	for _, fullPath := range testFiles {
		rel, err := filepath.Rel(root, fullPath)
		if err != nil {
			return nil, err
		}
		fileViolations, err := scanFileUnixSocketTempDirs(fullPath, filepath.ToSlash(rel))
		if err != nil {
			return nil, fmt.Errorf("scan %s: %w", rel, err)
		}
		violations = append(violations, fileViolations...)
	}
	return violations, nil
}

func scanFileUnixSocketTempDirs(fullPath, rel string) ([]string, error) {
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, fullPath, nil, parser.ParseComments)
	if err != nil {
		return nil, err
	}
	allowed := collectAllowLines(fset, file)
	var violations []string
	for _, decl := range file.Decls {
		fn, ok := decl.(*ast.FuncDecl)
		if !ok || fn.Body == nil {
			continue
		}
		violations = append(violations, scanFuncUnixSocketTempDirs(fset, rel, fn.Body, allowed)...)
	}
	return violations, nil
}

func scanFuncUnixSocketTempDirs(fset *token.FileSet, rel string, body *ast.BlockStmt, allowed map[int]bool) []string {
	tempVars := map[string]bool{}
	var violations []string
	flaggedLines := map[int]bool{}

	ast.Inspect(body, func(n ast.Node) bool {
		switch node := n.(type) {
		case *ast.AssignStmt:
			recordTempDirAssignments(node, tempVars)
		case *ast.CallExpr:
			line := fset.Position(node.Pos()).Line
			if !allowed[line] && !flaggedLines[line] && isTempDirSocketCall(node, tempVars) {
				flaggedLines[line] = true
				violations = append(violations, formatUnixSocketViolation(rel, line))
			}
		case *ast.BinaryExpr:
			line := fset.Position(node.Pos()).Line
			if !allowed[line] && !flaggedLines[line] && isTempDirSocketConcat(node, tempVars) {
				flaggedLines[line] = true
				violations = append(violations, formatUnixSocketViolation(rel, line))
			}
		}
		return true
	})
	return violations
}

func formatUnixSocketViolation(rel string, line int) string {
	return fmt.Sprintf(
		"%s:%d: unix socket path derived from t.TempDir()/TMPDIR can exceed Linux 107-byte AF_UNIX sun_path limit on self-hosted runners (use os.MkdirTemp(\"/tmp\", \"slo-sock-*\") or annotate // %s)",
		rel, line, allowMarker,
	)
}

func recordTempDirAssignments(stmt *ast.AssignStmt, tempVars map[string]bool) {
	if len(stmt.Rhs) == 1 && len(stmt.Lhs) >= 1 {
		if id, ok := stmt.Lhs[0].(*ast.Ident); ok && id.Name != "_" {
			if isTempDirExpr(stmt.Rhs[0], tempVars) {
				tempVars[id.Name] = true
			}
		}
		return
	}
	limit := min(len(stmt.Lhs), len(stmt.Rhs))
	for i := range limit {
		if id, ok := stmt.Lhs[i].(*ast.Ident); ok && id.Name != "_" {
			if isTempDirExpr(stmt.Rhs[i], tempVars) {
				tempVars[id.Name] = true
			}
		}
	}
}

func isTempDirExpr(expr ast.Expr, tempVars map[string]bool) bool {
	switch e := expr.(type) {
	case *ast.ParenExpr:
		return isTempDirExpr(e.X, tempVars)
	case *ast.Ident:
		return tempVars[e.Name]
	case *ast.CallExpr:
		return isTempDirCall(e, tempVars)
	}
	return false
}

func isTempDirCall(call *ast.CallExpr, tempVars map[string]bool) bool {
	sel, ok := call.Fun.(*ast.SelectorExpr)
	if !ok {
		return false
	}
	switch sel.Sel.Name {
	case "TempDir":
		return len(call.Args) == 0
	case "MkdirTemp":
		return isTempDirMkdirTempCall(sel, call.Args, tempVars)
	case "Join":
		return isTempDirJoinCall(sel, call.Args, tempVars)
	}
	return false
}

func isTempDirMkdirTempCall(sel *ast.SelectorExpr, args []ast.Expr, tempVars map[string]bool) bool {
	pkg, ok := sel.X.(*ast.Ident)
	if !ok || pkg.Name != "os" || len(args) < 1 {
		return false
	}
	if s, ok := stringLiteralValue(args[0]); ok && s == "" {
		return true
	}
	return isTempDirExpr(args[0], tempVars)
}

func isTempDirJoinCall(sel *ast.SelectorExpr, args []ast.Expr, tempVars map[string]bool) bool {
	pkg, ok := sel.X.(*ast.Ident)
	if !ok || (pkg.Name != "filepath" && pkg.Name != "path") {
		return false
	}
	for _, arg := range args {
		if isTempDirExpr(arg, tempVars) {
			return true
		}
	}
	return false
}

func isTempDirSocketCall(call *ast.CallExpr, tempVars map[string]bool) bool {
	sel, ok := call.Fun.(*ast.SelectorExpr)
	if !ok {
		return false
	}
	pkg, ok := sel.X.(*ast.Ident)
	if !ok {
		return false
	}
	isJoin := (pkg.Name == "filepath" || pkg.Name == "path") && sel.Sel.Name == "Join"
	isSprintf := pkg.Name == "fmt" && sel.Sel.Name == "Sprintf"
	if !isJoin && !isSprintf {
		return false
	}
	hasTempDir := false
	hasSockLit := false
	for _, arg := range call.Args {
		if isTempDirExpr(arg, tempVars) {
			hasTempDir = true
		}
		if containsSockLiteral(arg) {
			hasSockLit = true
		}
	}
	return hasTempDir && hasSockLit
}

func isTempDirSocketConcat(expr *ast.BinaryExpr, tempVars map[string]bool) bool {
	if expr.Op != token.ADD {
		return false
	}
	return (isTempDirExpr(expr.X, tempVars) && containsSockLiteral(expr.Y)) ||
		(isTempDirExpr(expr.Y, tempVars) && containsSockLiteral(expr.X))
}

func containsSockLiteral(expr ast.Expr) bool {
	s, ok := stringLiteralValue(expr)
	return ok && strings.Contains(s, ".sock")
}

func stringLiteralValue(expr ast.Expr) (string, bool) {
	lit, ok := expr.(*ast.BasicLit)
	if !ok || lit.Kind != token.STRING {
		return "", false
	}
	val, err := strconv.Unquote(lit.Value)
	if err != nil {
		return "", false
	}
	return val, true
}
