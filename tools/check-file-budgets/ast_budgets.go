package main

import (
	"cmp"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"slices"
	"strings"
)

const (
	defaultMaxFuncLines    = 100
	defaultMaxStructFields = 25
	defaultMaxStructSync   = 2
	defaultMaxTypeMethods  = 30
)

type structBudget struct {
	Fields         int `json:"fields"`
	SyncPrimitives int `json:"sync_primitives"`
	Methods        int `json:"methods"`
}

type funcMetric struct {
	Key       string
	File      string
	StartLine int
	EndLine   int
	Lines     int
}

type structMetric struct {
	Key            string
	File           string
	Line           int
	SyncFile       string
	SyncLine       int
	Fields         int
	SyncPrimitives int
	Methods        int
	IsStruct       bool
}

type astScanResult struct {
	Funcs   []funcMetric
	Structs []structMetric
}

type astLimits struct {
	MaxFuncLines    int
	MaxStructFields int
	MaxStructSync   int
	MaxTypeMethods  int
}

func effectiveASTLimits(b baselineFile) astLimits {
	lim := astLimits{
		MaxFuncLines:    defaultMaxFuncLines,
		MaxStructFields: defaultMaxStructFields,
		MaxStructSync:   defaultMaxStructSync,
		MaxTypeMethods:  defaultMaxTypeMethods,
	}
	if b.MaxFuncLines > 0 {
		lim.MaxFuncLines = b.MaxFuncLines
	}
	if b.MaxStructFields > 0 {
		lim.MaxStructFields = b.MaxStructFields
	}
	if b.MaxStructSync > 0 {
		lim.MaxStructSync = b.MaxStructSync
	}
	if b.MaxTypeMethods > 0 {
		lim.MaxTypeMethods = b.MaxTypeMethods
	}
	return lim
}

func scanGoAST(root string, files []string) (astScanResult, error) {
	var res astScanResult
	byKey := make(map[string]*structMetric)

	for _, rel := range files {
		if !strings.HasSuffix(rel, ".go") || !isCheckedBudgetFile(rel) {
			continue
		}
		fullPath := filepath.Join(root, filepath.FromSlash(rel))
		info, err := os.Lstat(fullPath)
		if err != nil {
			if os.IsNotExist(err) {
				continue
			}
			return astScanResult{}, fmt.Errorf("stat %s: %w", rel, err)
		}
		if info.Mode()&os.ModeSymlink != 0 || info.IsDir() {
			continue
		}
		raw, err := os.ReadFile(fullPath) //nolint:gosec // internal tool reads workspace file path
		if err != nil {
			return astScanResult{}, fmt.Errorf("read %s: %w", rel, err)
		}
		if err := scanGoSource(fullPath, rel, raw, &res, byKey); err != nil {
			return astScanResult{}, err
		}
	}

	slices.SortFunc(res.Funcs, func(a, b funcMetric) int {
		return cmp.Compare(a.Key, b.Key)
	})
	res.Structs = finalizeStructMetrics(byKey)
	return res, nil
}

func scanGoSource(fullPath, rel string, raw []byte, res *astScanResult, byKey map[string]*structMetric) error {
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, fullPath, raw, 0)
	if err != nil {
		return fmt.Errorf("parse %s: %w", rel, err)
	}
	scanGoStructsAndMethods(fset, file, rel, byKey)
	for _, decl := range file.Decls {
		fn, ok := decl.(*ast.FuncDecl)
		if !ok || fn.Body == nil {
			continue
		}
		start := fset.Position(fn.Pos()).Line
		end := fset.Position(fn.End()).Line
		res.Funcs = append(res.Funcs, funcMetric{
			Key:       rel + ":" + formatFuncName(fn),
			File:      rel,
			StartLine: start,
			EndLine:   end,
			Lines:     end - start + 1,
		})
	}
	return nil
}

func scanGoStructsAndMethods(fset *token.FileSet, file *ast.File, rel string, byKey map[string]*structMetric) {
	pkgDir := filepath.ToSlash(filepath.Dir(rel))
	ensure := func(typeName string) *structMetric {
		key := pkgDir + ":" + typeName
		if m, ok := byKey[key]; ok {
			return m
		}
		m := &structMetric{Key: key, File: rel}
		byKey[key] = m
		return m
	}

	for _, decl := range file.Decls {
		switch d := decl.(type) {
		case *ast.GenDecl:
			if d.Tok != token.TYPE {
				continue
			}
			scanTypeSpecs(fset, d.Specs, rel, ensure)
		case *ast.FuncDecl:
			if d.Recv == nil || len(d.Recv.List) == 0 {
				continue
			}
			typeName := strings.TrimPrefix(receiverTypeName(d.Recv.List[0].Type), "*")
			if typeName == "" || typeName == "unknown" {
				continue
			}
			m := ensure(typeName)
			m.Methods++
		}
	}
}

func scanTypeSpecs(fset *token.FileSet, specs []ast.Spec, rel string, ensure func(string) *structMetric) {
	for _, spec := range specs {
		ts, ok := spec.(*ast.TypeSpec)
		if !ok {
			continue
		}
		st, ok := ts.Type.(*ast.StructType)
		if !ok {
			continue
		}
		m := ensure(ts.Name.Name)
		line := fset.Position(ts.Pos()).Line
		fields, syncPrimitives := countStructFieldsAndSync(st)
		if !m.IsStruct || fields > m.Fields {
			m.File = rel
			m.Line = line
			m.Fields = fields
		}
		if !m.IsStruct || syncPrimitives > m.SyncPrimitives {
			m.SyncFile = rel
			m.SyncLine = line
			m.SyncPrimitives = syncPrimitives
		}
		m.IsStruct = true
	}
}

func countStructFieldsAndSync(st *ast.StructType) (fields int, syncPrims int) {
	if st == nil || st.Fields == nil {
		return 0, 0
	}
	for _, f := range st.Fields.List {
		n := max(len(f.Names), 1)
		fields += n
		if isSyncPrimitiveExpr(f.Type) {
			syncPrims += n
		}
	}
	return fields, syncPrims
}

func isSyncPrimitiveExpr(expr ast.Expr) bool {
	if star, ok := expr.(*ast.StarExpr); ok {
		expr = star.X
	}
	switch t := expr.(type) {
	case *ast.SelectorExpr:
		pkg, ok := t.X.(*ast.Ident)
		if !ok {
			return false
		}
		return isSyncSelector(pkg.Name, t.Sel.Name)
	case *ast.ChanType:
		if st, ok := t.Value.(*ast.StructType); ok {
			return st.Fields == nil || len(st.Fields.List) == 0
		}
	}
	return false
}

func isSyncSelector(pkgName, selName string) bool {
	switch pkgName {
	case "sync":
		switch selName {
		case "Mutex", "RWMutex", "Once", "WaitGroup", "Cond", "Map":
			return true
		}
	case "atomic":
		return true
	case "singleflight":
		return selName == "Group"
	}
	return false
}

func formatFuncName(fn *ast.FuncDecl) string {
	if fn.Recv == nil || len(fn.Recv.List) == 0 {
		return fn.Name.Name
	}
	return "(" + receiverTypeName(fn.Recv.List[0].Type) + ")." + fn.Name.Name
}

func receiverTypeName(expr ast.Expr) string {
	switch t := expr.(type) {
	case *ast.StarExpr:
		return "*" + receiverTypeName(t.X)
	case *ast.Ident:
		return t.Name
	case *ast.IndexExpr:
		return receiverTypeName(t.X)
	case *ast.IndexListExpr:
		return receiverTypeName(t.X)
	default:
		return "unknown"
	}
}

func finalizeStructMetrics(byKey map[string]*structMetric) []structMetric {
	out := make([]structMetric, 0, len(byKey))
	for _, m := range byKey {
		out = append(out, *m)
	}
	slices.SortFunc(out, func(a, b structMetric) int {
		return cmp.Compare(a.Key, b.Key)
	})
	return out
}

func validateASTBudgets(scanned astScanResult, b baselineFile) []string {
	lim := effectiveASTLimits(b)
	var violations []string
	violations = append(violations, validateFuncBudgets(scanned.Funcs, b.Functions, lim.MaxFuncLines)...)
	violations = append(violations, validateStructBudgets(scanned.Structs, b.Structs, lim)...)
	return violations
}

func validateFuncBudgets(funcs []funcMetric, baseline map[string]int, maxLines int) []string {
	var violations []string
	seen := make(map[string]funcMetric, len(funcs))
	for _, fn := range funcs {
		seen[fn.Key] = fn
		capValue, ratcheted := baseline[fn.Key]
		if msg := validateSingleFuncBudget(fn, maxLines, capValue, ratcheted); msg != "" {
			violations = append(violations, msg)
		}
	}

	keys := make([]string, 0, len(baseline))
	for k := range baseline {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	for _, key := range keys {
		if _, ok := seen[key]; !ok {
			violations = append(violations, fmt.Sprintf("stale-func-baseline %s: function no longer exists; remove entry from baseline", key))
		}
	}
	return violations
}

func validateSingleFuncBudget(fn funcMetric, maxLines, capValue int, ratcheted bool) string {
	if !ratcheted {
		if fn.Lines > maxLines {
			return fmt.Sprintf("func-lines %s (%s:%d): %d lines exceeds budget of %d lines (extract cohesive helpers)",
				fn.Key, fn.File, fn.StartLine, fn.Lines, maxLines)
		}
		return ""
	}
	if capValue <= maxLines {
		return fmt.Sprintf("loose-func-baseline %s: ratchet cap %d is at or below default budget %d; remove entry from baseline",
			fn.Key, capValue, maxLines)
	}
	if fn.Lines > capValue {
		return fmt.Sprintf("func-lines %s (%s:%d): %d lines exceeds ratchet cap of %d lines (extract cohesive helpers)",
			fn.Key, fn.File, fn.StartLine, fn.Lines, capValue)
	}
	if fn.Lines < capValue {
		if fn.Lines <= maxLines {
			return fmt.Sprintf("loose-func-baseline %s: %d lines is now within default budget %d (ratchet cap %d); remove entry from baseline",
				fn.Key, fn.Lines, maxLines, capValue)
		}
		return fmt.Sprintf("loose-func-baseline %s: %d lines is below ratchet cap %d; lower ratchet cap to %d in baseline",
			fn.Key, fn.Lines, capValue, fn.Lines)
	}
	return ""
}

func exceedsStructLimits(st structMetric, lim astLimits) bool {
	return st.Fields > lim.MaxStructFields ||
		st.SyncPrimitives > lim.MaxStructSync ||
		st.Methods > lim.MaxTypeMethods
}

func validateStructBudgets(structs []structMetric, baseline map[string]structBudget, lim astLimits) []string {
	var violations []string
	byKey := make(map[string]structMetric, len(structs))
	for _, st := range structs {
		byKey[st.Key] = st
		violations = append(violations, validateSingleStructBudget(st, baseline, lim)...)
	}

	keys := make([]string, 0, len(baseline))
	for k := range baseline {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	for _, key := range keys {
		ceiling := baseline[key]
		st, ok := byKey[key]
		if !ok {
			violations = append(violations, fmt.Sprintf("stale-struct-baseline %s: struct/type no longer exists; remove entry from baseline", key))
			continue
		}
		if !exceedsStructLimits(st, lim) {
			violations = append(violations, fmt.Sprintf("loose-struct-baseline %s: fields=%d sync=%d methods=%d are within default budgets (%d/%d/%d); remove entry from baseline",
				st.Key, st.Fields, st.SyncPrimitives, st.Methods, lim.MaxStructFields, lim.MaxStructSync, lim.MaxTypeMethods))
			continue
		}
		if st.Fields < ceiling.Fields || st.SyncPrimitives < ceiling.SyncPrimitives || st.Methods < ceiling.Methods {
			violations = append(violations, fmt.Sprintf("loose-struct-baseline %s: actual (fields=%d sync=%d methods=%d) is below baseline ceiling (fields=%d sync=%d methods=%d); lower ceiling in baseline",
				st.Key, st.Fields, st.SyncPrimitives, st.Methods, ceiling.Fields, ceiling.SyncPrimitives, ceiling.Methods))
		}
	}
	return violations
}

func validateSingleStructBudget(st structMetric, baseline map[string]structBudget, lim astLimits) []string {
	fieldCeiling, syncCeiling, methodCeiling := lim.MaxStructFields, lim.MaxStructSync, lim.MaxTypeMethods
	if allowed, ok := baseline[st.Key]; ok {
		fieldCeiling = max(fieldCeiling, allowed.Fields)
		syncCeiling = max(syncCeiling, allowed.SyncPrimitives)
		methodCeiling = max(methodCeiling, allowed.Methods)
	}

	var out []string
	if st.Fields > fieldCeiling {
		out = append(out, fmt.Sprintf("struct-fields %s (%s:%d): %d fields exceeds budget %d (extract cohesive sub-structs)",
			st.Key, st.File, st.Line, st.Fields, fieldCeiling))
	}
	if st.SyncPrimitives > syncCeiling {
		syncFile, syncLine := st.SyncFile, st.SyncLine
		if syncFile == "" {
			syncFile, syncLine = st.File, st.Line
		}
		out = append(out, fmt.Sprintf("struct-sync %s (%s:%d): %d sync primitives exceeds budget %d (move subsystem locks into cohesive sub-structs)",
			st.Key, syncFile, syncLine, st.SyncPrimitives, syncCeiling))
	}
	if st.Methods > methodCeiling {
		out = append(out, fmt.Sprintf("type-methods %s (%s): %d receiver methods exceeds budget %d (decompose into focused collaborators)",
			st.Key, st.File, st.Methods, methodCeiling))
	}
	return out
}
