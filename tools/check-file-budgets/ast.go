package main

import (
	"bytes"
	"cmp"
	"errors"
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
	defaultMaxFuncLines       = 100
	defaultMaxStructFields    = 25
	defaultMaxStructSync      = 2
	defaultMaxTypeMethods     = 30
	generatedFileHeaderPrefix = "// Code generated "
	generatedFileHeaderSuffix = " DO NOT EDIT."
)

type structBudget struct {
	Fields         int `json:"fields"`
	SyncPrimitives int `json:"sync_primitives"`
	Methods        int `json:"methods"`
}

type astLimits struct {
	MaxFuncLines    int
	MaxStructFields int
	MaxStructSync   int
	MaxTypeMethods  int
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
	Fields         int
	SyncPrimitives int
	Methods        int
	IsStruct       bool
}

type astScanResult struct {
	Funcs   []funcMetric
	Structs []structMetric
}

func isGeneratedGoHeader(raw []byte) bool {
	lines := bytes.SplitN(raw, []byte{'\n'}, 15)
	for _, line := range lines {
		s := strings.TrimSpace(string(line))
		if strings.HasPrefix(s, generatedFileHeaderPrefix) && strings.HasSuffix(s, generatedFileHeaderSuffix) {
			return true
		}
	}
	return false
}

func scanTrackedGoAST(root string, files []string) (astScanResult, error) {
	var res astScanResult
	structsByKey := map[string]*structMetric{}
	for _, rel := range files {
		if !strings.HasSuffix(rel, ".go") || !isCheckedBudgetFile(rel) {
			continue
		}
		if err := scanGoFileAST(root, rel, &res, structsByKey); err != nil {
			return astScanResult{}, err
		}
	}
	slices.SortFunc(res.Funcs, func(a, b funcMetric) int {
		return cmp.Compare(a.Key, b.Key)
	})
	res.Structs = finalizeStructMetrics(structsByKey)
	return res, nil
}

func scanGoFileAST(root, rel string, res *astScanResult, structsByKey map[string]*structMetric) error {
	fullPath := filepath.Join(root, filepath.FromSlash(rel))
	info, err := os.Lstat(fullPath)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("stat %s: %w", rel, err)
	}
	if info.Mode()&os.ModeSymlink != 0 || info.IsDir() {
		return nil
	}
	raw, err := os.ReadFile(fullPath)
	if err != nil {
		return fmt.Errorf("read %s: %w", rel, err)
	}
	if isGeneratedGoHeader(raw) {
		return nil
	}
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, fullPath, raw, 0)
	if err != nil {
		return fmt.Errorf("parse %s: %w", rel, err)
	}
	scanFileStructsAndMethods(fset, file, rel, structsByKey)
	scanFileFunctions(fset, file, rel, &res.Funcs)
	return nil
}

func scanFileFunctions(fset *token.FileSet, file *ast.File, rel string, out *[]funcMetric) {
	for _, decl := range file.Decls {
		fn, ok := decl.(*ast.FuncDecl)
		if !ok || fn.Body == nil {
			continue
		}
		start := fset.Position(fn.Pos()).Line
		end := fset.Position(fn.End()).Line
		name := formatFuncName(fn)
		*out = append(*out, funcMetric{
			Key:       rel + ":" + name,
			File:      rel,
			StartLine: start,
			EndLine:   end,
			Lines:     end - start + 1,
		})
	}
}

func scanFileStructsAndMethods(fset *token.FileSet, file *ast.File, rel string, byKey map[string]*structMetric) {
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
			scanTypeSpecs(fset, rel, d.Specs, ensure)
		case *ast.FuncDecl:
			if d.Recv == nil || len(d.Recv.List) == 0 {
				continue
			}
			typeName := strings.TrimPrefix(receiverTypeName(d.Recv.List[0].Type), "*")
			if typeName == "" || typeName == "unknown" {
				continue
			}
			ensure(typeName).Methods++
		}
	}
}

func scanTypeSpecs(fset *token.FileSet, rel string, specs []ast.Spec, ensure func(string) *structMetric) {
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
		m.File = rel
		m.Line = fset.Position(ts.Pos()).Line
		m.IsStruct = true
		m.Fields, m.SyncPrimitives = countStructFieldsAndSync(st)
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

func effectiveASTLimits(cfg baselineFile) astLimits {
	limits := astLimits{
		MaxFuncLines:    defaultMaxFuncLines,
		MaxStructFields: defaultMaxStructFields,
		MaxStructSync:   defaultMaxStructSync,
		MaxTypeMethods:  defaultMaxTypeMethods,
	}
	if cfg.MaxFuncLines > 0 {
		limits.MaxFuncLines = cfg.MaxFuncLines
	}
	if cfg.MaxStructFields > 0 {
		limits.MaxStructFields = cfg.MaxStructFields
	}
	if cfg.MaxStructSync > 0 {
		limits.MaxStructSync = cfg.MaxStructSync
	}
	if cfg.MaxTypeMethods > 0 {
		limits.MaxTypeMethods = cfg.MaxTypeMethods
	}
	return limits
}

func validateASTBudgets(scanned astScanResult, cfg baselineFile) []string {
	limits := effectiveASTLimits(cfg)
	var violations []string
	violations = append(violations, validateFuncBudgets(scanned.Funcs, cfg.Functions, limits.MaxFuncLines)...)
	violations = append(violations, validateStructBudgets(scanned.Structs, cfg.Structs, limits)...)
	return violations
}

func validateFuncBudgets(funcs []funcMetric, baseline map[string]int, maxFuncLines int) []string {
	var violations []string
	byKey := make(map[string]funcMetric, len(funcs))
	for _, fn := range funcs {
		byKey[fn.Key] = fn
		capValue, ratcheted := baseline[fn.Key]
		if msg := validateSingleFuncBudget(fn, maxFuncLines, capValue, ratcheted); msg != "" {
			violations = append(violations, msg)
		}
	}
	keys := make([]string, 0, len(baseline))
	for k := range baseline {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	for _, key := range keys {
		if _, ok := byKey[key]; !ok {
			violations = append(violations, fmt.Sprintf("func %s: stale ratchet entry (function missing or out of scope); remove entry from baseline", key))
		}
	}
	return violations
}

func validateSingleFuncBudget(fn funcMetric, maxFuncLines, capValue int, ratcheted bool) string {
	if !ratcheted {
		if fn.Lines > maxFuncLines {
			return fmt.Sprintf("func %s (%s:%d-%d): %d lines exceeds budget of %d lines (extract cohesive helpers)",
				fn.Key, fn.File, fn.StartLine, fn.EndLine, fn.Lines, maxFuncLines)
		}
		return ""
	}
	if capValue <= maxFuncLines {
		return fmt.Sprintf("func %s: ratchet cap %d is at or below default budget %d; remove entry from baseline", fn.Key, capValue, maxFuncLines)
	}
	if fn.Lines > capValue {
		return fmt.Sprintf("func %s (%s:%d-%d): %d lines exceeds ratchet cap of %d lines",
			fn.Key, fn.File, fn.StartLine, fn.EndLine, fn.Lines, capValue)
	}
	if fn.Lines < capValue {
		if fn.Lines <= maxFuncLines {
			return fmt.Sprintf("func %s: %d lines is now within default budget %d (ratchet cap %d); remove entry from baseline",
				fn.Key, fn.Lines, maxFuncLines, capValue)
		}
		return fmt.Sprintf("func %s: %d lines is below ratchet cap %d; lower ratchet cap to %d in baseline",
			fn.Key, fn.Lines, capValue, fn.Lines)
	}
	return ""
}

func exceedsStructDefaults(st structMetric, limits astLimits) bool {
	return st.Fields > limits.MaxStructFields || st.SyncPrimitives > limits.MaxStructSync || st.Methods > limits.MaxTypeMethods
}

func validateStructBudgets(structs []structMetric, baseline map[string]structBudget, limits astLimits) []string {
	var violations []string
	byKey := make(map[string]structMetric, len(structs))
	for _, st := range structs {
		byKey[st.Key] = st
		violations = append(violations, evaluateStructUpperBounds(st, baseline, limits)...)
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
			violations = append(violations, fmt.Sprintf("struct %s: stale ratchet entry (type missing or out of scope); remove entry from baseline", key))
			continue
		}
		if !exceedsStructDefaults(st, limits) {
			violations = append(violations, fmt.Sprintf("struct %s: fields=%d sync=%d methods=%d are within default budgets (%d/%d/%d); remove entry from baseline",
				st.Key, st.Fields, st.SyncPrimitives, st.Methods, limits.MaxStructFields, limits.MaxStructSync, limits.MaxTypeMethods))
			continue
		}
		if st.Fields < ceiling.Fields || st.SyncPrimitives < ceiling.SyncPrimitives || st.Methods < ceiling.Methods {
			violations = append(violations, fmt.Sprintf("struct %s: actual (fields=%d sync=%d methods=%d) is below ratchet cap (fields=%d sync=%d methods=%d); lower ratchet cap in baseline",
				st.Key, st.Fields, st.SyncPrimitives, st.Methods, ceiling.Fields, ceiling.SyncPrimitives, ceiling.Methods))
		}
	}
	return violations
}

func evaluateStructUpperBounds(st structMetric, baseline map[string]structBudget, limits astLimits) []string {
	fieldCeiling, syncCeiling, methodCeiling := limits.MaxStructFields, limits.MaxStructSync, limits.MaxTypeMethods
	if allowed, ok := baseline[st.Key]; ok {
		fieldCeiling = max(fieldCeiling, allowed.Fields)
		syncCeiling = max(syncCeiling, allowed.SyncPrimitives)
		methodCeiling = max(methodCeiling, allowed.Methods)
	}
	var out []string
	if st.Fields > fieldCeiling {
		out = append(out, fmt.Sprintf("struct %s (%s:%d): %d fields exceeds budget of %d (extract cohesive sub-structs)",
			st.Key, st.File, st.Line, st.Fields, fieldCeiling))
	}
	if st.SyncPrimitives > syncCeiling {
		out = append(out, fmt.Sprintf("struct %s (%s:%d): %d sync primitives exceeds budget of %d (move subsystem locks into cohesive sub-structs)",
			st.Key, st.File, st.Line, st.SyncPrimitives, syncCeiling))
	}
	if st.Methods > methodCeiling {
		out = append(out, fmt.Sprintf("type %s (%s): %d receiver methods exceeds budget of %d (decompose into focused collaborators)",
			st.Key, st.File, st.Methods, methodCeiling))
	}
	return out
}
