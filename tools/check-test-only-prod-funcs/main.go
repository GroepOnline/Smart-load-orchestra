package main

import (
	"flag"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"go/types"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"golang.org/x/tools/go/packages"
)

type funcCandidate struct {
	obj     *types.Func
	relPath string
	line    int
	name    string
}

func loadPackages(root string) ([]*packages.Package, error) {
	cfg := &packages.Config{
		Dir: root,
		Mode: packages.NeedName |
			packages.NeedFiles |
			packages.NeedSyntax |
			packages.NeedTypes |
			packages.NeedTypesInfo |
			packages.NeedImports |
			packages.NeedDeps |
			packages.NeedModule,
		Tests: false,
	}
	pkgs, err := packages.Load(cfg, "./...")
	if err != nil {
		return nil, fmt.Errorf("load packages in %s: %w", root, err)
	}
	var errs []string
	for _, p := range pkgs {
		for _, e := range p.Errors {
			errs = append(errs, fmt.Sprintf("%s: %s", p.PkgPath, e.Error()))
		}
	}
	if len(errs) > 0 {
		return nil, fmt.Errorf("package load errors:\n%s", strings.Join(errs, "\n"))
	}
	return pkgs, nil
}

type ifaceIndex struct {
	byFirstMethod map[string][]*types.Interface
	seen          map[*types.Interface]bool
}

func newIfaceIndex() *ifaceIndex {
	return &ifaceIndex{
		byFirstMethod: map[string][]*types.Interface{},
		seen:          map[*types.Interface]bool{},
	}
}

func (idx *ifaceIndex) add(t types.Type) {
	if t == nil {
		return
	}
	iface, ok := t.Underlying().(*types.Interface)
	if !ok || iface.NumMethods() == 0 || !iface.IsMethodSet() || idx.seen[iface] {
		return
	}
	idx.seen[iface] = true
	first := iface.Method(0).Name()
	idx.byFirstMethod[first] = append(idx.byFirstMethod[first], iface)
}

func collectInterfacesFromPackage(p *packages.Package, visited map[*packages.Package]bool, idx *ifaceIndex) {
	if p == nil || visited[p] {
		return
	}
	visited[p] = true
	if p.Types != nil {
		scope := p.Types.Scope()
		for _, name := range scope.Names() {
			if tn, ok := scope.Lookup(name).(*types.TypeName); ok {
				idx.add(tn.Type())
			}
		}
	}
	for _, imp := range p.Imports {
		collectInterfacesFromPackage(imp, visited, idx)
	}
}

func collectInterfaces(pkgs []*packages.Package) *ifaceIndex {
	idx := newIfaceIndex()
	if errObj := types.Universe.Lookup("error"); errObj != nil {
		idx.add(errObj.Type())
	}
	addImplicitErrorInterfaces(idx)
	visited := map[*packages.Package]bool{}
	for _, p := range pkgs {
		collectInterfacesFromPackage(p, visited, idx)
		if p.TypesInfo == nil {
			continue
		}
		for _, tv := range p.TypesInfo.Types {
			idx.add(tv.Type)
		}
		for _, obj := range p.TypesInfo.Defs {
			if tn, ok := obj.(*types.TypeName); ok {
				idx.add(tn.Type())
			}
		}
		for _, obj := range p.TypesInfo.Uses {
			if tn, ok := obj.(*types.TypeName); ok {
				idx.add(tn.Type())
			}
		}
	}
	return idx
}

func markInterfaceRoots(p *packages.Package, idx *ifaceIndex, roots map[*types.Func]bool) {
	if idx == nil || p.Types == nil {
		return
	}
	scope := p.Types.Scope()
	for _, name := range scope.Names() {
		tn, ok := scope.Lookup(name).(*types.TypeName)
		if !ok || tn.IsAlias() || tn.Type() == nil {
			continue
		}
		named := tn.Type()
		if _, isIface := named.Underlying().(*types.Interface); isIface {
			continue
		}
		markTypeInterfaceRoots(named, idx, roots)
	}
}

func markTypeInterfaceRoots(named types.Type, idx *ifaceIndex, roots map[*types.Func]bool) {
	ptr := types.NewPointer(named)
	mset := types.NewMethodSet(ptr)
	if mset.Len() == 0 {
		return
	}
	for method := range mset.Methods() {
		for _, iface := range idx.byFirstMethod[method.Obj().Name()] {
			if !types.Implements(named, iface) && !types.Implements(ptr, iface) {
				continue
			}
			markImplementedMethods(named, iface, roots)
		}
	}
}

func markImplementedMethods(named types.Type, iface *types.Interface, roots map[*types.Func]bool) {
	for m := range iface.Methods() {
		obj, _, _ := types.LookupFieldOrMethod(named, true, m.Pkg(), m.Name())
		if fn, ok := obj.(*types.Func); ok {
			roots[fn.Origin()] = true
		}
	}
}

func addPkgRef(out map[string]map[string]bool, pkgPath, sym string) {
	if pkgPath == "" || sym == "" {
		return
	}
	if out[pkgPath] == nil {
		out[pkgPath] = map[string]bool{}
	}
	out[pkgPath][sym] = true
}

func collectLinknameTargets(f *ast.File, pkgPath string, out map[string]map[string]bool) {
	for _, cg := range f.Comments {
		for _, c := range cg.List {
			if !strings.HasPrefix(c.Text, "//go:linkname ") {
				continue
			}
			fields := strings.Fields(c.Text)
			if len(fields) >= 2 {
				addPkgRef(out, pkgPath, fields[1])
			}
			if len(fields) >= 3 {
				if dot := strings.LastIndex(fields[2], "."); dot > 0 {
					addPkgRef(out, fields[2][:dot], fields[2][dot+1:])
				}
			}
		}
	}
}

func collectIgnoredFileRefsInto(p *packages.Package, out map[string]map[string]bool) {
	fset := token.NewFileSet()
	for _, file := range p.IgnoredFiles {
		if !strings.HasSuffix(file, ".go") || strings.HasSuffix(file, "_test.go") {
			continue
		}
		parsed, err := parser.ParseFile(fset, file, nil, parser.ParseComments)
		if err != nil || ast.IsGenerated(parsed) {
			continue
		}
		targets := []string{p.PkgPath}
		for _, imp := range parsed.Imports {
			if path, err := strconv.Unquote(imp.Path.Value); err == nil && path != "" {
				targets = append(targets, path)
			}
		}
		ast.Inspect(parsed, func(n ast.Node) bool {
			if id, ok := n.(*ast.Ident); ok {
				for _, pkgPath := range targets {
					addPkgRef(out, pkgPath, id.Name)
				}
			}
			return true
		})
	}
}

func collectAllIgnoredFileRefs(pkgs []*packages.Package) map[string]map[string]bool {
	out := map[string]map[string]bool{}
	for _, p := range pkgs {
		collectIgnoredFileRefsInto(p, out)
	}
	return out
}

func isEntryPoint(p *packages.Package, fd *ast.FuncDecl) bool {
	if fd.Recv != nil {
		return false
	}
	name := fd.Name.Name
	return name == "init" || (name == "main" && p.Name == "main")
}

func collectDeclEdges(info *types.Info, node ast.Node, visit func(*types.Func)) {
	ast.Inspect(node, func(n ast.Node) bool {
		id, ok := n.(*ast.Ident)
		if !ok {
			return true
		}
		if fn, ok := info.Uses[id].(*types.Func); ok {
			visit(fn.Origin())
		}
		return true
	})
}

func propagateReachable(roots map[*types.Func]bool, edges map[*types.Func]map[*types.Func]bool) map[*types.Func]bool {
	reachable := make(map[*types.Func]bool, len(roots))
	queue := make([]*types.Func, 0, len(roots))
	for fn := range roots {
		reachable[fn] = true
		queue = append(queue, fn)
	}
	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		for dep := range edges[cur] {
			if !reachable[dep] {
				reachable[dep] = true
				queue = append(queue, dep)
			}
		}
	}
	return reachable
}

func relativePath(absRoot, filename string) string {
	rel, err := filepath.Rel(absRoot, filename)
	if err != nil {
		return filepath.ToSlash(filename)
	}
	return filepath.ToSlash(rel)
}

func analyzePackages(absRoot string, pkgs []*packages.Package, baseline map[string]bool) ([]funcCandidate, []string, int) {
	roots := map[*types.Func]bool{}
	edges := map[*types.Func]map[*types.Func]bool{}
	linknames := map[string]map[string]bool{}
	ignoredRefs := collectAllIgnoredFileRefs(pkgs)
	ifaces := collectInterfaces(pkgs)
	var candidates []funcCandidate

	for _, p := range pkgs {
		if p.TypesInfo == nil || p.Types == nil {
			continue
		}
		for _, f := range p.Syntax {
			generated := ast.IsGenerated(f)
			if !generated {
				collectLinknameTargets(f, p.PkgPath, linknames)
			}
			for _, decl := range f.Decls {
				inspectTopDecl(absRoot, p, decl, generated, roots, edges, &candidates)
			}
		}
		markInterfaceRoots(p, ifaces, roots)
	}

	for _, cand := range candidates {
		pkgPath := ""
		if cand.obj.Pkg() != nil {
			pkgPath = cand.obj.Pkg().Path()
		}
		if linknames[pkgPath][cand.obj.Name()] || ignoredRefs[pkgPath][cand.obj.Name()] {
			roots[cand.obj] = true
		}
	}

	return applyExportedBaseline(candidates, roots, edges, baseline)
}

func inspectTopDecl(
	absRoot string,
	p *packages.Package,
	decl ast.Decl,
	generated bool,
	roots map[*types.Func]bool,
	edges map[*types.Func]map[*types.Func]bool,
	candidates *[]funcCandidate,
) {
	fd, isFunc := decl.(*ast.FuncDecl)
	if !isFunc {
		collectDeclEdges(p.TypesInfo, decl, func(fn *types.Func) {
			roots[fn] = true
		})
		return
	}
	if fd.Name == nil || fd.Name.Name == "_" {
		return
	}
	obj, ok := p.TypesInfo.Defs[fd.Name].(*types.Func)
	if !ok || obj == nil {
		return
	}
	origin := obj.Origin()
	if isRootProdFunc(p, fd, generated) {
		roots[origin] = true
	} else {
		pos := p.Fset.Position(fd.Name.Pos())
		*candidates = append(*candidates, funcCandidate{
			obj:     origin,
			relPath: relativePath(absRoot, pos.Filename),
			line:    pos.Line,
			name:    origin.FullName(),
		})
	}
	collectDeclEdges(p.TypesInfo, fd, func(dep *types.Func) {
		if edges[origin] == nil {
			edges[origin] = map[*types.Func]bool{}
		}
		edges[origin][dep] = true
	})
}

func run(args []string, out io.Writer) error {
	flags := flag.NewFlagSet("check-test-only-prod-funcs", flag.ContinueOnError)
	flags.SetOutput(out)
	root := flags.String("root", ".", "repository root directory")
	baselinePath := flags.String("baseline", defaultBaselinePath, "path to JSON ratchet baseline for legacy unreferenced exported internal symbols (empty to disable)")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return fmt.Errorf("expected no positional arguments")
	}

	explicitBaseline := false
	flags.Visit(func(f *flag.Flag) {
		if f.Name == "baseline" {
			explicitBaseline = true
		}
	})

	absRoot, err := filepath.Abs(*root)
	if err != nil {
		return fmt.Errorf("resolve root %s: %w", *root, err)
	}
	baseline, err := loadBaseline(absRoot, *baselinePath, explicitBaseline)
	if err != nil {
		return err
	}
	pkgs, err := loadPackages(absRoot)
	if err != nil {
		return err
	}

	var violations []string
	dead, stale, ratcheted := analyzePackages(absRoot, pkgs, baseline)
	for _, d := range dead {
		violations = append(violations, fmt.Sprintf("%s:%d: %s has zero production references", d.relPath, d.line, d.name))
	}
	violations = append(violations, stale...)
	violations = append(violations, findOrphanedInternalPackages(absRoot, pkgs)...)
	violations = append(violations, findUnreferencedDeprecatedInternalSymbols(absRoot, pkgs)...)
	slices.Sort(violations)

	if len(violations) > 0 {
		for _, msg := range violations {
			if _, err := fmt.Fprintf(out, "FAIL: %s\n", msg); err != nil {
				return err
			}
		}
		return fmt.Errorf("test-only production function check failed with %d violation(s)", len(violations))
	}
	_, err = fmt.Fprintf(out, "OK: %d packages verified with zero dead production functions, orphaned internal packages, or unreferenced deprecated internal symbols (%d ratcheted)\n", len(pkgs), ratcheted)
	return err
}

func main() {
	if err := run(os.Args[1:], os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
