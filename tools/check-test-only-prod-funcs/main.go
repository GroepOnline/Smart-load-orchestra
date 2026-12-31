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

func addUnexportedIface(t types.Type, out map[*types.Package][]*types.Interface) {
	if t == nil {
		return
	}
	iface, ok := t.Underlying().(*types.Interface)
	if !ok || iface.NumMethods() == 0 {
		return
	}
	seenPkg := map[*types.Package]bool{}
	for m := range iface.Methods() {
		if !m.Exported() && m.Pkg() != nil && !seenPkg[m.Pkg()] {
			seenPkg[m.Pkg()] = true
			out[m.Pkg()] = append(out[m.Pkg()], iface)
		}
	}
}

func collectUnexportedInterfaces(pkgs []*packages.Package) map[*types.Package][]*types.Interface {
	out := map[*types.Package][]*types.Interface{}
	for _, p := range pkgs {
		if p.TypesInfo == nil {
			continue
		}
		for _, tv := range p.TypesInfo.Types {
			addUnexportedIface(tv.Type, out)
		}
		for _, obj := range p.TypesInfo.Defs {
			if tn, ok := obj.(*types.TypeName); ok {
				addUnexportedIface(tn.Type(), out)
			}
		}
	}
	return out
}

func markInterfaceRoots(p *packages.Package, ifaces []*types.Interface, roots map[*types.Func]bool) {
	if len(ifaces) == 0 || p.Types == nil {
		return
	}
	scope := p.Types.Scope()
	for _, name := range scope.Names() {
		tn, ok := scope.Lookup(name).(*types.TypeName)
		if !ok || tn.Type() == nil {
			continue
		}
		named := tn.Type()
		if _, isIface := named.Underlying().(*types.Interface); isIface {
			continue
		}
		markTypeInterfaceRoots(p.Types, named, ifaces, roots)
	}
}

func markTypeInterfaceRoots(pkg *types.Package, named types.Type, ifaces []*types.Interface, roots map[*types.Func]bool) {
	ptr := types.NewPointer(named)
	for _, iface := range ifaces {
		if !types.Implements(named, iface) && !types.Implements(ptr, iface) {
			continue
		}
		for m := range iface.Methods() {
			if m.Exported() || m.Pkg() != pkg {
				continue
			}
			obj, _, _ := types.LookupFieldOrMethod(named, true, pkg, m.Name())
			if fn, ok := obj.(*types.Func); ok {
				roots[fn.Origin()] = true
			}
		}
	}
}

func collectLinknameTargets(f *ast.File, out map[string]bool) {
	for _, cg := range f.Comments {
		for _, c := range cg.List {
			if !strings.HasPrefix(c.Text, "//go:linkname ") {
				continue
			}
			fields := strings.Fields(c.Text)
			if len(fields) >= 2 {
				out[fields[1]] = true
			}
		}
	}
}

func collectIgnoredFileRefs(p *packages.Package) map[string]bool {
	refs := map[string]bool{}
	fset := token.NewFileSet()
	for _, file := range p.IgnoredFiles {
		if !strings.HasSuffix(file, ".go") || strings.HasSuffix(file, "_test.go") {
			continue
		}
		parsed, err := parser.ParseFile(fset, file, nil, parser.ParseComments)
		if err != nil || ast.IsGenerated(parsed) {
			continue
		}
		ast.Inspect(parsed, func(n ast.Node) bool {
			if id, ok := n.(*ast.Ident); ok {
				refs[id.Name] = true
			}
			return true
		})
	}
	return refs
}

func isEntryPoint(p *packages.Package, fd *ast.FuncDecl) bool {
	if fd.Recv != nil {
		return false
	}
	name := fd.Name.Name
	return name == "init" || (name == "main" && p.Name == "main")
}

func collectDeclEdges(info *types.Info, pkg *types.Package, node ast.Node, visit func(*types.Func)) {
	ast.Inspect(node, func(n ast.Node) bool {
		id, ok := n.(*ast.Ident)
		if !ok {
			return true
		}
		if fn, ok := info.Uses[id].(*types.Func); ok && fn.Pkg() == pkg {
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

func analyzePackage(absRoot string, p *packages.Package, ifaces []*types.Interface) []funcCandidate {
	if p.TypesInfo == nil || p.Types == nil {
		return nil
	}
	roots := map[*types.Func]bool{}
	edges := map[*types.Func]map[*types.Func]bool{}
	linknames := map[string]bool{}
	ignoredRefs := collectIgnoredFileRefs(p)
	var candidates []funcCandidate

	for _, f := range p.Syntax {
		generated := ast.IsGenerated(f)
		if !generated {
			collectLinknameTargets(f, linknames)
		}
		for _, decl := range f.Decls {
			inspectTopDecl(absRoot, p, decl, generated, roots, edges, &candidates)
		}
	}

	markInterfaceRoots(p, ifaces, roots)
	for _, cand := range candidates {
		if linknames[cand.obj.Name()] || ignoredRefs[cand.obj.Name()] {
			roots[cand.obj] = true
		}
	}

	reachable := propagateReachable(roots, edges)
	var dead []funcCandidate
	for _, cand := range candidates {
		if !reachable[cand.obj] {
			dead = append(dead, cand)
		}
	}
	return dead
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
		collectDeclEdges(p.TypesInfo, p.Types, decl, func(fn *types.Func) {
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
	if generated || token.IsExported(fd.Name.Name) || isEntryPoint(p, fd) {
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
	collectDeclEdges(p.TypesInfo, p.Types, fd, func(dep *types.Func) {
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
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return fmt.Errorf("expected no positional arguments")
	}

	absRoot, err := filepath.Abs(*root)
	if err != nil {
		return fmt.Errorf("resolve root %s: %w", *root, err)
	}
	pkgs, err := loadPackages(absRoot)
	if err != nil {
		return err
	}
	ifacesByPkg := collectUnexportedInterfaces(pkgs)

	var violations []string
	for _, p := range pkgs {
		for _, dead := range analyzePackage(absRoot, p, ifacesByPkg[p.Types]) {
			violations = append(violations, fmt.Sprintf("%s:%d: %s has zero production references", dead.relPath, dead.line, dead.name))
		}
	}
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
	_, err = fmt.Fprintf(out, "OK: %d packages verified with zero dead production functions, orphaned internal packages, or unreferenced deprecated internal symbols\n", len(pkgs))
	return err
}

func main() {
	if err := run(os.Args[1:], os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
