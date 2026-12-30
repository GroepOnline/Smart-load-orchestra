package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"go/ast"
	"go/token"
	"go/types"
	"io"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"

	"golang.org/x/tools/go/packages"
)

const (
	defaultTargetPkg    = "internal/domain"
	defaultBaselinePath = "tools/check-domain-exports/baseline.json"
)

type baselineFile struct {
	Symbols []string `json:"symbols"`
}

type exportedSymbol struct {
	obj  types.Object
	name string
	kind string
}

func loadBaseline(filePath string) (map[string]bool, error) {
	if filePath == "" {
		return map[string]bool{}, nil
	}
	raw, err := os.ReadFile(filePath) //nolint:gosec // internal tool reads workspace file path
	if err != nil {
		return nil, fmt.Errorf("read baseline %s: %w", filePath, err)
	}
	var parsed baselineFile
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return nil, fmt.Errorf("parse baseline %s: %w", filePath, err)
	}
	out := make(map[string]bool, len(parsed.Symbols))
	for _, sym := range parsed.Symbols {
		trimmed := strings.TrimSpace(sym)
		if trimmed != "" {
			out[trimmed] = true
		}
	}
	return out, nil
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

func findTargetPackage(pkgs []*packages.Package, targetRel string) (*packages.Package, error) {
	normalized := strings.TrimPrefix(filepath.ToSlash(targetRel), "./")
	for _, p := range pkgs {
		if p.Module != nil && p.PkgPath == path.Join(p.Module.Path, normalized) {
			return p, nil
		}
	}
	suffix := "/" + normalized
	for _, p := range pkgs {
		if p.PkgPath == normalized || strings.HasSuffix(p.PkgPath, suffix) {
			return p, nil
		}
	}
	return nil, fmt.Errorf("target package %q not found in loaded packages", normalized)
}

func classifySymbol(obj types.Object) (string, bool) {
	switch o := obj.(type) {
	case *types.TypeName:
		switch o.Type().Underlying().(type) {
		case *types.Interface:
			return "interface", true
		case *types.Struct:
			return "struct", true
		default:
			return "type", true
		}
	case *types.Func:
		return "func", true
	case *types.Const:
		return "const", true
	case *types.Var:
		return "var", true
	default:
		return "", false
	}
}

func collectExportedSymbols(targetPkg *packages.Package) []exportedSymbol {
	scope := targetPkg.Types.Scope()
	names := scope.Names()
	slices.Sort(names)
	symbols := make([]exportedSymbol, 0, len(names))
	for _, name := range names {
		if !token.IsExported(name) {
			continue
		}
		obj := scope.Lookup(name)
		kind, ok := classifySymbol(obj)
		if !ok {
			continue
		}
		symbols = append(symbols, exportedSymbol{obj: obj, name: name, kind: kind})
	}
	return symbols
}

func receiverNamedObj(t types.Type) types.Object {
	if ptr, ok := t.(*types.Pointer); ok {
		t = ptr.Elem()
	}
	if named, ok := t.(*types.Named); ok {
		return named.Obj()
	}
	return nil
}

func addNamedFromType(t types.Type, pkg *types.Package, out map[types.Object]bool) {
	switch typ := t.(type) {
	case *types.Named:
		if typ.Obj() != nil && typ.Obj().Pkg() == pkg {
			out[typ.Obj()] = true
		}
	case *types.Pointer:
		addNamedFromType(typ.Elem(), pkg, out)
	case *types.Slice:
		addNamedFromType(typ.Elem(), pkg, out)
	case *types.Array:
		addNamedFromType(typ.Elem(), pkg, out)
	case *types.Chan:
		addNamedFromType(typ.Elem(), pkg, out)
	case *types.Map:
		addNamedFromType(typ.Key(), pkg, out)
		addNamedFromType(typ.Elem(), pkg, out)
	}
}

func collectExternalRoots(pkgs []*packages.Package, targetPkg *packages.Package) map[types.Object]bool {
	roots := map[types.Object]bool{}
	for _, p := range pkgs {
		if p == targetPkg || p.TypesInfo == nil {
			continue
		}
		for _, obj := range p.TypesInfo.Uses {
			if obj == nil || obj.Pkg() != targetPkg.Types {
				continue
			}
			roots[obj] = true
			if fn, ok := obj.(*types.Func); ok {
				if sig, ok := fn.Type().(*types.Signature); ok && sig.Recv() != nil {
					if recvObj := receiverNamedObj(sig.Recv().Type()); recvObj != nil {
						roots[recvObj] = true
					}
				}
			}
			if _, isConst := obj.(*types.Const); isConst {
				addNamedFromType(obj.Type(), targetPkg.Types, roots)
			} else if _, isVar := obj.(*types.Var); isVar {
				addNamedFromType(obj.Type(), targetPkg.Types, roots)
			}
		}
	}
	return roots
}

func declOwners(decl ast.Decl, info *types.Info) []types.Object {
	var owners []types.Object
	switch d := decl.(type) {
	case *ast.FuncDecl:
		if d.Recv != nil && len(d.Recv.List) > 0 {
			if tv, ok := info.Types[d.Recv.List[0].Type]; ok {
				if recvObj := receiverNamedObj(tv.Type); recvObj != nil {
					owners = append(owners, recvObj)
				}
			}
		} else if obj := info.Defs[d.Name]; obj != nil {
			owners = append(owners, obj)
		}
	case *ast.GenDecl:
		for _, spec := range d.Specs {
			switch s := spec.(type) {
			case *ast.TypeSpec:
				if obj := info.Defs[s.Name]; obj != nil {
					owners = append(owners, obj)
				}
			case *ast.ValueSpec:
				for _, name := range s.Names {
					if obj := info.Defs[name]; obj != nil {
						owners = append(owners, obj)
					}
				}
			}
		}
	}
	return owners
}

func buildInternalRefs(targetPkg *packages.Package) map[types.Object]map[types.Object]bool {
	refs := map[types.Object]map[types.Object]bool{}
	for _, file := range targetPkg.Syntax {
		for _, decl := range file.Decls {
			owners := declOwners(decl, targetPkg.TypesInfo)
			if len(owners) == 0 {
				continue
			}
			ast.Inspect(decl, func(n ast.Node) bool {
				id, ok := n.(*ast.Ident)
				if !ok {
					return true
				}
				used := targetPkg.TypesInfo.Uses[id]
				if used == nil || used.Pkg() != targetPkg.Types {
					return true
				}
				for _, owner := range owners {
					if refs[owner] == nil {
						refs[owner] = map[types.Object]bool{}
					}
					refs[owner][used] = true
				}
				return true
			})
		}
	}
	return refs
}

func propagateReachable(roots map[types.Object]bool, refs map[types.Object]map[types.Object]bool) map[types.Object]bool {
	reachable := make(map[types.Object]bool, len(roots))
	queue := make([]types.Object, 0, len(roots))
	for obj := range roots {
		reachable[obj] = true
		queue = append(queue, obj)
	}
	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		for dep := range refs[cur] {
			if !reachable[dep] {
				reachable[dep] = true
				queue = append(queue, dep)
			}
		}
	}
	return reachable
}

func validate(out io.Writer, targetRel string, symbols []exportedSymbol, reachable map[types.Object]bool, baseline map[string]bool) error {
	dead := make(map[string]exportedSymbol)
	var violations []string
	ratcheted := 0

	for _, sym := range symbols {
		if reachable[sym.obj] {
			continue
		}
		dead[sym.name] = sym
		if baseline[sym.name] {
			ratcheted++
			continue
		}
		violations = append(violations, fmt.Sprintf("%s: %s %s has zero production references outside %s", targetRel, sym.kind, sym.name, targetRel))
	}

	baselineNames := make([]string, 0, len(baseline))
	for name := range baseline {
		baselineNames = append(baselineNames, name)
	}
	slices.Sort(baselineNames)
	for _, name := range baselineNames {
		if _, isDead := dead[name]; !isDead {
			violations = append(violations, fmt.Sprintf("%s: %s is a stale baseline entry; remove from baseline", targetRel, name))
		}
	}

	if len(violations) > 0 {
		for _, msg := range violations {
			if _, err := fmt.Fprintf(out, "FAIL: %s\n", msg); err != nil {
				return err
			}
		}
		return fmt.Errorf("domain dead-export check failed with %d violation(s)", len(violations))
	}
	_, err := fmt.Fprintf(out, "OK: %d exported symbols in %s verified (%d ratcheted)\n", len(symbols), targetRel, ratcheted)
	return err
}

func run(args []string, out io.Writer) error {
	flags := flag.NewFlagSet("check-domain-exports", flag.ContinueOnError)
	flags.SetOutput(out)
	root := flags.String("root", ".", "repository root directory")
	pkgRel := flags.String("pkg", defaultTargetPkg, "target package path relative to module root")
	baselinePath := flags.String("baseline", defaultBaselinePath, "path to JSON ratchet baseline (empty to disable)")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 || strings.TrimSpace(*pkgRel) == "" {
		return fmt.Errorf("expected non-empty --pkg and no positional arguments")
	}

	resolvedBaseline := *baselinePath
	if resolvedBaseline != "" && !filepath.IsAbs(resolvedBaseline) {
		resolvedBaseline = filepath.Join(*root, resolvedBaseline)
	}
	baseline, err := loadBaseline(resolvedBaseline)
	if err != nil {
		return err
	}
	pkgs, err := loadPackages(*root)
	if err != nil {
		return err
	}
	targetPkg, err := findTargetPackage(pkgs, *pkgRel)
	if err != nil {
		return err
	}

	symbols := collectExportedSymbols(targetPkg)
	roots := collectExternalRoots(pkgs, targetPkg)
	internalRefs := buildInternalRefs(targetPkg)
	reachable := propagateReachable(roots, internalRefs)
	return validate(out, strings.TrimPrefix(filepath.ToSlash(*pkgRel), "./"), symbols, reachable, baseline)
}

func main() {
	if err := run(os.Args[1:], os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
