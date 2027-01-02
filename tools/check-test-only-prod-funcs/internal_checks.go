package main

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"go/types"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"golang.org/x/tools/go/packages"
)

type deprecatedSymbol struct {
	obj     types.Object
	relPath string
	line    int
	name    string
}

func isInternalPackage(p *packages.Package) bool {
	if p == nil || p.Name == "main" || len(p.Syntax) == 0 {
		return false
	}
	rel := p.PkgPath
	if p.Module != nil && p.Module.Path != "" {
		rel = strings.TrimPrefix(rel, p.Module.Path+"/")
	}
	return slices.Contains(strings.Split(rel, "/"), "internal")
}

func collectIgnoredFileImports(p *packages.Package, imported map[string]bool) {
	fset := token.NewFileSet()
	for _, file := range p.IgnoredFiles {
		if !strings.HasSuffix(file, ".go") || strings.HasSuffix(file, "_test.go") {
			continue
		}
		parsed, err := parser.ParseFile(fset, file, nil, parser.ImportsOnly|parser.ParseComments)
		if err != nil || ast.IsGenerated(parsed) {
			continue
		}
		for _, imp := range parsed.Imports {
			if path, err := strconv.Unquote(imp.Path.Value); err == nil && path != "" {
				imported[path] = true
			}
		}
	}
}

func isTestSupportPackage(p *packages.Package) bool {
	if p == nil {
		return false
	}
	return strings.HasSuffix(p.Name, "test") || p.Name == "testutil"
}

func isRootProdFunc(p *packages.Package, fd *ast.FuncDecl, generated bool) bool {
	if generated || isEntryPoint(p, fd) {
		return true
	}
	if !token.IsExported(fd.Name.Name) {
		return false
	}
	return !isInternalPackage(p) || isTestSupportPackage(p)
}

func findOrphanedInternalPackages(absRoot string, pkgs []*packages.Package) []string {
	imported := make(map[string]bool, len(pkgs))
	for _, p := range pkgs {
		for impPath := range p.Imports {
			imported[impPath] = true
		}
		collectIgnoredFileImports(p, imported)
	}

	var violations []string
	for _, p := range pkgs {
		if !isInternalPackage(p) || isTestSupportPackage(p) || imported[p.PkgPath] {
			continue
		}
		pkgDir := p.PkgPath
		if len(p.GoFiles) > 0 {
			pkgDir = filepath.ToSlash(filepath.Dir(relativePath(absRoot, p.GoFiles[0])))
		}
		violations = append(violations, fmt.Sprintf("%s: internal package %s has zero production importers", pkgDir, p.PkgPath))
	}
	return violations
}

func hasDeprecatedDoc(groups ...*ast.CommentGroup) bool {
	for _, cg := range groups {
		if cg == nil {
			continue
		}
		for line := range strings.SplitSeq(cg.Text(), "\n") {
			if strings.HasPrefix(strings.TrimSpace(line), "Deprecated:") {
				return true
			}
		}
	}
	return false
}

func canonicalObject(obj types.Object) types.Object {
	if fn, ok := obj.(*types.Func); ok {
		return fn.Origin()
	}
	return obj
}

func formatSymbolName(obj types.Object) string {
	if fn, ok := obj.(*types.Func); ok {
		return fn.FullName()
	}
	if obj.Pkg() != nil {
		return obj.Pkg().Path() + "." + obj.Name()
	}
	return obj.Name()
}

func recordDeprecatedIdent(absRoot string, p *packages.Package, id *ast.Ident, out map[types.Object]deprecatedSymbol) {
	if id == nil || !token.IsExported(id.Name) {
		return
	}
	obj := p.TypesInfo.Defs[id]
	if obj == nil {
		return
	}
	canon := canonicalObject(obj)
	pos := p.Fset.Position(id.Pos())
	out[canon] = deprecatedSymbol{
		obj:     canon,
		relPath: relativePath(absRoot, pos.Filename),
		line:    pos.Line,
		name:    formatSymbolName(canon),
	}
}

func collectGenDeclDeprecated(
	absRoot string,
	p *packages.Package,
	gd *ast.GenDecl,
	out map[types.Object]deprecatedSymbol,
	deprecatedSpecs map[ast.Spec]bool,
) {
	for _, spec := range gd.Specs {
		switch s := spec.(type) {
		case *ast.TypeSpec:
			if hasDeprecatedDoc(s.Doc, gd.Doc) {
				deprecatedSpecs[s] = true
				recordDeprecatedIdent(absRoot, p, s.Name, out)
			}
		case *ast.ValueSpec:
			if hasDeprecatedDoc(s.Doc, gd.Doc) {
				deprecatedSpecs[s] = true
				for _, name := range s.Names {
					recordDeprecatedIdent(absRoot, p, name, out)
				}
			}
		}
	}
}

func collectPackageDeprecatedSymbols(
	absRoot string,
	p *packages.Package,
	out map[types.Object]deprecatedSymbol,
	deprecatedDecls map[ast.Decl]bool,
	deprecatedSpecs map[ast.Spec]bool,
) {
	if !isInternalPackage(p) || p.TypesInfo == nil || p.Types == nil {
		return
	}
	for _, f := range p.Syntax {
		if ast.IsGenerated(f) {
			continue
		}
		for _, decl := range f.Decls {
			switch d := decl.(type) {
			case *ast.FuncDecl:
				if d.Name != nil && token.IsExported(d.Name.Name) && hasDeprecatedDoc(d.Doc) {
					deprecatedDecls[d] = true
					recordDeprecatedIdent(absRoot, p, d.Name, out)
				}
			case *ast.GenDecl:
				collectGenDeclDeprecated(absRoot, p, d, out, deprecatedSpecs)
			}
		}
	}
}

func isMethodOnDeprecatedType(info *types.Info, decl ast.Decl, deprecated map[types.Object]deprecatedSymbol) bool {
	fd, ok := decl.(*ast.FuncDecl)
	if !ok || fd.Recv == nil || len(fd.Recv.List) == 0 {
		return false
	}
	recvType := info.TypeOf(fd.Recv.List[0].Type)
	if ptr, ok := recvType.(*types.Pointer); ok {
		recvType = ptr.Elem()
	}
	named, ok := recvType.(*types.Named)
	if !ok {
		return false
	}
	_, found := deprecated[named.Origin().Obj()]
	return found
}

func markNodeDeprecatedUses(
	info *types.Info,
	node ast.Node,
	deprecated map[types.Object]deprecatedSymbol,
	referenced map[types.Object]bool,
) {
	ast.Inspect(node, func(n ast.Node) bool {
		id, ok := n.(*ast.Ident)
		if !ok {
			return true
		}
		obj := info.Uses[id]
		if obj == nil {
			return true
		}
		canon := canonicalObject(obj)
		if _, isDeprecated := deprecated[canon]; isDeprecated {
			referenced[canon] = true
		}
		return true
	})
}

func markPackageDeprecatedUses(
	p *packages.Package,
	deprecated map[types.Object]deprecatedSymbol,
	deprecatedDecls map[ast.Decl]bool,
	deprecatedSpecs map[ast.Spec]bool,
	referenced map[types.Object]bool,
) {
	if p.TypesInfo == nil {
		return
	}
	if isInternalPackage(p) && p.Types != nil {
		ignoredByPkg := map[string]map[string]bool{}
		collectIgnoredFileRefsInto(p, ignoredByPkg)
		ignoredRefs := ignoredByPkg[p.PkgPath]
		for obj := range deprecated {
			if obj.Pkg() == p.Types && ignoredRefs[obj.Name()] {
				referenced[obj] = true
			}
		}
	}
	for _, f := range p.Syntax {
		for _, decl := range f.Decls {
			if deprecatedDecls[decl] || isMethodOnDeprecatedType(p.TypesInfo, decl, deprecated) {
				continue
			}
			if gd, ok := decl.(*ast.GenDecl); ok {
				for _, spec := range gd.Specs {
					if !deprecatedSpecs[spec] {
						markNodeDeprecatedUses(p.TypesInfo, spec, deprecated, referenced)
					}
				}
				continue
			}
			markNodeDeprecatedUses(p.TypesInfo, decl, deprecated, referenced)
		}
	}
}

func findUnreferencedDeprecatedInternalSymbols(absRoot string, pkgs []*packages.Package) []string {
	deprecated := map[types.Object]deprecatedSymbol{}
	deprecatedDecls := map[ast.Decl]bool{}
	deprecatedSpecs := map[ast.Spec]bool{}
	for _, p := range pkgs {
		collectPackageDeprecatedSymbols(absRoot, p, deprecated, deprecatedDecls, deprecatedSpecs)
	}
	if len(deprecated) == 0 {
		return nil
	}

	referenced := make(map[types.Object]bool, len(deprecated))
	for _, p := range pkgs {
		markPackageDeprecatedUses(p, deprecated, deprecatedDecls, deprecatedSpecs, referenced)
	}

	var violations []string
	for obj, sym := range deprecated {
		if !referenced[obj] {
			violations = append(violations, fmt.Sprintf("%s:%d: deprecated exported internal symbol %s has zero production references", sym.relPath, sym.line, sym.name))
		}
	}
	return violations
}
