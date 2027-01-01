package main

import (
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
	defaultMaxInternalPkgFiles = 20
	defaultMaxInternalPkgLines = 5000
)

type internalPackageBudget struct {
	Files int `json:"files"`
	Lines int `json:"lines"`
}

type internalPackageLimits struct {
	MaxFiles int
	MaxLines int
}

func effectiveInternalPackageLimits(b baselineFile) internalPackageLimits {
	lim := internalPackageLimits{
		MaxFiles: defaultMaxInternalPkgFiles,
		MaxLines: defaultMaxInternalPkgLines,
	}
	if b.MaxInternalPkgFiles > 0 {
		lim.MaxFiles = b.MaxInternalPkgFiles
	}
	if b.MaxInternalPkgLines > 0 {
		lim.MaxLines = b.MaxInternalPkgLines
	}
	return lim
}

func scanInternalPackages(root string, prodFiles []string) (map[string]internalPackageBudget, error) {
	counts := make(map[string]internalPackageBudget)
	for _, rel := range prodFiles {
		p := filepath.ToSlash(strings.TrimPrefix(rel, "./"))
		if !strings.HasPrefix(p, "internal/") || !isCheckedBudgetFile(p) || !strings.HasSuffix(p, ".go") {
			continue
		}
		fullPath := filepath.Join(root, filepath.FromSlash(p))
		info, err := os.Lstat(fullPath)
		if err != nil {
			if os.IsNotExist(err) {
				continue
			}
			return nil, fmt.Errorf("stat %s: %w", p, err)
		}
		if info.Mode()&os.ModeSymlink != 0 || info.IsDir() {
			continue
		}
		raw, err := os.ReadFile(fullPath) //nolint:gosec // internal tool reads workspace file path
		if err != nil {
			return nil, fmt.Errorf("read %s: %w", p, err)
		}
		parsed, err := parser.ParseFile(token.NewFileSet(), fullPath, raw, parser.ParseComments)
		if err != nil {
			return nil, fmt.Errorf("parse %s: %w", p, err)
		}
		if ast.IsGenerated(parsed) {
			continue
		}
		pkgDir := filepath.ToSlash(filepath.Dir(p))
		cur := counts[pkgDir]
		cur.Files++
		cur.Lines += countLines(raw)
		counts[pkgDir] = cur
	}
	return counts, nil
}

func validateInternalPackageBudgets(counts map[string]internalPackageBudget, b baselineFile) []string {
	lim := effectiveInternalPackageLimits(b)
	pkgs := make([]string, 0, len(counts))
	for pkg := range counts {
		pkgs = append(pkgs, pkg)
	}
	slices.Sort(pkgs)

	var violations []string
	for _, pkg := range pkgs {
		capVal, ratcheted := b.InternalPackages[pkg]
		violations = append(violations, validateSingleInternalPackage(pkg, counts[pkg], lim, capVal, ratcheted)...)
	}

	baselinePkgs := make([]string, 0, len(b.InternalPackages))
	for pkg := range b.InternalPackages {
		baselinePkgs = append(baselinePkgs, pkg)
	}
	slices.Sort(baselinePkgs)
	for _, pkg := range baselinePkgs {
		if _, ok := counts[pkg]; !ok {
			violations = append(violations, fmt.Sprintf("stale-internal-pkg-baseline %s: package missing or has no production Go files; remove entry from baseline", pkg))
		}
	}
	return violations
}

func validateSingleInternalPackage(pkg string, got internalPackageBudget, lim internalPackageLimits, capVal internalPackageBudget, ratcheted bool) []string {
	if !ratcheted {
		return validateUnratchetedInternalPackage(pkg, got, lim)
	}
	if capVal.Files <= 0 || capVal.Lines <= 0 {
		return []string{fmt.Sprintf("invalid-internal-pkg-baseline %s: ratchet cap must specify positive files and lines", pkg)}
	}
	if capVal.Files <= lim.MaxFiles && capVal.Lines <= lim.MaxLines {
		return []string{fmt.Sprintf("loose-internal-pkg-baseline %s: ratchet cap (%d files, %d lines) is at or below default budget (%d files, %d lines); remove entry from baseline",
			pkg, capVal.Files, capVal.Lines, lim.MaxFiles, lim.MaxLines)}
	}
	if got.Files <= lim.MaxFiles && got.Lines <= lim.MaxLines {
		return []string{fmt.Sprintf("loose-internal-pkg-baseline %s: (%d files, %d lines) is now within default budget (%d files, %d lines); remove entry from baseline",
			pkg, got.Files, got.Lines, lim.MaxFiles, lim.MaxLines)}
	}
	var violations []string
	if got.Files > capVal.Files {
		violations = append(violations, fmt.Sprintf("internal-pkg-files %s: %d production Go files exceeds ratchet cap of %d files (extract focused subpackages)", pkg, got.Files, capVal.Files))
	} else if got.Files < capVal.Files {
		violations = append(violations, fmt.Sprintf("loose-internal-pkg-baseline %s: %d production Go files is below ratchet cap %d; lower files cap to %d in baseline", pkg, got.Files, capVal.Files, got.Files))
	}
	if got.Lines > capVal.Lines {
		violations = append(violations, fmt.Sprintf("internal-pkg-lines %s: %d production Go lines exceeds ratchet cap of %d lines (extract focused subpackages)", pkg, got.Lines, capVal.Lines))
	} else if got.Lines < capVal.Lines {
		violations = append(violations, fmt.Sprintf("loose-internal-pkg-baseline %s: %d production Go lines is below ratchet cap %d; lower lines cap to %d in baseline", pkg, got.Lines, capVal.Lines, got.Lines))
	}
	return violations
}

func validateUnratchetedInternalPackage(pkg string, got internalPackageBudget, lim internalPackageLimits) []string {
	var violations []string
	if got.Files > lim.MaxFiles {
		violations = append(violations, fmt.Sprintf("internal-pkg-files %s: %d production Go files exceeds default cap of %d files (extract focused subpackages)", pkg, got.Files, lim.MaxFiles))
	}
	if got.Lines > lim.MaxLines {
		violations = append(violations, fmt.Sprintf("internal-pkg-lines %s: %d production Go lines exceeds default cap of %d lines (extract focused subpackages)", pkg, got.Lines, lim.MaxLines))
	}
	return violations
}
