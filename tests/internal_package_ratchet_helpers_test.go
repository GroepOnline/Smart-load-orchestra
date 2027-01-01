package tests

import (
	"encoding/json"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

const (
	defaultInternalPkgMaxFiles = 20
	defaultInternalPkgMaxLines = 5000
)

type internalPackageBudget struct {
	Files int `json:"files"`
	Lines int `json:"lines"`
}

type fileBudgetsBaseline struct {
	MaxInternalPkgFiles int                              `json:"max_internal_pkg_files"`
	MaxInternalPkgLines int                              `json:"max_internal_pkg_lines"`
	InternalPackages    map[string]internalPackageBudget `json:"internal_packages"`
}

func loadInternalPackageBaseline(t *testing.T, path string) (int, int, map[string]internalPackageBudget) {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	var parsed fileBudgetsBaseline
	if err := json.Unmarshal(raw, &parsed); err != nil {
		t.Fatalf("parse %s: %v", path, err)
	}
	maxFiles := defaultInternalPkgMaxFiles
	if parsed.MaxInternalPkgFiles > 0 {
		maxFiles = parsed.MaxInternalPkgFiles
	}
	maxLines := defaultInternalPkgMaxLines
	if parsed.MaxInternalPkgLines > 0 {
		maxLines = parsed.MaxInternalPkgLines
	}
	out := make(map[string]internalPackageBudget, len(parsed.InternalPackages))
	for k, v := range parsed.InternalPackages {
		out[filepath.ToSlash(strings.TrimPrefix(k, "./"))] = v
	}
	return maxFiles, maxLines, out
}

func assertInternalRatchetFixture(
	t *testing.T,
	name string,
	setup func(internalRoot string),
	baselines map[string]internalPackageBudget,
	maxFiles, maxLines int,
	want ...string,
) {
	t.Helper()
	internalRoot := filepath.Join(t.TempDir(), "internal")
	if err := os.MkdirAll(internalRoot, 0o755); err != nil {
		t.Fatal(err)
	}
	setup(internalRoot)
	found, err := auditInternalPackages(internalRoot, baselines, maxFiles, maxLines)
	if err != nil {
		t.Fatalf("%s: %v", name, err)
	}
	if !slices.Equal(found, want) {
		t.Errorf("%s: violations %v, want %v", name, found, want)
	}
}

func auditInternalPackages(internalRoot string, baselines map[string]internalPackageBudget, maxFiles, maxLines int) ([]string, error) {
	counts, err := countInternalPackagesProductionGo(internalRoot)
	if err != nil {
		return nil, err
	}
	pkgs := make([]string, 0, len(counts))
	for pkg := range counts {
		pkgs = append(pkgs, pkg)
	}
	slices.Sort(pkgs)

	var findings []string
	for _, pkg := range pkgs {
		findings = append(findings, checkInternalPackageBudget(pkg, counts[pkg], baselines, maxFiles, maxLines)...)
	}

	baselineNames := make([]string, 0, len(baselines))
	for name := range baselines {
		baselineNames = append(baselineNames, name)
	}
	slices.Sort(baselineNames)
	for _, name := range baselineNames {
		if _, ok := counts[name]; !ok {
			findings = append(findings, fmt.Sprintf("%s: stale ratchet baseline entry (package missing); remove entry from tools/check-file-budgets/baseline.json", name))
		}
	}
	return findings, nil
}

func countInternalPackagesProductionGo(internalRoot string) (map[string]internalPackageBudget, error) {
	counts := make(map[string]internalPackageBudget)
	err := filepath.WalkDir(internalRoot, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() || !strings.HasSuffix(path, ".go") ||
			strings.HasSuffix(path, "_test.go") ||
			strings.HasSuffix(path, ".gen.go") ||
			strings.HasSuffix(path, "_gen.go") {
			return nil
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		parsed, err := parser.ParseFile(token.NewFileSet(), path, raw, parser.ParseComments)
		if err != nil {
			return err
		}
		if ast.IsGenerated(parsed) {
			return nil
		}
		relDir, err := filepath.Rel(internalRoot, filepath.Dir(path))
		if err != nil {
			return err
		}
		pkgKey := "internal/" + filepath.ToSlash(relDir)
		if relDir == "." {
			pkgKey = "internal"
		}
		cur := counts[pkgKey]
		cur.Files++
		cur.Lines += countLinesBytes(raw)
		counts[pkgKey] = cur
		return nil
	})
	return counts, err
}

func checkInternalPackageBudget(pkg string, got internalPackageBudget, baselines map[string]internalPackageBudget, maxFiles, maxLines int) []string {
	var findings []string
	ceiling, ratcheted := baselines[pkg]
	if !ratcheted {
		if got.Files > maxFiles {
			findings = append(findings, fmt.Sprintf("%s: %d production Go files exceeds default cap of %d; extract focused subpackages", pkg, got.Files, maxFiles))
		}
		if got.Lines > maxLines {
			findings = append(findings, fmt.Sprintf("%s: %d production Go lines exceeds default cap of %d; extract focused subpackages", pkg, got.Lines, maxLines))
		}
		return findings
	}
	if ceiling.Files <= maxFiles && ceiling.Lines <= maxLines {
		findings = append(findings, fmt.Sprintf("%s: ratchet cap (%d files, %d lines) is within default cap (%d files, %d lines); remove entry from tools/check-file-budgets/baseline.json", pkg, ceiling.Files, ceiling.Lines, maxFiles, maxLines))
		return findings
	}
	if got.Files <= maxFiles && got.Lines <= maxLines {
		findings = append(findings, fmt.Sprintf("%s: within default cap (%d files <= %d, %d lines <= %d); remove entry from tools/check-file-budgets/baseline.json", pkg, got.Files, maxFiles, got.Lines, maxLines))
		return findings
	}
	if got.Files > ceiling.Files {
		findings = append(findings, fmt.Sprintf("%s: %d production Go files exceeds ratchet ceiling of %d; extract focused subpackages", pkg, got.Files, ceiling.Files))
	} else if got.Files < ceiling.Files {
		findings = append(findings, fmt.Sprintf("%s: %d production Go files is below ratchet ceiling %d; lower files cap to %d in tools/check-file-budgets/baseline.json", pkg, got.Files, ceiling.Files, got.Files))
	}
	if got.Lines > ceiling.Lines {
		findings = append(findings, fmt.Sprintf("%s: %d production Go lines exceeds ratchet ceiling of %d; extract focused subpackages", pkg, got.Lines, ceiling.Lines))
	} else if got.Lines < ceiling.Lines {
		findings = append(findings, fmt.Sprintf("%s: %d production Go lines is below ratchet ceiling %d; lower lines cap to %d in tools/check-file-budgets/baseline.json", pkg, got.Lines, ceiling.Lines, got.Lines))
	}
	return findings
}
