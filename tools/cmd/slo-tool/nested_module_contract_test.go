package main

import (
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
)

type localReplaceModule struct {
	RelFromRepo string // e.g. "third_party/auth-go"
}

func parseLocalReplaceTargets(goModContent string) []string {
	var targets []string
	inReplaceBlock := false
	for line := range strings.SplitSeq(goModContent, "\n") {
		if idx := strings.Index(line, "//"); idx >= 0 {
			line = line[:idx]
		}
		trimmed := strings.TrimSpace(line)
		if trimmed == "" {
			continue
		}
		if inReplaceBlock {
			if trimmed == ")" {
				inReplaceBlock = false
				continue
			}
			if target, ok := extractReplaceLocalPath(trimmed); ok {
				targets = append(targets, target)
			}
			continue
		}
		if rest, ok := strings.CutPrefix(trimmed, "replace"); ok {
			rest = strings.TrimSpace(rest)
			if strings.HasPrefix(rest, "(") {
				inReplaceBlock = true
				continue
			}
			if target, ok := extractReplaceLocalPath(rest); ok {
				targets = append(targets, target)
			}
		}
	}
	return targets
}

func extractReplaceLocalPath(spec string) (string, bool) {
	_, after, ok := strings.Cut(spec, "=>")
	if !ok {
		return "", false
	}
	fields := strings.Fields(after)
	if len(fields) == 0 {
		return "", false
	}
	target := strings.Trim(fields[0], `"`)
	if !strings.HasPrefix(target, "./") && !strings.HasPrefix(target, "../") {
		return "", false
	}
	return filepath.ToSlash(filepath.Clean(target)), true
}

func discoverSLOLocalReplaceModules(root string) ([]localReplaceModule, error) {
	goModPath := filepath.Join(root, "go.mod")
	raw, err := os.ReadFile(goModPath)
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", goModPath, err)
	}
	seen := make(map[string]struct{})
	var mods []localReplaceModule
	for _, target := range parseLocalReplaceTargets(string(raw)) {
		absModDir := filepath.Clean(filepath.Join(root, filepath.FromSlash(target)))
		if _, err := os.Stat(filepath.Join(absModDir, "go.mod")); err != nil {
			return nil, fmt.Errorf("%s replaces local path %q but %s/go.mod does not exist", goModPath, target, absModDir)
		}
		rel, err := filepath.Rel(root, absModDir)
		if err != nil {
			return nil, fmt.Errorf("rel path for %s: %w", absModDir, err)
		}
		rel = filepath.ToSlash(filepath.Clean(rel))
		if _, dup := seen[rel]; dup {
			continue
		}
		seen[rel] = struct{}{}
		mods = append(mods, localReplaceModule{RelFromRepo: rel})
	}
	slices.SortFunc(mods, func(a, b localReplaceModule) int {
		return strings.Compare(a.RelFromRepo, b.RelFromRepo)
	})
	return mods, nil
}

func extractGNUmakefileTargetRecipe(makefileText, target string) (string, bool) {
	re := regexp.MustCompile(fmt.Sprintf(`(?m)^%s:[^\n]*\n((?:\t[^\n]*\n?)*)`, regexp.QuoteMeta(target)))
	m := re.FindStringSubmatch(makefileText)
	if len(m) < 2 {
		return "", false
	}
	return m[1], true
}

func checkSLONestedModuleCoverage(root string, mods []localReplaceModule) []string {
	makefileRaw, err := os.ReadFile(filepath.Join(root, "GNUmakefile"))
	if err != nil {
		return []string{fmt.Sprintf("read GNUmakefile: %v", err)}
	}
	gateRaw, err := os.ReadFile(filepath.Join(root, "tools", "internal", "verifygate", "gate.go"))
	if err != nil {
		return []string{fmt.Sprintf("read tools/internal/verifygate/gate.go: %v", err)}
	}
	checksRaw, err := os.ReadFile(filepath.Join(root, "tools", "internal", "verifygate", "checks.go"))
	if err != nil {
		return []string{fmt.Sprintf("read tools/internal/verifygate/checks.go: %v", err)}
	}
	preCommitRaw, err := os.ReadFile(filepath.Join(root, ".githooks", "pre-commit"))
	if err != nil {
		return []string{fmt.Sprintf("read .githooks/pre-commit: %v", err)}
	}
	flakyRaw, err := os.ReadFile(filepath.Join(root, ".github", "workflows", "flaky-nightly.yml"))
	if err != nil {
		return []string{fmt.Sprintf("read .github/workflows/flaky-nightly.yml: %v", err)}
	}

	makefileText := string(makefileRaw)
	gateText := string(gateRaw)
	checksText := string(checksRaw)
	preCommitText := string(preCommitRaw)
	flakyText := string(flakyRaw)

	var errs []string
	for _, mod := range mods {
		errs = append(errs, checkSLOGNUmakefileTargets(makefileText, mod)...)
		if !containsModulePathRef(gateText, mod.RelFromRepo) {
			errs = append(errs, fmt.Sprintf("tools/internal/verifygate/gate.go missing go vet coverage for nested module %s", mod.RelFromRepo))
		}
		if !strings.Contains(checksText, mod.RelFromRepo) || !strings.Contains(checksText, "govulncheck") {
			errs = append(errs, fmt.Sprintf("tools/internal/verifygate/checks.go missing govulncheck coverage for nested module %s", mod.RelFromRepo))
		}
		if !strings.Contains(preCommitText, mod.RelFromRepo) || !strings.Contains(preCommitText, "go vet") {
			errs = append(errs, fmt.Sprintf(".githooks/pre-commit missing go vet coverage for nested module %s", mod.RelFromRepo))
		}
		if !strings.Contains(flakyText, mod.RelFromRepo) || !strings.Contains(flakyText, "-race") {
			errs = append(errs, fmt.Sprintf(".github/workflows/flaky-nightly.yml missing -race coverage for nested module %s", mod.RelFromRepo))
		}
	}
	return errs
}

func containsModulePathRef(goSrc, relPath string) bool {
	if strings.Contains(goSrc, relPath) {
		return true
	}
	parts := strings.Split(relPath, "/")
	quoted := make([]string, len(parts))
	for i, p := range parts {
		quoted[i] = `"` + p + `"`
	}
	return strings.Contains(goSrc, strings.Join(quoted, ", "))
}

func checkSLOGNUmakefileTargets(makefileText string, mod localReplaceModule) []string {
	var errs []string
	for _, target := range []string{"coverage-profile", "test-race", "verify-security"} {
		recipe, ok := extractGNUmakefileTargetRecipe(makefileText, target)
		if !ok {
			errs = append(errs, fmt.Sprintf("GNUmakefile missing target %q", target))
			continue
		}
		if !strings.Contains(recipe, mod.RelFromRepo) {
			errs = append(errs, fmt.Sprintf("GNUmakefile target %q missing nested module %s", target, mod.RelFromRepo))
		}
	}
	lintRecipe, ok := extractGNUmakefileTargetRecipe(makefileText, "verify-lint")
	if !ok {
		errs = append(errs, `GNUmakefile missing target "verify-lint"`)
		return errs
	}
	for _, toolCheck := range []struct {
		name  string
		token string
	}{
		{name: "golangci-lint", token: "GOLANGCI_BIN"},
		{name: "go fix", token: "go fix"},
		{name: "revive", token: "revive"},
	} {
		if !recipeHasLineWithBoth(lintRecipe, toolCheck.token, mod.RelFromRepo) {
			errs = append(errs, fmt.Sprintf("GNUmakefile target %q missing %s coverage for nested module %s", "verify-lint", toolCheck.name, mod.RelFromRepo))
		}
	}
	return errs
}

func recipeHasLineWithBoth(recipe, a, b string) bool {
	for line := range strings.SplitSeq(recipe, "\n") {
		if strings.Contains(line, a) && strings.Contains(line, b) {
			return true
		}
	}
	return false
}

func TestSLOLocalReplaceModulesWiredIntoGates(t *testing.T) {
	t.Parallel()
	root := repoRoot(t)
	mods, err := discoverSLOLocalReplaceModules(root)
	if err != nil {
		t.Fatalf("discover local replace modules: %v", err)
	}
	if len(mods) == 0 {
		t.Fatal("expected at least one local replace nested Go module (third_party/auth-go)")
	}
	foundAuthGo := false
	for _, m := range mods {
		if m.RelFromRepo == "third_party/auth-go" {
			foundAuthGo = true
		}
	}
	if !foundAuthGo {
		t.Fatalf("expected third_party/auth-go in discovered modules, got %+v", mods)
	}

	if errs := checkSLONestedModuleCoverage(root, mods); len(errs) > 0 {
		t.Fatalf("nested module CI/hook gate gaps:\n- %s", strings.Join(errs, "\n- "))
	}
}

func TestSLONestedModuleContractFailsWhenUnwired(t *testing.T) {
	t.Parallel()
	tmp := t.TempDir()
	mustWrite := func(rel, content string) {
		full := filepath.Join(tmp, rel)
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	mustWrite("go.mod", "module example.com/slo\n\ngo 1.27\n\nreplace example.com/unwired => ./third_party/unwired-mod\n")
	mustWrite("third_party/unwired-mod/go.mod", "module example.com/unwired\n\ngo 1.24\n")

	mods, err := discoverSLOLocalReplaceModules(tmp)
	if err != nil {
		t.Fatalf("discover simulated module: %v", err)
	}
	if len(mods) != 1 || mods[0].RelFromRepo != "third_party/unwired-mod" {
		t.Fatalf("unexpected discovered modules: %+v", mods)
	}

	errs := checkSLONestedModuleCoverage(repoRoot(t), mods)
	joined := strings.Join(errs, "\n")
	for _, want := range []string{
		`GNUmakefile target "coverage-profile"`,
		`GNUmakefile target "test-race"`,
		`GNUmakefile target "verify-security"`,
		`GNUmakefile target "verify-lint" missing golangci-lint`,
		`GNUmakefile target "verify-lint" missing go fix`,
		`GNUmakefile target "verify-lint" missing revive`,
		`tools/internal/verifygate/gate.go`,
		`tools/internal/verifygate/checks.go`,
		`.githooks/pre-commit`,
		`.github/workflows/flaky-nightly.yml`,
	} {
		if !strings.Contains(joined, want) {
			t.Errorf("expected missing-coverage error mentioning %q, got:\n%s", want, joined)
		}
	}
}
