package ci03

import (
	"encoding/json"
	"fmt"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
)

var (
	goRunRE        = regexp.MustCompile(`\bgo (test|build|vet|run)\b`)
	nodeRunRE      = regexp.MustCompile(`\b(npm|pnpm|node)\b`)
	bunRunRE       = regexp.MustCompile(`\bbun\b`)
	pythonRunRE    = regexp.MustCompile(`\bpython(3)?\b`)
	versionRE      = regexp.MustCompile(`^[0-9]+(\.[0-9]+){0,2}$`)
	goModVersionRE = regexp.MustCompile(`(?m)^go\s+([0-9]+(?:\.[0-9]+){0,2})`)
	viteMajorRE    = regexp.MustCompile(`([0-9]+)(?:\.|$)`)
	bunRunCmdRE    = regexp.MustCompile(`\bbun\s+run\s+`)
	bunInvokedRE   = regexp.MustCompile(`\bbun\s+run\s+([A-Za-z0-9:_-]+)`)
	nodeTokenRE    = regexp.MustCompile(`(?:^|[^A-Za-z0-9_-])node(?:$|[^A-Za-z0-9_-])`)
	viteTokenRE    = regexp.MustCompile(`\bvite\b`)
)

// RuntimeOrder defines the canonical ordering of detected runtimes.
var RuntimeOrder = []string{"go", "node", "bun", "python", "rust", "ops"}

// ToolchainEntry describes a detected runtime and its evidence.
type ToolchainEntry struct {
	Runtime    string   `json:"runtime"`
	Evidence   []string `json:"evidence"`
	MinVersion string   `json:"min_version,omitempty"`
}

func runtimeRank(name string) int {
	for i, r := range RuntimeOrder {
		if r == name {
			return i
		}
	}
	return len(RuntimeOrder)
}

func versionKey(v string) [3]int {
	var out [3]int
	parts := strings.Split(v, ".")
	for i := 0; i < len(parts) && i < 3; i++ {
		n, _ := strconv.Atoi(parts[i])
		out[i] = n
	}
	return out
}

func highestVersion(left, right string) string {
	if left == "" {
		return right
	}
	if right == "" {
		return left
	}
	lk, rk := versionKey(left), versionKey(right)
	for i := 0; i < 3; i++ {
		if lk[i] != rk[i] {
			if lk[i] > rk[i] {
				return left
			}
			return right
		}
	}
	return left
}

func addRuntime(entries *[]ToolchainEntry, name, evidence, minVersion string) *ToolchainEntry {
	for i := range *entries {
		if (*entries)[i].Runtime == name {
			if !containsString((*entries)[i].Evidence, evidence) {
				(*entries)[i].Evidence = append((*entries)[i].Evidence, evidence)
			}
			if minVersion != "" {
				(*entries)[i].MinVersion = highestVersion((*entries)[i].MinVersion, minVersion)
			}
			return &(*entries)[i]
		}
	}
	entry := ToolchainEntry{
		Runtime:    name,
		Evidence:   []string{evidence},
		MinVersion: minVersion,
	}
	*entries = append(*entries, entry)
	return &(*entries)[len(*entries)-1]
}

func containsString(items []string, target string) bool {
	for _, s := range items {
		if s == target {
			return true
		}
	}
	return false
}

// BaseToolchain detects baseline runtimes from step uses and run commands.
func BaseToolchain(uses, runs []string) []ToolchainEntry {
	combined := make([]string, 0, len(uses)+len(runs))
	combined = append(combined, uses...)
	combined = append(combined, runs...)
	text := strings.ToLower(strings.Join(combined, " "))
	var entries []ToolchainEntry

	switch {
	case strings.Contains(text, "setup-go"):
		addRuntime(&entries, "go", "workflow uses actions/setup-go", "")
	case goRunRE.MatchString(text):
		addRuntime(&entries, "go", "workflow run uses go", "")
	}
	switch {
	case strings.Contains(text, "setup-node"):
		addRuntime(&entries, "node", "workflow uses actions/setup-node", "")
	case nodeRunRE.MatchString(text):
		addRuntime(&entries, "node", "workflow run uses node/npm/pnpm", "")
	}
	switch {
	case strings.Contains(text, "setup-bun"):
		addRuntime(&entries, "bun", "workflow uses oven-sh/setup-bun", "")
	case bunRunRE.MatchString(text):
		addRuntime(&entries, "bun", "workflow run uses bun", "")
	}
	switch {
	case strings.Contains(text, "setup-python"):
		addRuntime(&entries, "python", "workflow uses actions/setup-python", "")
	case pythonRunRE.MatchString(text):
		addRuntime(&entries, "python", "workflow run uses python", "")
	}
	if strings.Contains(text, "setup-rust") || strings.Contains(text, "cargo") {
		addRuntime(&entries, "rust", "workflow uses rust/cargo", "")
	}
	if len(entries) == 0 {
		addRuntime(&entries, "ops", "workflow uses shell/ops steps without a detected language runtime", "")
	}
	sortToolchain(entries)
	return entries
}

func sortToolchain(entries []ToolchainEntry) {
	sort.SliceStable(entries, func(i, j int) bool {
		return runtimeRank(entries[i].Runtime) < runtimeRank(entries[j].Runtime)
	})
}

// Language returns the '+'-joined runtime list for uses and runs.
func Language(uses, runs []string) string {
	return ToolchainLanguage(BaseToolchain(uses, runs))
}

// ToolchainLanguage returns the '+'-joined runtime names from toolchain entries.
func ToolchainLanguage(entries []ToolchainEntry) string {
	names := make([]string, len(entries))
	for i, e := range entries {
		names[i] = e.Runtime
	}
	return strings.Join(names, "+")
}

func normalizeVersion(v any) string {
	if v == nil {
		return ""
	}
	text := strings.TrimPrefix(strings.TrimSpace(fmt.Sprint(v)), "v")
	if versionRE.MatchString(text) {
		return text
	}
	return ""
}

func runGit(repoPath string, args ...string) (string, error) {
	cmdArgs := append([]string{"-C", repoPath}, args...)
	out, err := exec.Command("git", cmdArgs...).Output()
	if err != nil {
		return "", err
	}
	return string(out), nil
}

func readRepoFile(repoPath, ref, relPath string) (string, bool) {
	if repoPath == "" || relPath == "" || strings.HasPrefix(relPath, "/") || strings.Contains(relPath, "${{") {
		return "", false
	}
	for _, part := range strings.Split(filepath.ToSlash(relPath), "/") {
		if part == "" || part == "." || part == ".." {
			return "", false
		}
	}
	out, err := runGit(repoPath, "show", fmt.Sprintf("%s:%s", ref, relPath))
	if err != nil {
		return "", false
	}
	return out, true
}

func applySetupVersionEvidence(entries *[]ToolchainEntry, steps []any, repoPath, ref string) {
	for _, raw := range steps {
		step, ok := raw.(map[string]any)
		if !ok || step["uses"] == nil {
			continue
		}
		uses := strings.ToLower(fmt.Sprint(step["uses"]))
		withCfg, ok := step["with"].(map[string]any)
		if !ok {
			continue
		}
		applyNodeSetup(entries, uses, withCfg, repoPath, ref)
		applyGoSetup(entries, uses, withCfg, repoPath, ref)
		applyPythonSetup(entries, uses, withCfg)
	}
}

func applyNodeSetup(entries *[]ToolchainEntry, uses string, withCfg map[string]any, repoPath, ref string) {
	if !strings.Contains(uses, "setup-node") {
		return
	}
	if v := normalizeVersion(withCfg["node-version"]); v != "" {
		addRuntime(entries, "node", "node-version "+v, v)
	}
	if vf := withCfg["node-version-file"]; vf != nil {
		vfStr := fmt.Sprint(vf)
		raw, _ := readRepoFile(repoPath, ref, vfStr)
		fv := normalizeVersion(raw)
		ev := "node-version-file " + vfStr
		if fv != "" {
			ev += " (" + fv + ")"
		}
		addRuntime(entries, "node", ev, fv)
	}
}

func applyGoSetup(entries *[]ToolchainEntry, uses string, withCfg map[string]any, repoPath, ref string) {
	if !strings.Contains(uses, "setup-go") {
		return
	}
	vf := withCfg["go-version-file"]
	if vf == nil {
		return
	}
	vfStr := fmt.Sprint(vf)
	raw, _ := readRepoFile(repoPath, ref, vfStr)
	m := goModVersionRE.FindStringSubmatch(raw)
	ev := "go-version-file " + vfStr
	ver := ""
	if len(m) > 1 {
		ver = m[1]
		ev += " (" + ver + ")"
	}
	addRuntime(entries, "go", ev, ver)
}

func applyPythonSetup(entries *[]ToolchainEntry, uses string, withCfg map[string]any) {
	if !strings.Contains(uses, "setup-python") {
		return
	}
	if v := normalizeVersion(withCfg["python-version"]); v != "" {
		addRuntime(entries, "python", "python-version "+v, v)
	}
}

func packageJSONForStep(repoPath, ref string, step map[string]any) (string, map[string]any) {
	wd := ""
	if step["working-directory"] != nil {
		wd = strings.Trim(fmt.Sprint(step["working-directory"]), "/")
	}
	if strings.Contains(wd, "${{") {
		return "", nil
	}
	pkgPath := "package.json"
	if wd != "" {
		pkgPath = wd + "/package.json"
	}
	raw, ok := readRepoFile(repoPath, ref, pkgPath)
	if !ok {
		return "", nil
	}
	var pkg map[string]any
	if err := json.Unmarshal([]byte(raw), &pkg); err != nil {
		return pkgPath, nil
	}
	return pkgPath, pkg
}

func packageViteMajor(pkg map[string]any) int {
	for _, key := range []string{"dependencies", "devDependencies"} {
		deps, ok := pkg[key].(map[string]any)
		if !ok || deps["vite"] == nil {
			continue
		}
		m := viteMajorRE.FindStringSubmatch(fmt.Sprint(deps["vite"]))
		if len(m) > 1 {
			n, _ := strconv.Atoi(m[1])
			return n
		}
	}
	return 0
}

func applyBunPackageEvidence(entries *[]ToolchainEntry, steps []any, repoPath, ref string) {
	for _, raw := range steps {
		step, ok := raw.(map[string]any)
		if !ok || step["run"] == nil {
			continue
		}
		runText := fmt.Sprint(step["run"])
		if !bunRunCmdRE.MatchString(runText) {
			continue
		}
		pkgPath, pkg := packageJSONForStep(repoPath, ref, step)
		if pkg == nil {
			continue
		}
		scripts, _ := pkg["scripts"].(map[string]any)
		matches := bunInvokedRE.FindAllStringSubmatch(runText, -1)
		viteEvidence := false
		for _, m := range matches {
			scriptName := m[1]
			body := ""
			if scripts != nil && scripts[scriptName] != nil {
				body = fmt.Sprint(scripts[scriptName])
			}
			if nodeTokenRE.MatchString(body) {
				addRuntime(entries, "node", fmt.Sprintf("%s script %s invokes node", pkgPath, scriptName), "")
			}
			if viteTokenRE.MatchString(body) {
				viteEvidence = true
			}
		}
		if viteEvidence {
			addRuntime(entries, "node", fmt.Sprintf("%s script invokes vite bin with a node shebang", pkgPath), "")
		}
		major := packageViteMajor(pkg)
		if major >= 6 {
			for i := range *entries {
				if (*entries)[i].Runtime == "node" {
					(*entries)[i].MinVersion = highestVersion((*entries)[i].MinVersion, "20")
					(*entries)[i].Evidence = append((*entries)[i].Evidence, fmt.Sprintf("%s uses Vite %d; runtime floor is node 20", pkgPath, major))
					break
				}
			}
		}
	}
}

// DetectToolchain inspects workflow steps and repository files for runtime versions and evidence.
func DetectToolchain(uses, runs []string, steps []any, repoPath, ref string) []ToolchainEntry {
	entries := BaseToolchain(uses, runs)
	applySetupVersionEvidence(&entries, steps, repoPath, ref)
	applyBunPackageEvidence(&entries, steps, repoPath, ref)
	sortToolchain(entries)
	for i := range entries {
		entries[i].Evidence = uniqueSorted(entries[i].Evidence)
	}
	return entries
}

func uniqueSorted(items []string) []string {
	seen := make(map[string]struct{}, len(items))
	out := make([]string, 0, len(items))
	for _, s := range items {
		if _, ok := seen[s]; !ok {
			seen[s] = struct{}{}
			out = append(out, s)
		}
	}
	sort.Strings(out)
	return out
}
