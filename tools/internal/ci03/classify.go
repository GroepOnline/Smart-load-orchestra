// Package ci03 implements CI-03 workload scanning, catalog validation,
// shadow cohort coverage/canary checks, and deterministic fixture generation.
package ci03

import (
	"encoding/json"
	"fmt"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
)

var (
	secretRe            = regexp.MustCompile(`\$\{\{\s*secrets\.([A-Za-z0-9_]+)`)
	controlMutationRe   = regexp.MustCompile(`(?i)\b(deploy|deployment|release|publish|publication|rollout|reconcile|sync|apply|purge|configure|backup|automerge|notify|label|report|ledger|deliver|record|propose|diagnose|repair|dora|promote|delete|cleanup)\b`)
	migrationRe         = regexp.MustCompile(`(?i)\b(migrate|migration)\b`)
	localDataPlaneRe    = regexp.MustCompile(`(?i)\b(127\.0\.0\.1|localhost)\b`)
	ephemeralBoundaryRe = regexp.MustCompile(`(?i)\b(rootless|disposable|ephemeral|fixture|test)\b`)
	verifyRe            = regexp.MustCompile(`(?i)\b(ci|test|lint|validate|verify|scan|codeql|coverage|smoke|contract|quality|compat|proof|check)\b`)
	githubExpressionRe  = regexp.MustCompile(`(?s)\$\{\{.*?\}\}`)
	canonicalRepoRe     = regexp.MustCompile(`^GroepOnline/[^/\s]+$`)
	hostCapabilityRe    = regexp.MustCompile(`(?i)\b(docker|podman|buildah|sudo|cosign|sigstore)\b`)
	goCmdRe             = regexp.MustCompile(`\bgo (test|build|vet|run)\b`)
	nodeCmdRe           = regexp.MustCompile(`\b(npm|pnpm|node)\b`)
	bunCmdRe            = regexp.MustCompile(`\bbun\b`)
	pythonCmdRe         = regexp.MustCompile(`\bpython(3)?\b`)
	versionRe           = regexp.MustCompile(`^[0-9]+(\.[0-9]+){0,2}$`)
	goVersionFileRe     = regexp.MustCompile(`(?m)^go\s+([0-9]+(?:\.[0-9]+){0,2})`)
	bunRunRe            = regexp.MustCompile(`\bbun\s+run\s+`)
	bunRunScriptRe      = regexp.MustCompile(`\bbun\s+run\s+([A-Za-z0-9:_-]+)`)
	viteWordRe          = regexp.MustCompile(`\bvite\b`)
	viteMajorRe         = regexp.MustCompile(`([0-9]+)(?:\.|$)`)
)

var runtimeOrder = map[string]int{
	"go":     0,
	"node":   1,
	"bun":    2,
	"python": 3,
	"rust":   4,
	"ops":    5,
}

// ToolchainEntry describes one detected language runtime and its scan evidence.
type ToolchainEntry struct {
	Runtime    string   `json:"runtime"`
	Evidence   []string `json:"evidence"`
	MinVersion string   `json:"min_version,omitempty"`
}

// CanonicalRepoFromRemote extracts owner/repo from a GitHub remote URL.
func CanonicalRepoFromRemote(url string) string {
	trimmed := strings.TrimSuffix(strings.TrimSpace(url), ".git")
	if strings.HasPrefix(trimmed, "git@github.com:") {
		return strings.SplitN(trimmed, ":", 2)[1]
	}
	const marker = "github.com/"
	if _, after, ok := strings.Cut(trimmed, marker); ok {
		return after
	}
	return ""
}

func compactValue(value any) string {
	switch v := value.(type) {
	case nil:
		return ""
	case []any:
		parts := make([]string, len(v))
		for i, item := range v {
			parts[i] = fmt.Sprint(item)
		}
		return strings.Join(parts, ",")
	case []string:
		return strings.Join(v, ",")
	case map[string]any:
		raw, err := json.Marshal(v)
		if err != nil {
			return ""
		}
		return string(raw)
	default:
		return fmt.Sprint(v)
	}
}

func walkStrings(value any, out *[]string) {
	switch v := value.(type) {
	case string:
		*out = append(*out, v)
	case map[string]any:
		for k, item := range v {
			*out = append(*out, k)
			walkStrings(item, out)
		}
	case []any:
		for _, item := range v {
			walkStrings(item, out)
		}
	}
}

func versionKey(value string) [3]int {
	var out [3]int
	parts := strings.Split(value, ".")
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
	for i := range 3 {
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
			if !slices.Contains((*entries)[i].Evidence, evidence) {
				(*entries)[i].Evidence = append((*entries)[i].Evidence, evidence)
			}
			if minVersion != "" {
				(*entries)[i].MinVersion = highestVersion((*entries)[i].MinVersion, minVersion)
			}
			return &(*entries)[i]
		}
	}
	entry := ToolchainEntry{Runtime: name, Evidence: []string{evidence}, MinVersion: minVersion}
	*entries = append(*entries, entry)
	return &(*entries)[len(*entries)-1]
}

// BaseToolchain detects language runtimes from workflow step uses and run commands.
func BaseToolchain(uses, runs []string) []ToolchainEntry {
	all := make([]string, 0, len(uses)+len(runs))
	all = append(all, uses...)
	all = append(all, runs...)
	text := strings.ToLower(strings.Join(all, " "))
	var entries []ToolchainEntry

	if strings.Contains(text, "setup-go") {
		addRuntime(&entries, "go", "workflow uses actions/setup-go", "")
	} else if goCmdRe.MatchString(text) {
		addRuntime(&entries, "go", "workflow run uses go", "")
	}
	if strings.Contains(text, "setup-node") {
		addRuntime(&entries, "node", "workflow uses actions/setup-node", "")
	} else if nodeCmdRe.MatchString(text) {
		addRuntime(&entries, "node", "workflow run uses node/npm/pnpm", "")
	}
	if strings.Contains(text, "setup-bun") {
		addRuntime(&entries, "bun", "workflow uses oven-sh/setup-bun", "")
	} else if bunCmdRe.MatchString(text) {
		addRuntime(&entries, "bun", "workflow run uses bun", "")
	}
	if strings.Contains(text, "setup-python") {
		addRuntime(&entries, "python", "workflow uses actions/setup-python", "")
	} else if pythonCmdRe.MatchString(text) {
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
	slices.SortFunc(entries, func(a, b ToolchainEntry) int {
		return runtimeOrder[a.Runtime] - runtimeOrder[b.Runtime]
	})
}

// Language returns the "+"-joined runtime string from BaseToolchain.
func Language(uses, runs []string) string {
	return ToolchainLanguage(BaseToolchain(uses, runs))
}

// ToolchainLanguage returns the "+"-joined runtime names.
func ToolchainLanguage(toolchain []ToolchainEntry) string {
	names := make([]string, len(toolchain))
	for i, e := range toolchain {
		names[i] = e.Runtime
	}
	return strings.Join(names, "+")
}

func normalizeVersion(value any) string {
	if value == nil {
		return ""
	}
	text := strings.TrimLeft(strings.TrimSpace(fmt.Sprint(value)), "v")
	if versionRe.MatchString(text) {
		return text
	}
	return ""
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
	out, err := gitOutput(repoPath, "show", ref+":"+relPath)
	if err != nil {
		return "", false
	}
	return out, true
}

func applySetupVersionEvidence(entries *[]ToolchainEntry, steps []any, repoPath, ref string) {
	for _, rawStep := range steps {
		step, ok := rawStep.(map[string]any)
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
		if strings.Contains(uses, "setup-python") {
			if v := normalizeVersion(withCfg["python-version"]); v != "" {
				addRuntime(entries, "python", "python-version "+v, v)
			}
		}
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
	if vf := withCfg["go-version-file"]; vf != nil {
		vfStr := fmt.Sprint(vf)
		raw, _ := readRepoFile(repoPath, ref, vfStr)
		m := goVersionFileRe.FindStringSubmatch(raw)
		ev := "go-version-file " + vfStr
		v := ""
		if len(m) == 2 {
			v = m[1]
			ev += " (" + v + ")"
		}
		addRuntime(entries, "go", ev, v)
	}
}

func packageJSONForStep(repoPath, ref string, step map[string]any) (string, map[string]any) {
	wd := strings.Trim(fmt.Sprint(step["working-directory"]), "/")
	if step["working-directory"] == nil {
		wd = ""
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
		if m := viteMajorRe.FindStringSubmatch(fmt.Sprint(deps["vite"])); len(m) == 2 {
			n, _ := strconv.Atoi(m[1])
			return n
		}
	}
	return 0
}

func isTokenChar(b byte) bool {
	return (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z') || (b >= '0' && b <= '9') || b == '_' || b == '-'
}

func containsStandaloneNode(body string) bool {
	const needle = "node"
	for idx := 0; idx < len(body); {
		pos := strings.Index(body[idx:], needle)
		if pos < 0 {
			return false
		}
		start := idx + pos
		end := start + len(needle)
		leftOK := start == 0 || !isTokenChar(body[start-1])
		rightOK := end == len(body) || !isTokenChar(body[end])
		if leftOK && rightOK {
			return true
		}
		idx = start + 1
	}
	return false
}

func applyBunPackageEvidence(entries *[]ToolchainEntry, steps []any, repoPath, ref string) {
	for _, rawStep := range steps {
		step, ok := rawStep.(map[string]any)
		if !ok || step["run"] == nil {
			continue
		}
		run := fmt.Sprint(step["run"])
		if !bunRunRe.MatchString(run) {
			continue
		}
		pkgPath, pkg := packageJSONForStep(repoPath, ref, step)
		if pkg == nil {
			continue
		}
		scripts, _ := pkg["scripts"].(map[string]any)
		viteEvidence := false
		for _, m := range bunRunScriptRe.FindAllStringSubmatch(run, -1) {
			script := m[1]
			body := ""
			if scripts != nil && scripts[script] != nil {
				body = fmt.Sprint(scripts[script])
			}
			if containsStandaloneNode(body) {
				addRuntime(entries, "node", fmt.Sprintf("%s script %s invokes node", pkgPath, script), "")
			}
			if viteWordRe.MatchString(body) {
				viteEvidence = true
			}
		}
		if viteEvidence {
			addRuntime(entries, "node", fmt.Sprintf("%s script invokes vite bin with a node shebang", pkgPath), "")
		}
		if major := packageViteMajor(pkg); major >= 6 {
			for i := range *entries {
				if (*entries)[i].Runtime == "node" {
					(*entries)[i].MinVersion = highestVersion((*entries)[i].MinVersion, "20")
					(*entries)[i].Evidence = append((*entries)[i].Evidence, fmt.Sprintf("%s uses Vite %d; runtime floor is node 20", pkgPath, major))
				}
			}
		}
	}
}

// DetectToolchain detects runtimes, version floors, and Bun/Node/Vite evidence.
func DetectToolchain(uses, runs []string, steps []any, repoPath, ref string) []ToolchainEntry {
	entries := BaseToolchain(uses, runs)
	applySetupVersionEvidence(&entries, steps, repoPath, ref)
	applyBunPackageEvidence(&entries, steps, repoPath, ref)
	sortToolchain(entries)
	for i := range entries {
		slices.Sort(entries[i].Evidence)
		entries[i].Evidence = slices.Compact(entries[i].Evidence)
	}
	return entries
}
