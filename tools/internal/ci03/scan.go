package ci03

import (
	"context"
	"fmt"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"

	"go.yaml.in/yaml/v3"
)

// RepoSource defines a checkout directory and git ref to scan.
type RepoSource struct {
	Checkout string
	RefInput string
}

// DefaultRepos lists the baseline GroepOnline repositories scanned for CI-03.
var DefaultRepos = map[string]RepoSource{
	"GroepOnline/.github":               {Checkout: "-github", RefInput: "origin/master"},
	"GroepOnline/ChefFactory":           {Checkout: "ChefFactory", RefInput: "origin/main"},
	"GroepOnline/Smart-load-orchestra":  {Checkout: "Smart-load-orchestra", RefInput: "origin/main"},
	"GroepOnline/chef-hub":              {Checkout: "chef-hub", RefInput: "origin/main"},
	"GroepOnline/chefbar":               {Checkout: "chefbar", RefInput: "origin/main"},
	"GroepOnline/chefgroep-auth":        {Checkout: "chefgroep-auth", RefInput: "origin/dev"},
	"GroepOnline/chefgroep-commander":   {Checkout: "chefgroep-commander", RefInput: "origin/main"},
	"GroepOnline/chefgroep-devin":       {Checkout: "chefgroep-devin", RefInput: "origin/main"},
	"GroepOnline/chefgroep-learnboard":  {Checkout: "chefgroep-learnboard", RefInput: "origin/main"},
	"GroepOnline/chefgroep-marketplace": {Checkout: "chefgroep-marketplace", RefInput: "origin/main"},
	"GroepOnline/chefgroep.nl":          {Checkout: "chefgroep-nl", RefInput: "origin/main"},
	"GroepOnline/chefgroep-os":          {Checkout: "chefgroep-os", RefInput: "origin/main"},
	"GroepOnline/chefgroep-radio":       {Checkout: "chefgroep-radio", RefInput: "origin/main"},
	"GroepOnline/chefgroep-skills":      {Checkout: "chefgroep-skills", RefInput: "origin/main"},
	"GroepOnline/chefgroep-status":      {Checkout: "chefgroep-status", RefInput: "origin/main"},
	"GroepOnline/dreaming-sdk":          {Checkout: "dreaming-sdk", RefInput: "origin/main"},
	"GroepOnline/factory-config":        {Checkout: "factory-config", RefInput: "origin/main"},
	"GroepOnline/swarm-runtime":         {Checkout: "swarm-runtime", RefInput: "origin/main"},
	"GroepOnline/tailscale-gitops":      {Checkout: "tailscale-gitops", RefInput: "origin/main"},
	"GroepOnline/spoor":                 {Checkout: "spoor", RefInput: "origin/main"},
	"GroepOnline/pi-agent-orchestrator": {Checkout: "pi-agent-orchestrator", RefInput: "origin/main"},
}

func gitOutput(repoPath string, args ...string) (string, error) {
	fullArgs := append([]string{"-C", repoPath}, args...)
	cmd := exec.CommandContext(context.Background(), "git", fullArgs...) //nolint:gosec // internal developer tool invokes controlled subprocess
	out, err := cmd.Output()
	if err != nil {
		return "", err
	}
	return string(out), nil
}

// LoadDeploymentGovernanceRepositories reads ChefFactory's repository-targets.yaml.
func LoadDeploymentGovernanceRepositories(reposRoot string) ([]string, error) {
	ref := DefaultRepos["GroepOnline/ChefFactory"].RefInput
	raw, err := gitOutput(filepath.Join(reposRoot, "ChefFactory"), "show", ref+":catalog/repository-targets.yaml")
	if err != nil {
		return nil, err
	}
	var doc map[string]any
	if err := yaml.Unmarshal([]byte(raw), &doc); err != nil {
		return nil, err
	}
	targets, ok := doc["targets"].([]any)
	if !ok {
		return nil, fmt.Errorf("ChefFactory repository-targets.yaml has no targets list")
	}
	seen := make(map[string]struct{})
	for _, rawTarget := range targets {
		target, ok := rawTarget.(map[string]any)
		if !ok {
			continue
		}
		repo := ""
		if target["repository"] != nil {
			repo = fmt.Sprint(target["repository"])
		}
		if !canonicalRepoRe.MatchString(repo) {
			return nil, fmt.Errorf("deployment governance target has non-canonical repository %q", repo)
		}
		seen[repo] = struct{}{}
	}
	if len(seen) == 0 {
		return nil, fmt.Errorf("ChefFactory repository-targets.yaml has no repositories")
	}
	repos := make([]string, 0, len(seen))
	for r := range seen {
		repos = append(repos, r)
	}
	slices.Sort(repos)
	return repos, nil
}

// ScanInputs returns the merged repo map, optional governance error, and required repos.
func ScanInputs(reposRoot string) (map[string]RepoSource, map[string]any, []string) {
	inputs := make(map[string]RepoSource, len(DefaultRepos))
	maps.Copy(inputs, DefaultRepos)
	required, err := LoadDeploymentGovernanceRepositories(reposRoot)
	var covErr map[string]any
	if err != nil {
		required = []string{}
		covErr = map[string]any{
			"repo":  "GroepOnline/ChefFactory",
			"error": fmt.Sprintf("deployment governance coverage unreadable: %v", err),
		}
	}
	for _, repo := range required {
		if _, exists := inputs[repo]; !exists {
			parts := strings.SplitN(repo, "/", 2)
			inputs[repo] = RepoSource{Checkout: parts[1], RefInput: "origin/main"}
		}
	}
	return inputs, covErr, required
}

func jobStepFields(steps []any) ([]string, []string) {
	uses := make([]string, 0)
	runs := make([]string, 0)
	for _, raw := range steps {
		step, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		if step["uses"] != nil && fmt.Sprint(step["uses"]) != "" {
			uses = append(uses, fmt.Sprint(step["uses"]))
		}
		if step["run"] != nil && fmt.Sprint(step["run"]) != "" {
			runs = append(runs, fmt.Sprint(step["run"]))
		}
	}
	return uses, runs
}

func parseNeeds(raw any) []string {
	switch v := raw.(type) {
	case string:
		return []string{v}
	case []any:
		out := make([]string, 0, len(v))
		for _, item := range v {
			out = append(out, fmt.Sprint(item))
		}
		slices.Sort(out)
		return out
	default:
		return []string{}
	}
}

var armRunnerRe = regexp.MustCompile(`(?i)(?:^|[^a-z0-9])(arm64|aarch64|arm(?:v[0-9]+)?)(?:$|[^a-z0-9])`)

func extractSecretNames(allStrings []string) ([]string, []string) {
	secretSet := make(map[string]struct{})
	for _, text := range allStrings {
		for _, m := range secretRe.FindAllStringSubmatch(text, -1) {
			secretSet[m[1]] = struct{}{}
		}
	}
	secrets := sortedKeys(secretSet)
	classSet := make(map[string]struct{})
	for _, s := range secrets {
		classSet[SecretClass(s)] = struct{}{}
	}
	return secrets, sortedKeys(classSet)
}

func resolveJobTimeout(raw any) int {
	if n, ok := asStrictInt(raw); ok && n > 0 {
		return n
	}
	return 30
}

func buildOrchestratorMapping(lang, size, arch string, artifact, cache bool, timeoutInt int) map[string]any {
	artifactMode := "logs-only"
	if artifact {
		artifactMode = "artifact-contract-required"
	}
	cacheMode := "no-cache"
	if cache {
		cacheMode = "namespaced-cachestore-required"
	}
	return map[string]any{
		"pool_id":       "pool-ci-ephemeral-" + arch,
		"profile_id":    fmt.Sprintf("profile-ci-%s-%s-%s", lang, size, arch),
		"handoff_mode":  "jit_ephemeral",
		"isolation":     "jit_ephemeral",
		"artifact_mode": artifactMode,
		"cache_mode":    cacheMode,
		"budget":        map[string]any{"rate_card_id": "rate-ci-seconds", "estimated_units": timeoutInt * 60},
	}
}

// BuildWorkloadRow constructs a catalog workload row from a parsed workflow job.
func BuildWorkloadRow(repo, ref, commitSHA, treeSHA, path, workflowName, jobID string, job map[string]any, repoPath string, workflowPerms any) map[string]any {
	if job == nil {
		return nil
	}
	steps, _ := job["steps"].([]any)
	uses, runs := jobStepFields(steps)

	var allStrings []string
	walkStrings(job, &allStrings)
	secrets, secretClasses := extractSecretNames(allStrings)

	runsOn := compactValue(job["runs-on"])
	jobName := jobID
	if job["name"] != nil && fmt.Sprint(job["name"]) != "" {
		jobName = fmt.Sprint(job["name"])
	}
	servicesMap, _ := job["services"].(map[string]any)
	container := job["container"] != nil && fmt.Sprint(job["container"]) != ""
	artifact := anyContains(uses, "upload-artifact", "download-artifact")
	cache := anyContains(uses, "actions/cache", "setup-node", "setup-go", "setup-python")

	toolchain := DetectToolchain(uses, runs, steps, repoPath, ref)
	lang := ToolchainLanguage(toolchain)
	arch := "x64"
	if armRunnerRe.MatchString(runsOn) {
		arch = "arm64"
	}
	size := resourceSize(runsOn, workflowName, jobName)
	// GitHub Actions replaces workflow-level permissions with a job's own
	// permissions block; unioning them would invent write scopes the job lacks.
	effectivePerms := workflowPerms
	if jobPerms, ok := job["permissions"]; ok {
		effectivePerms = jobPerms
	}
	writePerms := WritePermissionScopes(effectivePerms)
	hostCaps := HostCapabilityHits(uses, runs)

	fit, gapStr := Classify(ClassifyInput{
		Repo: repo, WorkflowName: workflowName, JobID: jobID, JobName: jobName,
		RunsOn: runsOn, Secrets: secrets, HasServices: len(servicesMap) > 0, Container: container,
		EvidenceText: strings.Join(allStrings, " "), WritePermissions: writePerms, HostCapabilities: hostCaps,
		Artifact: artifact, Cache: cache,
	})
	var gap any
	if gapStr != "" {
		gap = gapStr
	}

	timeoutInt := resolveJobTimeout(job["timeout-minutes"])
	return map[string]any{
		"repo":                 repo,
		"source_ref_input":     ref,
		"source_commit_sha":    commitSHA,
		"source_tree_sha":      treeSHA,
		"workflow_path":        path,
		"workflow_name":        workflowName,
		"job_id":               jobID,
		"job_name":             jobName,
		"runs_on":              runsOn,
		"needs":                parseNeeds(job["needs"]),
		"language":             lang,
		"toolchain":            toolchain,
		"arch":                 arch,
		"timeout_minutes":      timeoutInt,
		"artifact":             artifact,
		"cache":                cache,
		"services":             sortedMapKeys(servicesMap),
		"container":            container,
		"write_permissions":    writePerms,
		"host_capabilities":    hostCaps,
		"secret_classes":       secretClasses,
		"secret_ref_names":     secrets,
		"uses":                 uses,
		"fit":                  fit,
		"gap":                  gap,
		"orchestrator_mapping": buildOrchestratorMapping(lang, size, arch, artifact, cache, timeoutInt),
	}
}

func anyContains(items []string, needles ...string) bool {
	for _, item := range items {
		for _, needle := range needles {
			if strings.Contains(item, needle) {
				return true
			}
		}
	}
	return false
}

func sortedKeys(set map[string]struct{}) []string {
	out := make([]string, 0, len(set))
	for k := range set {
		out = append(out, k)
	}
	slices.Sort(out)
	return out
}

func sortedMapKeys(m map[string]any) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	slices.Sort(out)
	return out
}

// Scan scans all configured repositories under reposRoot.
func Scan(reposRoot string) ([]map[string]any, []map[string]any, map[string]any, []string) {
	rows := make([]map[string]any, 0)
	errs := make([]map[string]any, 0)
	sourceRepos := make(map[string]any)
	inputs, covErr, required := ScanInputs(reposRoot)
	if covErr != nil {
		errs = append(errs, covErr)
	}
	repoNames := make([]string, 0, len(inputs))
	for repo := range inputs {
		repoNames = append(repoNames, repo)
	}
	slices.Sort(repoNames)

	for _, repo := range repoNames {
		src := inputs[repo]
		repoRows, repoErrs, meta := scanOneRepo(reposRoot, repo, src)
		rows = append(rows, repoRows...)
		errs = append(errs, repoErrs...)
		if meta != nil {
			sourceRepos[repo] = meta
		}
	}
	return rows, errs, sourceRepos, required
}

func scanOneRepo(reposRoot, repo string, src RepoSource) ([]map[string]any, []map[string]any, map[string]any) {
	repoPath := filepath.Join(reposRoot, src.Checkout)
	if _, err := os.Stat(repoPath); err != nil {
		return nil, []map[string]any{{"repo": repo, "checkout": src.Checkout, "ref_input": src.RefInput, "error": "checkout missing"}}, nil
	}
	remoteURL, err := gitOutput(repoPath, "config", "--get", "remote.origin.url")
	if err != nil {
		return nil, []map[string]any{{"repo": repo, "checkout": src.Checkout, "ref_input": src.RefInput, "error": fmt.Sprintf("remote origin unreadable: %v", err)}}, nil
	}
	remoteURL = strings.TrimSpace(remoteURL)
	if actual := CanonicalRepoFromRemote(remoteURL); actual != repo {
		if actual == "" {
			actual = remoteURL
		}
		return nil, []map[string]any{{"repo": repo, "checkout": src.Checkout, "ref_input": src.RefInput, "error": fmt.Sprintf("checkout remote is %q", actual)}}, nil
	}
	commitSHA, err := gitOutput(repoPath, "rev-parse", src.RefInput)
	if err != nil {
		return nil, []map[string]any{{"repo": repo, "checkout": src.Checkout, "ref_input": src.RefInput, "error": err.Error()}}, nil
	}
	treeSHA, err := gitOutput(repoPath, "rev-parse", src.RefInput+"^{tree}")
	if err != nil {
		return nil, []map[string]any{{"repo": repo, "checkout": src.Checkout, "ref_input": src.RefInput, "error": err.Error()}}, nil
	}
	lsOut, err := gitOutput(repoPath, "ls-tree", "-r", "--name-only", src.RefInput, ".github/workflows")
	if err != nil {
		return nil, []map[string]any{{"repo": repo, "checkout": src.Checkout, "ref_input": src.RefInput, "error": err.Error()}}, nil
	}
	commitSHA = strings.TrimSpace(commitSHA)
	treeSHA = strings.TrimSpace(treeSHA)
	meta := map[string]any{"checkout": src.Checkout, "ref_input": src.RefInput, "commit_sha": commitSHA, "tree_sha": treeSHA}

	var rows, errs []map[string]any
	for wfPath := range strings.SplitSeq(strings.TrimSpace(lsOut), "\n") {
		if !strings.HasSuffix(wfPath, ".yml") && !strings.HasSuffix(wfPath, ".yaml") {
			continue
		}
		wfRows, wfErr := scanWorkflow(repoPath, repo, src, commitSHA, treeSHA, wfPath)
		if wfErr != nil {
			errs = append(errs, wfErr)
			continue
		}
		rows = append(rows, wfRows...)
	}
	return rows, errs, meta
}

func scanWorkflow(repoPath, repo string, src RepoSource, commitSHA, treeSHA, wfPath string) ([]map[string]any, map[string]any) {
	raw, err := gitOutput(repoPath, "show", src.RefInput+":"+wfPath)
	if err != nil {
		return nil, map[string]any{"repo": repo, "checkout": src.Checkout, "ref_input": src.RefInput, "path": wfPath, "error": err.Error()}
	}
	var doc map[string]any
	if err := yaml.Unmarshal([]byte(raw), &doc); err != nil {
		return nil, map[string]any{"repo": repo, "checkout": src.Checkout, "ref_input": src.RefInput, "path": wfPath, "error": err.Error()}
	}
	jobs, ok := doc["jobs"].(map[string]any)
	if !ok {
		return nil, nil
	}
	wfName := strings.TrimSuffix(filepath.Base(wfPath), filepath.Ext(wfPath))
	if doc["name"] != nil && fmt.Sprint(doc["name"]) != "" {
		wfName = fmt.Sprint(doc["name"])
	}
	jobIDs := sortedMapKeys(jobs)
	var rows []map[string]any
	for _, jobID := range jobIDs {
		jobMap, ok := jobs[jobID].(map[string]any)
		if !ok {
			continue
		}
		if entry := BuildWorkloadRow(repo, src.RefInput, commitSHA, treeSHA, wfPath, wfName, jobID, jobMap, repoPath, doc["permissions"]); entry != nil {
			rows = append(rows, entry)
		}
	}
	return rows, nil
}
