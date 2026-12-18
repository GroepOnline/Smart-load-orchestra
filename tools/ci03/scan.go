package ci03

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"go.yaml.in/yaml/v3"
)

// RepoSource describes a local checkout and ref for a canonical repository.
type RepoSource struct {
	Checkout string `json:"checkout"`
	RefInput string `json:"ref_input"`
}

// SourceRepoMeta records resolved git SHAs for a scanned repository.
type SourceRepoMeta struct {
	Checkout  string `json:"checkout"`
	RefInput  string `json:"ref_input"`
	CommitSHA string `json:"commit_sha"`
	TreeSHA   string `json:"tree_sha"`
}

// ScanError records a fail-closed scan error.
type ScanError struct {
	Repo     string `json:"repo"`
	Checkout string `json:"checkout,omitempty"`
	RefInput string `json:"ref_input,omitempty"`
	Path     string `json:"path,omitempty"`
	Error    string `json:"error"`
}

// Repos is the baseline map of canonical GroepOnline repositories.
var Repos = map[string]RepoSource{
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

// CanonicalRepoFromRemote extracts GroepOnline/<repo> from a GitHub remote URL.
func CanonicalRepoFromRemote(url string) string {
	trimmed := strings.TrimSuffix(strings.TrimSpace(url), ".git")
	if strings.HasPrefix(trimmed, "git@github.com:") {
		return strings.SplitN(trimmed, ":", 2)[1]
	}
	const marker = "github.com/"
	if idx := strings.Index(trimmed, marker); idx >= 0 {
		return trimmed[idx+len(marker):]
	}
	return ""
}

// LoadDeploymentGovernanceRepositories reads ChefFactory's repository-targets.yaml.
func LoadDeploymentGovernanceRepositories(reposRoot string) ([]string, error) {
	ref := Repos["GroepOnline/ChefFactory"].RefInput
	raw, err := runGit(filepath.Join(reposRoot, "ChefFactory"), "show", ref+":catalog/repository-targets.yaml")
	if err != nil {
		return nil, err
	}
	var data map[string]any
	if err := yaml.Unmarshal([]byte(raw), &data); err != nil {
		return nil, err
	}
	targets, ok := data["targets"].([]any)
	if !ok {
		return nil, fmt.Errorf("ChefFactory repository-targets.yaml has no targets list")
	}
	repoSet := make(map[string]struct{})
	for _, item := range targets {
		t, ok := item.(map[string]any)
		if !ok {
			continue
		}
		repo := toString(t["repository"])
		if !canonicalRepoRE.MatchString(repo) {
			return nil, fmt.Errorf("deployment governance target has non-canonical repository %q", repo)
		}
		repoSet[repo] = struct{}{}
	}
	if len(repoSet) == 0 {
		return nil, fmt.Errorf("ChefFactory repository-targets.yaml has no repositories")
	}
	out := make([]string, 0, len(repoSet))
	for r := range repoSet {
		out = append(out, r)
	}
	sort.Strings(out)
	return out, nil
}

// ScanInputs returns the merged scan repository inputs, optional governance error, and required repos.
func ScanInputs(reposRoot string) (map[string]RepoSource, *ScanError, []string) {
	inputs := make(map[string]RepoSource, len(Repos))
	for k, v := range Repos {
		inputs[k] = v
	}
	required, err := LoadDeploymentGovernanceRepositories(reposRoot)
	var scanErr *ScanError
	if err != nil {
		required = []string{}
		scanErr = &ScanError{
			Repo:  "GroepOnline/ChefFactory",
			Error: fmt.Sprintf("deployment governance coverage unreadable: %v", err),
		}
	}
	for _, repo := range required {
		if _, exists := inputs[repo]; !exists {
			parts := strings.SplitN(repo, "/", 2)
			inputs[repo] = RepoSource{Checkout: parts[1], RefInput: "origin/main"}
		}
	}
	return inputs, scanErr, required
}

// Scan traverses all configured repositories under reposRoot and builds workload rows.
func Scan(reposRoot string) ([]map[string]any, []ScanError, map[string]SourceRepoMeta, []string) {
	var rows []map[string]any
	var errs []ScanError
	sourceRepos := make(map[string]SourceRepoMeta)
	inputs, coverageErr, required := ScanInputs(reposRoot)
	if coverageErr != nil {
		errs = append(errs, *coverageErr)
	}
	repoNames := make([]string, 0, len(inputs))
	for r := range inputs {
		repoNames = append(repoNames, r)
	}
	sort.Strings(repoNames)

	for _, repo := range repoNames {
		rRows, rErrs, meta, ok := scanSingleRepo(reposRoot, repo, inputs[repo])
		if ok {
			sourceRepos[repo] = meta
		}
		rows = append(rows, rRows...)
		errs = append(errs, rErrs...)
	}
	return rows, errs, sourceRepos, required
}

func scanSingleRepo(reposRoot, repo string, src RepoSource) ([]map[string]any, []ScanError, SourceRepoMeta, bool) {
	repoPath := filepath.Join(reposRoot, src.Checkout)
	if _, err := os.Stat(repoPath); err != nil {
		return nil, []ScanError{{Repo: repo, Checkout: src.Checkout, RefInput: src.RefInput, Error: "checkout missing"}}, SourceRepoMeta{}, false
	}
	remoteURL, err := runGit(repoPath, "config", "--get", "remote.origin.url")
	if err != nil {
		return nil, []ScanError{{Repo: repo, Checkout: src.Checkout, RefInput: src.RefInput, Error: fmt.Sprintf("remote origin unreadable: %v", err)}}, SourceRepoMeta{}, false
	}
	actualRepo := CanonicalRepoFromRemote(remoteURL)
	if actualRepo != repo {
		found := actualRepo
		if found == "" {
			found = strings.TrimSpace(remoteURL)
		}
		return nil, []ScanError{{Repo: repo, Checkout: src.Checkout, RefInput: src.RefInput, Error: fmt.Sprintf("checkout remote is %q", found)}}, SourceRepoMeta{}, false
	}
	commitSHA, err := runGit(repoPath, "rev-parse", src.RefInput)
	if err != nil {
		return nil, []ScanError{{Repo: repo, Checkout: src.Checkout, RefInput: src.RefInput, Error: err.Error()}}, SourceRepoMeta{}, false
	}
	treeSHA, err := runGit(repoPath, "rev-parse", src.RefInput+"^{tree}")
	if err != nil {
		return nil, []ScanError{{Repo: repo, Checkout: src.Checkout, RefInput: src.RefInput, Error: err.Error()}}, SourceRepoMeta{}, false
	}
	pathsRaw, err := runGit(repoPath, "ls-tree", "-r", "--name-only", src.RefInput, ".github/workflows")
	if err != nil {
		return nil, []ScanError{{Repo: repo, Checkout: src.Checkout, RefInput: src.RefInput, Error: err.Error()}}, SourceRepoMeta{}, false
	}
	meta := SourceRepoMeta{
		Checkout: src.Checkout, RefInput: src.RefInput,
		CommitSHA: strings.TrimSpace(commitSHA), TreeSHA: strings.TrimSpace(treeSHA),
	}
	rows, errs := scanWorkflows(repoPath, repo, meta, strings.Split(strings.TrimSpace(pathsRaw), "\n"))
	return rows, errs, meta, true
}

func scanWorkflows(repoPath, repo string, meta SourceRepoMeta, paths []string) ([]map[string]any, []ScanError) {
	var rows []map[string]any
	var errs []ScanError
	for _, wfPath := range paths {
		if !strings.HasSuffix(wfPath, ".yml") && !strings.HasSuffix(wfPath, ".yaml") {
			continue
		}
		raw, err := runGit(repoPath, "show", meta.RefInput+":"+wfPath)
		if err != nil {
			errs = append(errs, ScanError{Repo: repo, Checkout: meta.Checkout, RefInput: meta.RefInput, Path: wfPath, Error: err.Error()})
			continue
		}
		var data map[string]any
		if err := yaml.Unmarshal([]byte(raw), &data); err != nil {
			errs = append(errs, ScanError{Repo: repo, Checkout: meta.Checkout, RefInput: meta.RefInput, Path: wfPath, Error: err.Error()})
			continue
		}
		jobs, ok := data["jobs"].(map[string]any)
		if !ok {
			continue
		}
		wfName := strings.TrimSuffix(filepath.Base(wfPath), filepath.Ext(wfPath))
		if data["name"] != nil && toString(data["name"]) != "" {
			wfName = toString(data["name"])
		}
		jobIDs := make([]string, 0, len(jobs))
		for id := range jobs {
			jobIDs = append(jobIDs, id)
		}
		sort.Strings(jobIDs)
		for _, jobID := range jobIDs {
			jobMap, ok := jobs[jobID].(map[string]any)
			if !ok {
				continue
			}
			if row := BuildWorkloadRow(repo, meta.RefInput, meta.CommitSHA, meta.TreeSHA, wfPath, wfName, jobID, jobMap, repoPath, data["permissions"]); row != nil {
				rows = append(rows, row)
			}
		}
	}
	return rows, errs
}
