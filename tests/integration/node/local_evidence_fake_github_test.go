//go:build integration

package node

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	githubbridge "github.com/GroepOnline/Smart-load-orchestra/internal/github"
	"github.com/GroepOnline/Smart-load-orchestra/tests/integration/harness"
)

type fakeGitHubFile struct {
	path    string
	sha     string
	content []byte
}

type fakeGitHubCommit struct {
	treeSHA string
	parents []string
}

type fakeGitHubAPI struct {
	mu               sync.Mutex
	created          []map[string]any
	createBodies     []map[string]any
	patched          []map[string]any
	resolverCalls    []string
	defaultHeadSHA   string
	secondarySHA     string
	secondaryTreeSHA string
	refs             map[string]string
	commits          map[string]fakeGitHubCommit
	filesByCommit    map[string]fakeGitHubFile
	pullFiles        map[int][]string
	compareFiles     map[string][]string
}

func fakeGitHubCommitFileKey(commitSHA, path string) string {
	return commitSHA + "\x00" + path
}

func (f *fakeGitHubAPI) setFile(file fakeGitHubFile) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.filesByCommit[fakeGitHubCommitFileKey(f.defaultHeadSHA, file.path)] = file
}

func (f *fakeGitHubAPI) setFileAtCommit(commitSHA string, file fakeGitHubFile) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.filesByCommit[fakeGitHubCommitFileKey(commitSHA, file.path)] = file
}

func (f *fakeGitHubAPI) setPullFiles(pullNumber int, files []string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.pullFiles[pullNumber] = append([]string(nil), files...)
}

func (f *fakeGitHubAPI) setCompareFiles(beforeSHA, afterSHA string, files []string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.compareFiles[beforeSHA+"..."+afterSHA] = append([]string(nil), files...)
}

func (f *fakeGitHubAPI) setPullMerge(pullNumber int, mergeSHA, mergeTreeSHA, baseSHA, headSHA string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	ref := "refs/pull/" + strconv.Itoa(pullNumber) + "/merge"
	f.refs[ref] = mergeSHA
	f.commits[mergeSHA] = fakeGitHubCommit{treeSHA: mergeTreeSHA, parents: []string{baseSHA, headSHA}}
}

func (f *fakeGitHubAPI) setRefCommit(ref, commitSHA, treeSHA string, parents []string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.refs[ref] = commitSHA
	f.commits[commitSHA] = fakeGitHubCommit{treeSHA: treeSHA, parents: append([]string(nil), parents...)}
}

func (f *fakeGitHubAPI) setSecondaryRepository(commitSHA, treeSHA string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.secondarySHA = commitSHA
	f.secondaryTreeSHA = treeSHA
}

func (f *fakeGitHubAPI) deleteRef(ref string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.refs, ref)
}

const (
	fakePullBaseSHA      = "3333333333333333333333333333333333333333"
	fakePullMergeSHA     = "4444444444444444444444444444444444444444"
	fakePullMergeTreeSHA = "5555555555555555555555555555555555555555"
)

func configureFakePullMerge(state *fakeGitHubAPI, scenario localEvidenceScenario, headSHA string, file fakeGitHubFile) {
	state.setPullMerge(scenario.pullNumber, fakePullMergeSHA, fakePullMergeTreeSHA, fakePullBaseSHA, headSHA)
	state.setFileAtCommit(fakePullMergeSHA, file)
}

func setFakeWorkflowFile(state *fakeGitHubAPI, scenario localEvidenceScenario, file fakeGitHubFile) {
	state.setFile(file)
	if scenario.eventType == "pull_request" {
		state.setFileAtCommit(fakePullMergeSHA, file)
	}
}

func fakeGitHubFileEvidence(files []string) []map[string]any {
	out := make([]map[string]any, 0, len(files))
	for _, file := range files {
		out = append(out, map[string]any{"filename": file, "status": "modified"})
	}
	return out
}

func startFakeGitHubAPI(t *testing.T, owner, repo, refName, headSHA, treeSHA, resolverToken, checksToken string, files ...fakeGitHubFile) (*httptest.Server, *fakeGitHubAPI) {
	t.Helper()
	state := &fakeGitHubAPI{
		defaultHeadSHA: headSHA,
		refs:           map[string]string{},
		commits:        map[string]fakeGitHubCommit{},
		filesByCommit:  map[string]fakeGitHubFile{},
		pullFiles:      map[int][]string{},
		compareFiles:   map[string][]string{},
	}
	state.refs["refs/heads/"+refName] = headSHA
	state.commits[headSHA] = fakeGitHubCommit{treeSHA: treeSHA}
	for _, file := range files {
		state.filesByCommit[fakeGitHubCommitFileKey(headSHA, file.path)] = file
	}
	repoPrefix := "/repos/" + owner + "/" + repo
	secondaryPrefix := "/repos/GroepOnline/design-system"
	checksPrefix := repoPrefix + "/check-runs"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		isChecksEndpoint := strings.Contains(r.URL.Path, "/check-runs")
		wantToken := resolverToken
		if isChecksEndpoint {
			wantToken = checksToken
		}
		if r.Header.Get("Authorization") != "Bearer "+wantToken {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		state.mu.Lock()
		defer state.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodGet && (strings.HasPrefix(r.URL.Path, repoPrefix+"/git/ref/") || strings.HasPrefix(r.URL.Path, repoPrefix+"/commits/") || strings.HasPrefix(r.URL.Path, repoPrefix+"/contents/") || strings.HasPrefix(r.URL.Path, repoPrefix+"/pulls/") || strings.HasPrefix(r.URL.Path, repoPrefix+"/compare/") || r.URL.Path == secondaryPrefix || strings.HasPrefix(r.URL.Path, secondaryPrefix+"/commits/")) {
			state.resolverCalls = append(state.resolverCalls, r.URL.Path)
		}
		switch {
		case r.Method == http.MethodGet && r.URL.Path == secondaryPrefix:
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id":         localEvidenceSecondaryRepositoryID,
				"name":       "design-system",
				"full_name":  "GroepOnline/design-system",
				"visibility": "public",
				"private":    false,
			})
		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, secondaryPrefix+"/commits/"):
			sha := strings.TrimPrefix(r.URL.Path, secondaryPrefix+"/commits/")
			if state.secondarySHA == "" || sha != state.secondarySHA {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"sha":    sha,
				"commit": map[string]any{"tree": map[string]any{"sha": state.secondaryTreeSHA}},
			})
		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, repoPrefix+"/git/ref/"):
			ref := "refs/" + strings.TrimPrefix(r.URL.Path, repoPrefix+"/git/ref/")
			sha, ok := state.refs[ref]
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"ref":    ref,
				"object": map[string]any{"sha": sha, "type": "commit"},
			})
		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, repoPrefix+"/commits/") && strings.HasSuffix(r.URL.Path, "/check-runs"):
			runs := make([]map[string]any, len(state.created))
			copy(runs, state.created)
			_ = json.NewEncoder(w).Encode(map[string]any{"total_count": len(runs), "check_runs": runs})
		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, repoPrefix+"/commits/") && !strings.HasSuffix(r.URL.Path, "/check-runs"):
			sha := strings.TrimPrefix(r.URL.Path, repoPrefix+"/commits/")
			commit, ok := state.commits[sha]
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			parents := make([]map[string]any, 0, len(commit.parents))
			for _, parent := range commit.parents {
				parents = append(parents, map[string]any{"sha": parent})
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"sha":     sha,
				"commit":  map[string]any{"tree": map[string]any{"sha": commit.treeSHA}},
				"parents": parents,
			})
		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, repoPrefix+"/pulls/") && strings.HasSuffix(r.URL.Path, "/files"):
			if r.URL.Query().Get("page") != "1" {
				_ = json.NewEncoder(w).Encode([]map[string]any{})
				return
			}
			numberText := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, repoPrefix+"/pulls/"), "/files")
			pullNumber, err := strconv.Atoi(numberText)
			files, ok := state.pullFiles[pullNumber]
			if err != nil || !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			_ = json.NewEncoder(w).Encode(fakeGitHubFileEvidence(files))
		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, repoPrefix+"/compare/"):
			key := strings.TrimPrefix(r.URL.Path, repoPrefix+"/compare/")
			files, ok := state.compareFiles[key]
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"status": "ahead", "files": fakeGitHubFileEvidence(files)})
		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, repoPrefix+"/contents/"):
			filePath := strings.TrimPrefix(r.URL.Path, repoPrefix+"/contents/")
			file, ok := state.filesByCommit[fakeGitHubCommitFileKey(r.URL.Query().Get("ref"), filePath)]
			if !ok || file.sha == "" {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"type": "file", "path": file.path, "sha": file.sha, "size": len(file.content),
				"encoding": "base64", "content": base64.StdEncoding.EncodeToString(file.content),
			})
		case r.Method == http.MethodPost && r.URL.Path == checksPrefix:
			var body map[string]any
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			id := int64(len(state.created) + 1)
			run := map[string]any{"id": id, "name": body["name"], "head_sha": body["head_sha"], "external_id": body["external_id"]}
			state.created = append(state.created, run)
			state.createBodies = append(state.createBodies, body)
			_ = json.NewEncoder(w).Encode(map[string]any{"id": id})
		case r.Method == http.MethodPatch && strings.HasPrefix(r.URL.Path, checksPrefix+"/"):
			var body map[string]any
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			state.patched = append(state.patched, body)
			_ = json.NewEncoder(w).Encode(map[string]any{})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(srv.Close)
	return srv, state
}

func writeLocalEvidenceSecret(t *testing.T, name, value string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(path, []byte(value+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func startLocalEvidenceWebhook(t *testing.T, bridgeBin, controlBase, policyPath, secretPath, githubURL, resolverTokenFile, routeInventoryPath, classifierPath, operator string) string {
	t.Helper()
	logFile, err := os.Create(filepath.Join(t.TempDir(), "chef-bridge-webhook.log"))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cmd := exec.CommandContext(ctx, bridgeBin,
		"serve-webhook",
		"--policy", policyPath,
		"--listen", "127.0.0.1:0",
		"--path", "/github/source",
		"--webhook-secret-file", secretPath,
		"--endpoint", controlBase,
		"--read-timeout", "2s",
		"--write-timeout", "2s",
		"--idle-timeout", "2s",
		"--control-timeout", harness.ScaledTimeout(5*time.Second).String(),
		"--shutdown-timeout", "2s",
		"--direct-trigger",
		"--github-api-url", githubURL,
		"--github-token-file", resolverTokenFile,
		"--route-inventory", routeInventoryPath,
		"--classifier-command", classifierPath,
	)
	cmd.Env = append(os.Environ(), "CHEF_AUTH_TOKEN="+operator)
	cmd.Stdout = logFile
	cmd.Stderr = logFile
	cmd.Cancel = func() error { return cmd.Process.Signal(syscall.SIGTERM) }
	cmd.WaitDelay = time.Second
	if err := cmd.Start(); err != nil {
		cancel()
		_ = logFile.Close()
		t.Fatal(err)
	}
	stopped := make(chan struct{})
	go func() {
		_ = cmd.Wait()
		close(stopped)
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case <-stopped:
		case <-time.After(harness.ScaledTimeout(10 * time.Second)):
			t.Error("chef-bridge webhook cleanup did not finish in time")
		}
		if t.Failed() {
			if data, err := os.ReadFile(logFile.Name()); err == nil {
				t.Logf("chef-bridge webhook log:\n%s", data)
			}
		}
		if err := logFile.Close(); err != nil {
			t.Errorf("close chef-bridge webhook log: %v", err)
		}
	})
	deadline := harness.TestDeadline(15 * time.Second)
	const marker = "listening on "
	for {
		data, _ := os.ReadFile(logFile.Name())
		if idx := strings.Index(string(data), marker); idx >= 0 {
			fields := strings.Fields(string(data)[idx+len(marker):])
			if len(fields) != 0 {
				return "http://" + fields[0] + "/github/source"
			}
		}
		select {
		case <-stopped:
			t.Fatalf("chef-bridge webhook exited before listen: %s", data)
		default:
		}
		if time.Now().After(deadline) {
			t.Fatalf("chef-bridge webhook did not report its listener: %s", data)
		}
		time.Sleep(25 * time.Millisecond)
	}
}

func localEvidenceDeliveryID(seed string) string {
	sum := sha256.Sum256([]byte(seed))
	hexsum := hex.EncodeToString(sum[:])
	return fmt.Sprintf("%s-%s-%s-%s-%s", hexsum[0:8], hexsum[8:12], hexsum[12:16], hexsum[16:20], hexsum[20:32])
}

func postLocalEvidenceSignedEvent(t *testing.T, url, secret, eventType, deliveryID string, payload []byte) (int, []byte) {
	t.Helper()
	deliveryID = localEvidenceDeliveryID(deliveryID)
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write(payload)
	headers := http.Header{}
	headers.Set(githubbridge.HeaderSignature256, "sha256="+hex.EncodeToString(mac.Sum(nil)))
	headers.Set(githubbridge.HeaderEvent, eventType)
	headers.Set(githubbridge.HeaderDeliveryID, deliveryID)
	status, body, _ := harness.Request(t, http.MethodPost, url, "", string(payload), headers)
	return status, body
}

func listLocalEvidenceJobCount(t *testing.T, base, controlReader string) int {
	t.Helper()
	status, body, _ := harness.Request(t, http.MethodGet, base+"/v1/control/jobs", controlReader, "", nil)
	if status != http.StatusOK {
		t.Fatalf("list jobs status=%d body=%s", status, body)
	}
	var page struct {
		Items []domain.Job `json:"items"`
	}
	if err := json.Unmarshal(body, &page); err != nil {
		t.Fatalf("decode jobs: %v\n%s", err, body)
	}
	return len(page.Items)
}

func localEvidenceRepositoryPayload(repo string) map[string]any {
	return map[string]any{
		"full_name":  repo,
		"id":         localEvidenceRepositoryID,
		"visibility": "private",
		"private":    true,
	}
}

func localEvidencePushPayloadWithRef(t *testing.T, scenario localEvidenceScenario, repo, headSHA, treeSHA, ref string) []byte {
	t.Helper()
	var payload map[string]any
	if err := json.Unmarshal(localEvidenceScenarioPayload(t, scenario, repo, headSHA, treeSHA), &payload); err != nil {
		t.Fatal(err)
	}
	payload["ref"] = ref
	raw, err := json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func localEvidenceScenarioPayload(t *testing.T, scenario localEvidenceScenario, repo, headSHA, treeSHA string, baseSHAs ...string) []byte {
	t.Helper()
	baseSHA := strings.Repeat("3", 40)
	if len(baseSHAs) != 0 {
		baseSHA = baseSHAs[0]
	}
	var payload map[string]any
	switch scenario.eventType {
	case "merge_group":
		payload = map[string]any{
			"action":     "checks_requested",
			"repository": localEvidenceRepositoryPayload(repo),
			"merge_group": map[string]any{
				"head_sha": headSHA,
				"head_ref": "refs/heads/" + scenario.branch,
				"base_sha": baseSHA,
				"base_ref": "refs/heads/" + scenario.pullBaseRef(),
				"head_commit": map[string]any{
					"id":      headSHA,
					"tree_id": treeSHA,
				},
			},
		}
	case "pull_request":
		payload = map[string]any{
			"action":     "synchronize",
			"number":     scenario.pullNumber,
			"repository": localEvidenceRepositoryPayload(repo),
			"pull_request": map[string]any{
				"number": scenario.pullNumber,
				"state":  "open",
				"draft":  false,
				"merged": false,
				"head": map[string]any{
					"sha":  headSHA,
					"ref":  scenario.branch,
					"repo": localEvidenceRepositoryPayload(repo),
				},
				"base": map[string]any{
					"sha":  baseSHA,
					"ref":  scenario.pullBaseRef(),
					"repo": localEvidenceRepositoryPayload(repo),
				},
			},
		}
	default:
		payload = map[string]any{
			"ref":        "refs/heads/" + scenario.branch,
			"before":     strings.Repeat("0", 40),
			"after":      headSHA,
			"forced":     false,
			"deleted":    false,
			"repository": localEvidenceRepositoryPayload(repo),
			"head_commit": map[string]any{
				"id":      headSHA,
				"tree_id": treeSHA,
			},
		}
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func writeLocalEvidenceDiscoveryReport(t *testing.T, scenario localEvidenceScenario, repo, headSHA, treeSHA string, baseSHAs ...string) string {
	t.Helper()
	candidate := map[string]any{
		"source_type":             "default_branch",
		"ref":                     "refs/heads/" + scenario.branch,
		"head_sha":                headSHA,
		"tree_sha":                treeSHA,
		"tree_resolution":         "RESOLVED_AUTHENTICATED_READ",
		"admission_ready":         false,
		"freshness_check":         "REQUIRED_BEFORE_EXECUTION",
		"event_dedupe":            "REQUIRED_BY_CONSUMER",
		"workload_classification": "REQUIRED_BEFORE_EXECUTION",
	}
	if scenario.eventType == "pull_request" {
		candidate["source_type"] = "pull_request"
		candidate["ref"] = scenario.branch
		candidate["pull_number"] = scenario.pullNumber
		candidate["draft"] = os.Getenv("SMART_LIVE_GITHUB_DRAFT") == "true"
		candidate["same_repository"] = true
		candidate["repository_id"] = localEvidenceRepositoryID
		candidate["head_repo"] = repo
		candidate["head_repo_id"] = localEvidenceRepositoryID
		candidate["base_repo"] = repo
		candidate["base_repo_id"] = localEvidenceRepositoryID
		candidate["base_repository_exact"] = true
		candidate["base_ref"] = scenario.pullBaseRef()
		baseSHA := os.Getenv("SMART_LIVE_GITHUB_BASE_SHA")
		if len(baseSHAs) != 0 {
			baseSHA = baseSHAs[0]
		}
		if baseSHA != "" {
			candidate["base_sha"] = baseSHA
		}
		candidate["updated_at"] = "2026-12-11T00:00:00Z"
		candidate["url"] = "https://github.com/" + repo + "/pull/" + strconv.Itoa(scenario.pullNumber)
	}
	return writeLocalEvidenceJSON(t, "discovery-report.json", map[string]any{
		"schema_version":               1,
		"mode":                         "READ_ONLY_SOURCE_DISCOVERY_NO_ADMISSION",
		"observed_at":                  "2026-12-11T00:00:00Z",
		"repositories_total":           1,
		"repositories_by_status":       map[string]any{"OBSERVED": 1},
		"source_candidates":            1,
		"workflow_routing_observed_at": "2026-12-11",
		"required_controls": []string{
			"treat every item as a current-state observation, not proof that a new event occurred",
			"dedupe by repository, source type, ref or pull number and exact head SHA in the consumer ledger",
			"compare the candidate head with the current branch/pull-request head immediately before execution",
			"classify workflow jobs for secrets, write authority, deployment environments, artifacts, provenance, sudo and docker before execution",
			"execute only within the admitted trust/capability class of the selected route",
			"publish evidence only as distinct local/* check-runs for the exact head/tree, never as replacement required checks",
		},
		"repositories": []any{map[string]any{
			"repository":     repo,
			"repository_id":  localEvidenceRepositoryID,
			"status":         "OBSERVED",
			"visibility":     "private",
			"private":        true,
			"archived":       false,
			"default_branch": scenario.branch,
			"errors":         []any{},
			"candidates":     []any{candidate},
		}},
	})
}

type localEvidenceReconciliationReport struct {
	Scanned   int `json:"scanned"`
	Matched   int `json:"matched"`
	Cancelled int `json:"cancelled"`
	Items     []struct {
		JobID        string `json:"job_id"`
		RepositoryID int64  `json:"repository_id"`
		PullNumber   int    `json:"pull_number"`
		Reason       string `json:"reason"`
		Result       string `json:"result"`
	} `json:"items"`
}

type localEvidenceDiscoveryReport struct {
	CandidatesSeen     int                                `json:"candidates_seen"`
	CandidatesEligible int                                `json:"candidates_eligible"`
	Reconciliation     *localEvidenceReconciliationReport `json:"reconciliation,omitempty"`
	Items              []struct {
		SourceType         string `json:"source_type"`
		Ref                string `json:"ref"`
		SourceProvenanceID string `json:"source_provenance_id"`
		BlockedReason      string `json:"blocked_reason"`
		Admissions         []struct {
			Posted          bool   `json:"posted"`
			HTTPStatus      int    `json:"http_status"`
			ControlJobID    string `json:"control_job_id"`
			IdempotencyKey  string `json:"idempotency_key"`
			AdmissionReason string `json:"admission_reason"`
			Decision        struct {
				Selected bool `json:"selected"`
			} `json:"decision"`
		} `json:"admissions"`
	} `json:"items"`
}

func runLocalEvidenceDiscoveryCommand(t *testing.T, scenario localEvidenceScenario, bridgeBin, base, policyPath, discoveryPath, githubURL, resolverTokenFile, routeInventoryPath, classifierPath, controlWriter string) (string, string, error) {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), bridgeBin,
		"dispatch-discovery",
		"--policy", policyPath,
		"--discovery", discoveryPath,
		"--github-api-url", githubURL,
		"--github-token-file", resolverTokenFile,
		"--route-inventory", routeInventoryPath,
		"--classifier-command", classifierPath,
		"--endpoint", base,
		"--control-timeout", scenario.discoveryControlTimeout(),
	)
	cmd.Env = append(os.Environ(), "CHEF_AUTH_TOKEN="+controlWriter)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
	if token, readErr := os.ReadFile(resolverTokenFile); readErr == nil && len(token) != 0 && strings.Contains(stdout.String()+stderr.String(), string(token)) {
		t.Fatalf("discovery command output leaks resolver credential stdout=%q stderr=%q", stdout.String(), stderr.String())
	}
	return stdout.String(), stderr.String(), err
}

func decodeLocalEvidenceDiscoveryReport(t *testing.T, stdout string) localEvidenceDiscoveryReport {
	t.Helper()
	var report localEvidenceDiscoveryReport
	if err := json.Unmarshal([]byte(stdout), &report); err != nil {
		t.Fatalf("decode discovery admission report %q: %v", stdout, err)
	}
	return report
}

func runLocalEvidenceDiscoveryAdmission(t *testing.T, scenario localEvidenceScenario, bridgeBin, base, controlReader, controlWriter, policyPath, githubURL, resolverTokenFile, routeInventoryPath, classifierPath, repo, headSHA, treeSHA, idempotencyHeadSHA string, baseSHAs ...string) string {
	t.Helper()
	staleHeadSHA := mutatedLocalEvidenceSHA(headSHA)
	stalePath := writeLocalEvidenceDiscoveryReport(t, scenario, repo, staleHeadSHA, treeSHA, baseSHAs...)
	stdout, stderr, err := runLocalEvidenceDiscoveryCommand(t, scenario, bridgeBin, base, policyPath, stalePath, githubURL, resolverTokenFile, routeInventoryPath, classifierPath, controlWriter)
	if err == nil {
		t.Fatalf("stale discovery report unexpectedly succeeded stdout=%s stderr=%s", stdout, stderr)
	}
	staleReport := decodeLocalEvidenceDiscoveryReport(t, stdout)
	if staleReport.CandidatesSeen != 1 || staleReport.CandidatesEligible != 1 || len(staleReport.Items) != 1 || len(staleReport.Items[0].Admissions) != 1 {
		t.Fatalf("stale discovery report shape=%+v stdout=%s stderr=%s", staleReport, stdout, stderr)
	}
	staleAdmission := staleReport.Items[0].Admissions[0]
	if staleAdmission.AdmissionReason != "stale_source_head" || staleAdmission.ControlJobID != "" {
		t.Fatalf("stale discovery provenance was not fail-closed: %+v", staleAdmission)
	}
	status, listBody, _ := harness.Request(t, http.MethodGet, base+"/v1/control/jobs", controlReader, "", nil)
	if status != http.StatusOK {
		t.Fatalf("list jobs after stale discovery status=%d body=%s", status, listBody)
	}
	var emptyJobPage struct {
		Items []domain.Job `json:"items"`
	}
	if err := json.Unmarshal(listBody, &emptyJobPage); err != nil {
		t.Fatalf("decode jobs after stale discovery: %v\n%s", err, listBody)
	}
	if len(emptyJobPage.Items) != 0 {
		t.Fatalf("stale discovery created control-plane jobs: %#v", emptyJobPage.Items)
	}

	validPath := writeLocalEvidenceDiscoveryReport(t, scenario, repo, headSHA, treeSHA, baseSHAs...)
	stdout, stderr, err = runLocalEvidenceDiscoveryCommand(t, scenario, bridgeBin, base, policyPath, validPath, githubURL, resolverTokenFile, routeInventoryPath, classifierPath, controlWriter)
	if err != nil {
		t.Fatalf("valid discovery admission failed: %v\nstdout=%s\nstderr=%s", err, stdout, stderr)
	}
	report := decodeLocalEvidenceDiscoveryReport(t, stdout)
	if report.CandidatesSeen != 1 || report.CandidatesEligible != 1 || len(report.Items) != 1 {
		t.Fatalf("discovery report shape=%+v stdout=%s", report, stdout)
	}
	item := report.Items[0]
	wantSourceType := "default_branch"
	wantRef := "refs/heads/" + scenario.branch
	if scenario.eventType == "pull_request" {
		wantSourceType = "pull_request"
		wantRef = scenario.branch
	}
	if item.SourceType != wantSourceType || item.Ref != wantRef || item.SourceProvenanceID == "" || item.BlockedReason != "" || len(item.Admissions) != 1 {
		t.Fatalf("discovery item=%+v", item)
	}
	admission := item.Admissions[0]
	wantKey := localEvidenceIdempotencyKey(repo, scenario, idempotencyHeadSHA)
	if !admission.Posted || admission.HTTPStatus != http.StatusCreated || !admission.Decision.Selected || admission.AdmissionReason != "admission_posted" || admission.IdempotencyKey != wantKey {
		t.Fatalf("discovery admission=%+v want key %q", admission, wantKey)
	}
	if err := domain.ValidateEntityID(domain.KindJob, admission.ControlJobID); err != nil {
		t.Fatalf("discovery admitted job id %q invalid: %v", admission.ControlJobID, err)
	}

	stdout, stderr, err = runLocalEvidenceDiscoveryCommand(t, scenario, bridgeBin, base, policyPath, validPath, githubURL, resolverTokenFile, routeInventoryPath, classifierPath, controlWriter)
	if err != nil {
		t.Fatalf("repeated discovery admission failed: %v\nstdout=%s\nstderr=%s", err, stdout, stderr)
	}
	repeatReport := decodeLocalEvidenceDiscoveryReport(t, stdout)
	if len(repeatReport.Items) != 1 || len(repeatReport.Items[0].Admissions) != 1 {
		t.Fatalf("repeated discovery report shape=%+v stdout=%s", repeatReport, stdout)
	}
	repeatAdmission := repeatReport.Items[0].Admissions[0]
	if !repeatAdmission.Posted || (repeatAdmission.HTTPStatus != http.StatusOK && repeatAdmission.HTTPStatus != http.StatusCreated) || repeatAdmission.ControlJobID != admission.ControlJobID || repeatAdmission.IdempotencyKey != admission.IdempotencyKey {
		t.Fatalf("repeated discovery did not converge on the same control job: first=%+v repeat=%+v", admission, repeatAdmission)
	}
	return admission.ControlJobID
}

func mutatedLocalEvidenceSHA(sha string) string {
	candidate := strings.Repeat("a", 40)
	if candidate == sha {
		return strings.Repeat("b", 40)
	}
	return candidate
}
