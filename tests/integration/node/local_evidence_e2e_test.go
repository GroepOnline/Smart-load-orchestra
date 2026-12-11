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
	"encoding/pem"
	"net/http"
	"net/http/cgi"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	goruntime "runtime"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	githubbridge "github.com/GroepOnline/Smart-load-orchestra/internal/github"
	smartruntime "github.com/GroepOnline/Smart-load-orchestra/internal/runtime"
	"github.com/GroepOnline/Smart-load-orchestra/tests/integration/harness"
)

const localEvidenceCommand = "test \"$(cat checked.txt)\" = exact-content && printf 'direct-source-e2e-''log\\n'"

type localEvidenceScenario struct {
	eventType          string
	branch             string
	workflowFile       string
	executionSemantics string
	sourceIdentity     string
	sourceEventRef     string
	pullNumber         int
}

func (s localEvidenceScenario) workflowPath() string {
	return ".github/workflows/" + s.workflowFile
}

func localEvidencePushScenario() localEvidenceScenario {
	return localEvidenceScenario{
		eventType:          "push",
		branch:             "main",
		workflowFile:       "ci.yml",
		executionSemantics: "EXACT_SOURCE_EVENT",
		sourceIdentity:     "refs/heads/main",
		sourceEventRef:     "refs/heads/main",
	}
}

func localEvidencePullRequestScenario() localEvidenceScenario {
	return localEvidenceScenario{
		eventType:          "pull_request",
		branch:             "feature",
		workflowFile:       "pr.yml",
		executionSemantics: "CANDIDATE_MERGE_EVENT",
		sourceIdentity:     "pull/7",
		sourceEventRef:     "feature",
		pullNumber:         7,
	}
}

type localEvidenceIngressMode int

const (
	localEvidenceWebhookIngress localEvidenceIngressMode = iota
	localEvidenceDiscoveryIngress
)

func runLocalEvidenceGit(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", args...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(),
		"GIT_AUTHOR_NAME=smart-test", "GIT_AUTHOR_EMAIL=smart-test@example.com",
		"GIT_COMMITTER_NAME=smart-test", "GIT_COMMITTER_EMAIL=smart-test@example.com",
		"GIT_CONFIG_NOSYSTEM=1",
	)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %s: %v\n%s", strings.Join(args, " "), err, out)
	}
	return strings.TrimSpace(string(out))
}

func createLocalEvidenceGitRemote(t *testing.T, scenario localEvidenceScenario, gitToken string) (remoteBase, repo, headSHA, treeSHA, workflowBlobSHA, caFile string) {
	t.Helper()
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git unavailable")
	}
	root := t.TempDir()
	src := filepath.Join(root, "src")
	if err := os.MkdirAll(filepath.Join(src, ".github", "workflows"), 0o700); err != nil {
		t.Fatal(err)
	}
	runLocalEvidenceGit(t, src, "init", "--quiet")
	if err := os.WriteFile(filepath.Join(src, "checked.txt"), []byte("exact-content\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	workflow := []byte("name: local-evidence\non: [" + scenario.eventType + "]\njobs:\n  test:\n    runs-on: chefgroep-ci-oci\n    steps:\n      - run: echo ok\n")
	if err := os.WriteFile(filepath.Join(src, ".github", "workflows", scenario.workflowFile), workflow, 0o600); err != nil {
		t.Fatal(err)
	}
	runLocalEvidenceGit(t, src, "add", "checked.txt", scenario.workflowPath())
	runLocalEvidenceGit(t, src, "commit", "--quiet", "-m", "exact evidence fixture")
	runLocalEvidenceGit(t, src, "branch", "-M", scenario.branch)
	headSHA = runLocalEvidenceGit(t, src, "rev-parse", "HEAD")
	treeSHA = runLocalEvidenceGit(t, src, "rev-parse", "HEAD^{tree}")
	workflowBlobSHA = runLocalEvidenceGit(t, src, "rev-parse", "HEAD:"+scenario.workflowPath())
	repo = "GroepOnline/private-evidence"
	remote := filepath.Join(root, "remotes", "GroepOnline", "private-evidence")
	if err := os.MkdirAll(filepath.Dir(remote), 0o700); err != nil {
		t.Fatal(err)
	}
	runLocalEvidenceGit(t, root, "clone", "--quiet", "--bare", src, remote)
	remoteBase, caFile = startLocalEvidenceAuthenticatedGitHTTP(t, filepath.Join(root, "remotes"), gitToken)
	return remoteBase, repo, headSHA, treeSHA, workflowBlobSHA, caFile
}

func localEvidenceGitHTTPBackendPath(t *testing.T) string {
	t.Helper()
	cmd := exec.Command("git", "--exec-path")
	out, err := cmd.Output()
	if err != nil {
		t.Skipf("git exec path unavailable: %v", err)
	}
	backend := filepath.Join(strings.TrimSpace(string(out)), "git-http-backend")
	info, err := os.Stat(backend)
	if err != nil || info.IsDir() {
		t.Skipf("git http backend unavailable at %q: %v", backend, err)
	}
	return backend
}

func startLocalEvidenceAuthenticatedGitHTTP(t *testing.T, projectRoot, token string) (baseURL, caFile string) {
	t.Helper()
	backend := localEvidenceGitHTTPBackendPath(t)
	wantBasic := base64.StdEncoding.EncodeToString([]byte("x-access-token:" + token))
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		scheme, encoded, ok := strings.Cut(r.Header.Get("Authorization"), " ")
		if !ok || !strings.EqualFold(scheme, "basic") || encoded != wantBasic {
			w.Header().Set("WWW-Authenticate", `Basic realm="git"`)
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		cgiHandler := &cgi.Handler{
			Path: backend,
			Root: "/",
			Env: []string{
				"GIT_PROJECT_ROOT=" + projectRoot,
				"GIT_HTTP_EXPORT_ALL=1",
			},
		}
		cgiHandler.ServeHTTP(w, r)
	})
	server := httptest.NewTLSServer(handler)
	t.Cleanup(server.Close)
	certificate := server.Certificate()
	if certificate == nil {
		server.Close()
		t.Fatal("local git TLS test server has no certificate")
	}
	caFile = filepath.Join(t.TempDir(), "git-ca.pem")
	pemBytes := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: certificate.Raw})
	if err := os.WriteFile(caFile, pemBytes, 0o600); err != nil {
		t.Fatal(err)
	}
	return server.URL, caFile
}

func writeLocalEvidenceJSON(t *testing.T, name string, value any) string {
	t.Helper()
	raw, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func writeLocalEvidencePolicy(t *testing.T, scenario localEvidenceScenario, repo, poolID, sourceID, profileID string) string {
	t.Helper()
	return writeLocalEvidenceJSON(t, "direct-policy.json", map[string]any{
		"schema_version": "1.3",
		"dispatch_mode":  "live",
		"canary_percent": 100,
		"selectors": []any{map[string]any{
			"name":      "direct-local-evidence",
			"repos":     []string{repo},
			"workflows": []string{"CI"},
			"jobs":      []string{"test-build"},
			"admission": map[string]any{
				"tenant_id":       "m4-integration",
				"pool_id":         poolID,
				"source_id":       sourceID,
				"profile_id":      profileID,
				"priority":        1,
				"trust_tier":      "untrusted_ephemeral_ci",
				"handoff_mode":    "jit_ephemeral",
				"estimated_units": 1,
			},
			"direct_trigger": map[string]any{
				"events":             []string{scenario.eventType},
				"workflow_path":      scenario.workflowPath(),
				"job_id":             "test",
				"evidence_scope":     "artifact_cache_free_local",
				"workload_id":        "direct-source-local-evidence",
				"workload_version":   "v1",
				"command":            localEvidenceCommand,
				"platform":           goruntime.GOOS + "/" + goruntime.GOARCH,
				"lockfile_digest":    "sha256:1111111111111111111111111111111111111111111111111111111111111111",
				"scan_freshness_sec": 0,
				"dependency_closure": []any{},
			},
		}},
	})
}

func writeLocalEvidenceRouteInventory(t *testing.T, repo string) string {
	t.Helper()
	return writeLocalEvidenceJSON(t, "workflow-routing.json", map[string]any{
		"schema_version": 1,
		"observed_at":    "2026-12-11",
		"routes": []any{map[string]any{
			"id":           "generic-private-ci",
			"status":       "active_proven",
			"plane_id":     "oci-ci-arc",
			"trust_class":  "untrusted_ephemeral_ci",
			"repositories": []string{repo},
			"runner_group": "chefgroep-ci-ephemeral",
			"labels":       []string{"chefgroep-ci-oci"},
		}},
	})
}

func writeLocalEvidenceClassifier(t *testing.T, scenario localEvidenceScenario, workflowBlobSHA string) string {
	t.Helper()
	script := `#!/bin/sh
repo=""
head=""
tree=""
while [ "$#" -gt 0 ]; do
  case "$1" in
    --repository) repo="$2" ;;
    --head-sha) head="$2" ;;
    --tree-sha) tree="$2" ;;
    *) echo "unexpected classifier argument $1" >&2; exit 2 ;;
  esac
  shift 2 || exit 2
done
if [ -z "$repo" ] || [ -z "$head" ] || [ -z "$tree" ]; then
  echo "missing classifier arguments" >&2
  exit 2
fi
cat <<EOF
{
  "schema_version": 1,
  "mode": "READ_ONLY_EXACT_WORKFLOW_CLASSIFICATION_NO_ADMISSION",
  "observed_at": "2026-12-11T00:00:00Z",
  "repository": "$repo",
  "head_sha": "$head",
  "tree_sha": "$tree",
  "status": "OBSERVED",
  "admission_ready": false,
  "freshness_check": "REQUIRED_BEFORE_EXECUTION",
  "required_controls": [
    "compare the classified head with the current branch/pull-request head immediately before execution",
    "dedupe execution by repository, source type, ref or pull number and exact head SHA in Smart-load-orchestra",
    "execute only within the admitted trust/capability class of the selected route",
    "treat UNKNOWN or incomplete classification as red/unknown, never as permission to execute",
    "publish evidence only as distinct local/* check-runs for the exact head/tree, never as replacement required checks"
  ],
  "workflows": [
    {
      "workflow": "__WORKFLOW_PATH__",
      "trigger_events": ["__EVENT_TYPE__"],
      "execution_semantics": "__EXECUTION_SEMANTICS__",
      "event_semantics": {"__EVENT_TYPE__": "__EXECUTION_SEMANTICS__"},
      "blob_sha": "__WORKFLOW_BLOB_SHA__"
    }
  ],
  "jobs": [
    {
      "workflow": "__WORKFLOW_PATH__",
      "job": "test",
      "shape": "JOB",
      "selector_state": "STATIC",
      "target_untrusted_ephemeral": true,
      "capabilities": {
        "write_permissions": [],
        "environment": false,
        "secret_references": [],
        "secrets_inherit": false,
        "deploy_or_host_control_language": false,
        "sudo_or_docker_language": false,
        "actions_artifact_dependency": false,
        "actions_artifact_step_count": 0,
        "provenance_attestation": false
      },
      "finding_codes": []
    }
  ]
}
EOF
`
	script = strings.ReplaceAll(script, "__WORKFLOW_BLOB_SHA__", workflowBlobSHA)
	script = strings.ReplaceAll(script, "__WORKFLOW_PATH__", scenario.workflowPath())
	script = strings.ReplaceAll(script, "__EVENT_TYPE__", scenario.eventType)
	script = strings.ReplaceAll(script, "__EXECUTION_SEMANTICS__", scenario.executionSemantics)
	path := filepath.Join(t.TempDir(), "classifier-wrapper")
	if err := os.WriteFile(path, []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	return path
}

func waitForLocalCompletionEvent(t *testing.T, base, operator, attemptID string) domain.Event {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	var lastBody []byte
	for {
		status, body, _ := harness.Request(t, http.MethodGet, base+"/v1/telemetry/events", operator, "", nil)
		lastBody = body
		if status == http.StatusOK {
			var page struct {
				Items []domain.Event `json:"items"`
			}
			if err := json.Unmarshal(body, &page); err == nil {
				for _, event := range page.Items {
					if event.Type != "attempt.completed" || event.Data["attempt_id"] != attemptID {
						continue
					}
					if digest, _ := event.Data["executor_digest"].(string); strings.HasPrefix(digest, "sha256:") {
						return event
					}
				}
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("attempt.completed with executor digest missing for %q; last events status=%d body=%s", attemptID, status, lastBody)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

type fakeGitHubAPI struct {
	mu            sync.Mutex
	created       []map[string]any
	createBodies  []map[string]any
	patched       []map[string]any
	resolverCalls []string
}

func startFakeGitHubAPI(t *testing.T, owner, repo, refName, headSHA, treeSHA, resolverToken, checksToken string) (*httptest.Server, *fakeGitHubAPI) {
	t.Helper()
	state := &fakeGitHubAPI{}
	repoPrefix := "/repos/" + owner + "/" + repo
	checksPrefix := repoPrefix + "/check-runs"
	listPath := repoPrefix + "/commits/" + headSHA + "/check-runs"
	refPath := repoPrefix + "/git/ref/heads/" + refName
	commitPath := repoPrefix + "/commits/" + headSHA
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
		if r.Method == http.MethodGet && (r.URL.Path == refPath || r.URL.Path == commitPath) {
			state.resolverCalls = append(state.resolverCalls, r.URL.Path)
		}
		switch {
		case r.Method == http.MethodGet && r.URL.Path == refPath:
			_ = json.NewEncoder(w).Encode(map[string]any{
				"ref":    "refs/heads/" + refName,
				"object": map[string]any{"sha": headSHA, "type": "commit"},
			})
		case r.Method == http.MethodGet && r.URL.Path == commitPath:
			_ = json.NewEncoder(w).Encode(map[string]any{
				"commit": map[string]any{"tree": map[string]any{"sha": treeSHA}},
			})
		case r.Method == http.MethodGet && r.URL.Path == listPath:
			runs := make([]map[string]any, len(state.created))
			copy(runs, state.created)
			_ = json.NewEncoder(w).Encode(map[string]any{"total_count": len(runs), "check_runs": runs})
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
		"--control-timeout", "5s",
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
		case <-time.After(4 * time.Second):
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
	deadline := time.Now().Add(3 * time.Second)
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

func postLocalEvidenceSignedEvent(t *testing.T, url, secret, eventType, deliveryID string, payload []byte) (int, []byte) {
	t.Helper()
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write(payload)
	headers := http.Header{}
	headers.Set(githubbridge.HeaderSignature256, "sha256="+hex.EncodeToString(mac.Sum(nil)))
	headers.Set(githubbridge.HeaderEvent, eventType)
	headers.Set(githubbridge.HeaderDeliveryID, deliveryID)
	status, body, _ := harness.Request(t, http.MethodPost, url, "", string(payload), headers)
	return status, body
}

func localEvidenceRepositoryPayload(repo string) map[string]any {
	return map[string]any{
		"full_name":  repo,
		"id":         987654321,
		"visibility": "private",
		"private":    true,
	}
}

func localEvidenceScenarioPayload(t *testing.T, scenario localEvidenceScenario, repo, headSHA, treeSHA string) []byte {
	t.Helper()
	var payload map[string]any
	if scenario.eventType == "pull_request" {
		payload = map[string]any{
			"action":     "synchronize",
			"number":     scenario.pullNumber,
			"repository": localEvidenceRepositoryPayload(repo),
			"pull_request": map[string]any{
				"number": scenario.pullNumber,
				"head": map[string]any{
					"sha":  headSHA,
					"ref":  scenario.branch,
					"repo": localEvidenceRepositoryPayload(repo),
				},
			},
		}
	} else {
		payload = map[string]any{
			"ref":        "refs/heads/" + scenario.branch,
			"before":     strings.Repeat("0", 40),
			"after":      headSHA,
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

func writeLocalEvidenceDiscoveryReport(t *testing.T, scenario localEvidenceScenario, repo, headSHA, treeSHA string) string {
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
		candidate["draft"] = false
		candidate["same_repository"] = true
		candidate["head_repo"] = repo
		candidate["base_repo"] = repo
		candidate["base_ref"] = "main"
		candidate["updated_at"] = "2026-12-11T00:00:00Z"
		candidate["url"] = "https://example.test/pull/7"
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

type localEvidenceDiscoveryReport struct {
	CandidatesSeen     int `json:"candidates_seen"`
	CandidatesEligible int `json:"candidates_eligible"`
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

func runLocalEvidenceDiscoveryCommand(t *testing.T, bridgeBin, base, policyPath, discoveryPath, githubURL, resolverTokenFile, routeInventoryPath, classifierPath, controlWriter string) (string, string, error) {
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
		"--control-timeout", "5s",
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

func runLocalEvidenceDiscoveryAdmission(t *testing.T, scenario localEvidenceScenario, bridgeBin, base, controlReader, controlWriter, policyPath, githubURL, resolverTokenFile, routeInventoryPath, classifierPath, repo, headSHA, treeSHA string) string {
	t.Helper()
	staleHeadSHA := mutatedLocalEvidenceSHA(headSHA)
	stalePath := writeLocalEvidenceDiscoveryReport(t, scenario, repo, staleHeadSHA, treeSHA)
	stdout, stderr, err := runLocalEvidenceDiscoveryCommand(t, bridgeBin, base, policyPath, stalePath, githubURL, resolverTokenFile, routeInventoryPath, classifierPath, controlWriter)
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

	validPath := writeLocalEvidenceDiscoveryReport(t, scenario, repo, headSHA, treeSHA)
	stdout, stderr, err = runLocalEvidenceDiscoveryCommand(t, bridgeBin, base, policyPath, validPath, githubURL, resolverTokenFile, routeInventoryPath, classifierPath, controlWriter)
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
	wantKey := "github-direct:groeponline/private-evidence:" + scenario.eventType + ":" + scenario.sourceIdentity + ":" + headSHA + ":" + scenario.workflowPath() + ":test"
	if !admission.Posted || admission.HTTPStatus != http.StatusCreated || !admission.Decision.Selected || admission.AdmissionReason != "admission_posted" || admission.IdempotencyKey != wantKey {
		t.Fatalf("discovery admission=%+v want key %q", admission, wantKey)
	}
	if err := domain.ValidateEntityID(domain.KindJob, admission.ControlJobID); err != nil {
		t.Fatalf("discovery admitted job id %q invalid: %v", admission.ControlJobID, err)
	}

	stdout, stderr, err = runLocalEvidenceDiscoveryCommand(t, bridgeBin, base, policyPath, validPath, githubURL, resolverTokenFile, routeInventoryPath, classifierPath, controlWriter)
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

// TestLocalDirectSourceEvidenceEndToEnd is the artifact/cache-free local
// migration rehearsal for signed direct push ingress. The pull_request variant
// below proves the same real process chain with candidate-merge semantics.
func TestLocalDirectSourceEvidenceEndToEnd(t *testing.T) {
	runLocalEvidenceScenario(t, localEvidencePushScenario())
}

func TestLocalPullRequestDirectSourceEvidenceEndToEnd(t *testing.T) {
	runLocalEvidenceScenario(t, localEvidencePullRequestScenario())
}

// TestLocalDiscoverySourceEvidenceEndToEnd proves the ci-runners read-only
// polling-discovery ingress over the same real admission/execution/evidence
// process chain without Smart polling or fabricating webhook delivery identity.
func TestLocalDiscoverySourceEvidenceEndToEnd(t *testing.T) {
	runLocalEvidenceScenarioWithIngress(t, localEvidencePushScenario(), localEvidenceDiscoveryIngress)
}

func TestLocalDiscoveryPullRequestSourceEvidenceEndToEnd(t *testing.T) {
	runLocalEvidenceScenarioWithIngress(t, localEvidencePullRequestScenario(), localEvidenceDiscoveryIngress)
}

func runLocalEvidenceScenario(t *testing.T, scenario localEvidenceScenario) {
	t.Helper()
	runLocalEvidenceScenarioWithIngress(t, scenario, localEvidenceWebhookIngress)
}

func runLocalEvidenceScenarioWithIngress(t *testing.T, scenario localEvidenceScenario, ingressMode localEvidenceIngressMode) {
	runnerBin := harness.BuildRunner(t)
	bridgeBin := harness.BuildBridge(t)
	valkeyAddr := harness.StartValkey(t)
	jwks, key, _ := harness.StartJWKS(t)
	poolID, systemID, profileID, sourceID := seedRuntimeEntities(t, valkeyAddr)
	base := harness.StartControlPlanesWithEnv(t, valkeyAddr, jwks.URL, jwks.URL+"/jwks.json", "", "control,node,telemetry", map[string]string{
		"CHEF_ACCEPT_TTL_MS":         "5000",
		"CHEF_RUNNING_LEASE_TTL_MS":  "4000",
		"CHEF_REAPER_INTERVAL_MS":    "100",
		"CHEF_HEARTBEAT_INTERVAL_MS": "100",
		"CHEF_FAILOVER_BUDGET_MS":    "100",
		"CHEF_SELF_FENCE_MARGIN_MS":  "20",
	})
	controlReader := harness.ControlToken(t, key, jwks.URL, "control:read")
	controlWriter := harness.ControlToken(t, key, jwks.URL, "control:write")
	const gitToken = "private-git-token"
	remoteBase, repo, headSHA, treeSHA, workflowBlobSHA, gitCAFile := createLocalEvidenceGitRemote(t, scenario, gitToken)
	owner, repoName, ok := strings.Cut(repo, "/")
	if !ok {
		t.Fatalf("repo %q is not owner/repo", repo)
	}

	const resolverToken = "resolver-token"
	const checksToken = "checks-token"
	const webhookSecret = "webhook-secret"
	github, checks := startFakeGitHubAPI(t, owner, repoName, scenario.branch, headSHA, treeSHA, resolverToken, checksToken)
	policyPath := writeLocalEvidencePolicy(t, scenario, repo, poolID, sourceID, profileID)
	routeInventoryPath := writeLocalEvidenceRouteInventory(t, repo)
	classifierPath := writeLocalEvidenceClassifier(t, scenario, workflowBlobSHA)
	secretPath := writeLocalEvidenceSecret(t, "webhook-secret", webhookSecret)
	resolverTokenFile := writeLocalEvidenceSecret(t, "resolver-token", resolverToken)
	var createdJobID string
	if ingressMode == localEvidenceWebhookIngress {
		webhookURL := startLocalEvidenceWebhook(t, bridgeBin, base, policyPath, secretPath, github.URL, resolverTokenFile, routeInventoryPath, classifierPath, controlWriter)

		staleHeadSHA := mutatedLocalEvidenceSHA(headSHA)
		staleStatus, staleBody := postLocalEvidenceSignedEvent(t, webhookURL, webhookSecret, scenario.eventType, "local-direct-delivery-stale-"+scenario.eventType, localEvidenceScenarioPayload(t, scenario, repo, staleHeadSHA, treeSHA))
		if staleStatus != http.StatusBadGateway {
			t.Fatalf("stale direct source webhook status=%d body=%s", staleStatus, staleBody)
		}
		var staleIngress struct {
			Result          string `json:"result"`
			AdmissionReason string `json:"admission_reason"`
			Results         []struct {
				ControlJobID    string `json:"control_job_id"`
				AdmissionReason string `json:"admission_reason"`
			} `json:"results"`
		}
		if err := json.Unmarshal(staleBody, &staleIngress); err != nil {
			t.Fatalf("decode stale ingress response %q: %v", staleBody, err)
		}
		if staleIngress.Result != "error" || staleIngress.AdmissionReason != "stale_source_head" || len(staleIngress.Results) != 1 || staleIngress.Results[0].AdmissionReason != "stale_source_head" || staleIngress.Results[0].ControlJobID != "" {
			t.Fatalf("stale provenance was not fail-closed: response=%+v body=%s", staleIngress, staleBody)
		}

		status, body := postLocalEvidenceSignedEvent(t, webhookURL, webhookSecret, scenario.eventType, "local-direct-delivery-valid-"+scenario.eventType, localEvidenceScenarioPayload(t, scenario, repo, headSHA, treeSHA))
		if status != http.StatusOK {
			t.Fatalf("direct source webhook admission status=%d body=%s", status, body)
		}
		var ingress struct {
			Result          string `json:"result"`
			AdmissionReason string `json:"admission_reason"`
			Results         []struct {
				Posted          bool   `json:"posted"`
				HTTPStatus      int    `json:"http_status"`
				ControlJobID    string `json:"control_job_id"`
				IdempotencyKey  string `json:"idempotency_key"`
				AdmissionReason string `json:"admission_reason"`
				Decision        struct {
					Selected bool `json:"selected"`
				} `json:"decision"`
			} `json:"results"`
		}
		if err := json.Unmarshal(body, &ingress); err != nil {
			t.Fatalf("decode ingress response %q: %v", body, err)
		}
		if ingress.Result != "admitted" || ingress.AdmissionReason != "admission_posted" || len(ingress.Results) != 1 {
			t.Fatalf("ingress response=%+v body=%s", ingress, body)
		}
		admissionResult := ingress.Results[0]
		if !admissionResult.Posted || admissionResult.HTTPStatus != http.StatusCreated || !admissionResult.Decision.Selected || admissionResult.AdmissionReason != "admission_posted" {
			t.Fatalf("direct admission result=%+v", admissionResult)
		}
		createdJobID = admissionResult.ControlJobID
		if err := domain.ValidateEntityID(domain.KindJob, createdJobID); err != nil {
			t.Fatalf("admitted job id %q invalid: %v", createdJobID, err)
		}
		wantKey := "github-direct:groeponline/private-evidence:" + scenario.eventType + ":" + scenario.sourceIdentity + ":" + headSHA + ":" + scenario.workflowPath() + ":test"
		if admissionResult.IdempotencyKey != wantKey {
			t.Fatalf("idempotency key=%q want %q", admissionResult.IdempotencyKey, wantKey)
		}
	} else {
		createdJobID = runLocalEvidenceDiscoveryAdmission(t, scenario, bridgeBin, base, controlReader, controlWriter, policyPath, github.URL, resolverTokenFile, routeInventoryPath, classifierPath, repo, headSHA, treeSHA)
	}

	checks.mu.Lock()
	resolverCalls := append([]string(nil), checks.resolverCalls...)
	checks.mu.Unlock()
	wantRefCall := "/repos/" + repo + "/git/ref/heads/" + scenario.branch
	wantCommitCall := "/repos/" + repo + "/commits/" + headSHA
	wantResolverCalls := []string{wantRefCall, wantRefCall, wantCommitCall}
	if ingressMode == localEvidenceDiscoveryIngress {
		wantResolverCalls = append(wantResolverCalls, wantRefCall, wantCommitCall)
	}
	if !slices.Equal(resolverCalls, wantResolverCalls) {
		t.Fatalf("resolver calls=%v want %v", resolverCalls, wantResolverCalls)
	}

	status, jobBody, _ := harness.Request(t, http.MethodGet, base+"/v1/control/jobs/"+createdJobID, controlReader, "", nil)
	if status != http.StatusOK {
		t.Fatalf("read admitted job status=%d body=%s", status, jobBody)
	}
	var admittedJob domain.Job
	if err := json.Unmarshal(jobBody, &admittedJob); err != nil {
		t.Fatalf("decode admitted job: %v\n%s", err, jobBody)
	}
	status, listBody, _ := harness.Request(t, http.MethodGet, base+"/v1/control/jobs", controlReader, "", nil)
	if status != http.StatusOK {
		t.Fatalf("list admitted jobs status=%d body=%s", status, listBody)
	}
	var jobPage struct {
		Items []domain.Job `json:"items"`
	}
	if err := json.Unmarshal(listBody, &jobPage); err != nil {
		t.Fatalf("decode admitted job list: %v\n%s", err, listBody)
	}
	if len(jobPage.Items) != 1 || jobPage.Items[0].ID != createdJobID {
		t.Fatalf("stale provenance created extra control-plane jobs: %#v", jobPage.Items)
	}
	status, deniedReadBody, _ := harness.Request(t, http.MethodGet, base+"/v1/control/jobs/"+createdJobID, controlWriter, "", nil)
	if status != http.StatusForbidden {
		t.Fatalf("write-only admission credential read status=%d body=%s", status, deniedReadBody)
	}
	status, deniedWriteBody, _ := harness.Request(t, http.MethodPost, base+"/v1/control/jobs", controlReader, "{}", nil)
	if status != http.StatusForbidden {
		t.Fatalf("read-only evidence credential write status=%d body=%s", status, deniedWriteBody)
	}
	if admittedJob.Impact == nil {
		t.Fatal("admitted job misses canonical impact")
	}
	impact := admittedJob.Impact
	if impact.Repo != repo || impact.HeadSHA != headSHA || impact.TreeSHA != treeSHA || impact.FreshnessRef != "refs/heads/"+scenario.branch || impact.Command != localEvidenceCommand || !impact.UnknownChanges {
		t.Fatalf("canonical impact=%+v", impact)
	}
	if impact.DependencyClosure == nil || len(impact.DependencyClosure) != 0 {
		t.Fatalf("canonical dependency closure lost empty-array shape: %#v", impact.DependencyClosure)
	}
	if impact.SourceEvent == nil || impact.SourceEvent.EventType != scenario.eventType || impact.SourceEvent.Ref != scenario.sourceEventRef || impact.SourceEvent.PullNumber != scenario.pullNumber || impact.SourceEvent.WorkflowPath != scenario.workflowPath() || impact.SourceEvent.WorkflowJobID != "test" || impact.SourceEvent.WorkflowBlobSHA != workflowBlobSHA {
		t.Fatalf("canonical source event=%+v", impact.SourceEvent)
	}
	if len(impact.SourceEvent.TriggerEvents) != 1 || impact.SourceEvent.TriggerEvents[0] != scenario.eventType || impact.SourceEvent.ExecutionSemantics != scenario.executionSemantics || impact.SourceEvent.SelectorState != "STATIC" || !impact.SourceEvent.TargetUntrustedEphemeral {
		t.Fatalf("canonical classification evidence=%+v", impact.SourceEvent)
	}
	if impact.SourceEvent.Capabilities == nil || impact.SourceEvent.Capabilities.WritePermissions == nil || impact.SourceEvent.Capabilities.SecretReferences == nil {
		t.Fatalf("canonical capability evidence incomplete: %+v", impact.SourceEvent.Capabilities)
	}

	proveLocalEvidenceAuthenticatedMaterialization(t, remoteBase, gitCAFile, gitToken, *impact)

	attemptID := offeredAttemptIDForJob(t, base, controlReader, createdJobID)
	tokenFile := filepath.Join(t.TempDir(), "node-token")
	nodeToken := harness.ScopedToken(t, key, jwks.URL, systemID, "")
	if err := os.WriteFile(tokenFile, []byte(nodeToken), 0o600); err != nil {
		t.Fatal(err)
	}
	workspaceRoot := filepath.Join(t.TempDir(), "workspaces")
	gitTokenFile := writeLocalEvidenceSecret(t, "git-token", gitToken)
	ctx, cancel := contextWithLocalEvidenceTimeout(t)
	defer cancel()
	runner := exec.CommandContext(ctx, runnerBin,
		"--run-next", "--derive-job-command", "--node-endpoints", "http://127.0.0.1:1,"+base, "--system-id", systemID, "--token-file", tokenFile,
		"--cpu-millis", "100", "--memory-bytes", "67108864", "--disk-bytes", "1073741824", "--available-slots", "1",
		"--heartbeat-interval-ms", "100", "--accept-ttl-ms", "5000", "--running-lease-ttl-ms", "4000",
		"--reaper-interval-ms", "100", "--failover-budget-ms", "100", "--self-fence-margin-ms", "20", "--offline-log-buffer-bytes", "65536", "--node-max-response-bytes", "65536",
		"--workspace-root", workspaceRoot, "--git-base-url", remoteBase, "--git-token-file", gitTokenFile, "--git-ca-file", gitCAFile, "--repo-materialize-timeout-ms", "1000", "--exec-env-allow", "PATH",
	)
	out, err := runner.CombinedOutput()
	if err != nil {
		t.Fatalf("derived chef-runner err=%v out=%s", err, out)
	}
	if strings.Contains(string(out), gitToken) || strings.Contains(string(out), base64.StdEncoding.EncodeToString([]byte("x-access-token:"+gitToken))) {
		t.Fatalf("runner output leaks git credential material: %s", out)
	}
	if !strings.Contains(string(out), `"attempt_id":"`+attemptID+`"`) || !strings.Contains(string(out), `"ok":true`) {
		t.Fatalf("runner output does not prove derived attempt %q: %s", attemptID, out)
	}
	entries, err := os.ReadDir(workspaceRoot)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("derived execution leaked workspace entries=%v", entries)
	}
	_ = waitForAttemptLog(t, base, controlReader, attemptID, "direct-source-e2e-log")
	completion := waitForLocalCompletionEvent(t, base, controlReader, attemptID)

	githubTokenFile := writeLocalEvidenceSecret(t, "github-token", checksToken)
	cursorFile := filepath.Join(t.TempDir(), "evidence-cursor")
	runPublisher := func(cursor string) (string, string, error) {
		t.Helper()
		args := []string{
			"publish-local-evidence",
			"--control-url", base,
			"--telemetry-url", base,
			"--github-api-url", github.URL,
			"--github-token-file", githubTokenFile,
			"--cursor-file", cursor,
			"--max-events", "500",
		}
		cmd := exec.CommandContext(t.Context(), bridgeBin, args...)
		cmd.Env = append(os.Environ(), "CHEF_AUTH_TOKEN="+controlReader)
		var stdout, stderr bytes.Buffer
		cmd.Stdout = &stdout
		cmd.Stderr = &stderr
		err := cmd.Run()
		return stdout.String(), stderr.String(), err
	}
	stdout, stderr, err := runPublisher(cursorFile)
	if err != nil {
		t.Fatalf("publish-local-evidence failed: %v\nstderr=%s\nstdout=%s", err, stderr, stdout)
	}
	var report struct {
		Published     int  `json:"published"`
		TerminalError bool `json:"terminal_error"`
	}
	if err := json.Unmarshal([]byte(stdout), &report); err != nil {
		t.Fatalf("decode evidence report %q: %v", stdout, err)
	}
	if report.Published != 1 || report.TerminalError {
		t.Fatalf("evidence report=%+v output=%s", report, stdout)
	}
	checks.mu.Lock()
	createdCount := len(checks.created)
	var createdRun, createBody map[string]any
	if createdCount != 0 {
		createdRun = checks.created[0]
		createBody = checks.createBodies[0]
	}
	checks.mu.Unlock()
	if createdCount != 1 {
		t.Fatalf("created check count=%d", createdCount)
	}
	if createdRun["name"] != "local/smart-ci" || createdRun["head_sha"] != headSHA || createdRun["external_id"] != "smart-local-ci:v1:"+createdJobID+":"+attemptID {
		t.Fatalf("created check run=%#v", createdRun)
	}
	eventDigest, _ := completion.Data["executor_digest"].(string)
	if createBody["status"] != "completed" || createBody["conclusion"] != "success" || createBody["details_url"] != base+"/v1/telemetry/attempts/"+attemptID {
		t.Fatalf("created check body identity=%#v", createBody)
	}
	output, ok := createBody["output"].(map[string]any)
	if !ok {
		t.Fatalf("created check output missing: %#v", createBody)
	}
	text, _ := output["text"].(string)
	for _, required := range []string{headSHA, treeSHA, eventDigest, createdJobID, attemptID, systemID, poolID, profileID} {
		if !strings.Contains(text, required) {
			t.Fatalf("check output omits exact evidence %q:\n%s", required, text)
		}
	}
	gitBasic := base64.StdEncoding.EncodeToString([]byte("x-access-token:" + gitToken))
	if strings.Contains(text, "direct-source-e2e-log") || strings.Contains(text, checksToken) || strings.Contains(stdout+stderr, checksToken) || strings.Contains(text, gitToken) || strings.Contains(text, gitBasic) || strings.Contains(stdout+stderr, gitToken) || strings.Contains(stdout+stderr, gitBasic) {
		t.Fatalf("publisher output violates evidence boundary stdout=%q stderr=%q text=%q", stdout, stderr, text)
	}
	cursorRaw, err := os.ReadFile(cursorFile)
	if err != nil || strings.TrimSpace(string(cursorRaw)) == "" {
		t.Fatalf("evidence cursor missing or unreadable: %q err=%v", string(cursorRaw), err)
	}

	secondCursor := filepath.Join(t.TempDir(), "evidence-cursor-second")
	stdout, stderr, err = runPublisher(secondCursor)
	if err != nil {
		t.Fatalf("second publish-local-evidence failed: %v\nstderr=%s\nstdout=%s", err, stderr, stdout)
	}
	checks.mu.Lock()
	createdCount = len(checks.created)
	patchedCount := len(checks.patched)
	checks.mu.Unlock()
	if createdCount != 1 || patchedCount != 1 {
		t.Fatalf("dedupe convergence created=%d patched=%d, want 1/1", createdCount, patchedCount)
	}
}

func proveLocalEvidenceAuthenticatedMaterialization(t *testing.T, remoteBase, caFile, gitToken string, impact domain.JobImpact) {
	t.Helper()
	workspaceRoot := filepath.Join(t.TempDir(), "materialize-probes")
	newMaterializer := func(token, caPath string) *smartruntime.ExactRepoMaterializer {
		t.Helper()
		materializer, err := smartruntime.NewExactRepoMaterializer(smartruntime.ExactRepoMaterializerConfig{
			WorkspaceRoot:      workspaceRoot,
			RemoteBase:         remoteBase,
			GitToken:           token,
			GitCAFile:          caPath,
			MaterializeTimeout: 3 * time.Second,
		})
		if err != nil {
			t.Fatalf("authenticated materializer config: %v", err)
		}
		return materializer
	}
	assertWorkspaceEmpty := func() {
		t.Helper()
		entries, err := os.ReadDir(workspaceRoot)
		if os.IsNotExist(err) {
			return
		}
		if err != nil {
			t.Fatal(err)
		}
		if len(entries) != 0 {
			t.Fatalf("failed authenticated materialization leaked workspace entries=%v", entries)
		}
	}
	for _, token := range []string{"", "wrong-git-token"} {
		checkout, err := newMaterializer(token, caFile).Materialize(t.Context(), "att_auth_negative", impact)
		if err == nil {
			_ = checkout.Cleanup()
			t.Fatal("missing or wrong git token materialized a private HTTPS repository")
		}
		assertWorkspaceEmpty()
	}
	checkout, err := newMaterializer(gitToken, "").Materialize(t.Context(), "att_auth_no_ca", impact)
	if err == nil {
		_ = checkout.Cleanup()
		t.Fatal("private HTTPS materialization trusted the fixture without the explicit CA bundle")
	}
	assertWorkspaceEmpty()

	checkout, err = newMaterializer(gitToken, caFile).Materialize(t.Context(), "att_auth_positive", impact)
	if err != nil {
		t.Fatalf("authenticated HTTPS materialization failed: %v", err)
	}
	content, err := os.ReadFile(filepath.Join(checkout.Dir, "checked.txt"))
	if err != nil {
		t.Fatal(err)
	}
	if string(content) != "exact-content\n" {
		t.Fatalf("authenticated checkout content=%q", content)
	}
	configRaw, err := os.ReadFile(filepath.Join(checkout.Dir, ".git", "config"))
	if err != nil {
		t.Fatal(err)
	}
	basic := base64.StdEncoding.EncodeToString([]byte("x-access-token:" + gitToken))
	if strings.Contains(string(configRaw), gitToken) || strings.Contains(string(configRaw), basic) || strings.Contains(string(configRaw), "extraheader") {
		t.Fatalf("git credential material persisted in checkout config:\n%s", configRaw)
	}
	if err := checkout.Cleanup(); err != nil {
		t.Fatal(err)
	}
	assertWorkspaceEmpty()
}

func contextWithLocalEvidenceTimeout(t *testing.T) (context.Context, context.CancelFunc) {
	t.Helper()
	return context.WithTimeout(t.Context(), 20*time.Second)
}
