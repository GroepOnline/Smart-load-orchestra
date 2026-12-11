//go:build integration

package node

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	goruntime "runtime"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	githubbridge "github.com/GroepOnline/Smart-load-orchestra/internal/github"
	"github.com/GroepOnline/Smart-load-orchestra/tests/integration/harness"
)

const localEvidenceCommand = "test \"$(cat checked.txt)\" = exact-content && printf 'direct-source-e2e-''log\\n'"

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

func createLocalEvidenceGitRemote(t *testing.T) (remoteBase, repo, headSHA, treeSHA, workflowBlobSHA string) {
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
	workflow := []byte("name: local-evidence\non: [push]\njobs:\n  test:\n    runs-on: chefgroep-ci-oci\n    steps:\n      - run: echo ok\n")
	if err := os.WriteFile(filepath.Join(src, ".github", "workflows", "ci.yml"), workflow, 0o600); err != nil {
		t.Fatal(err)
	}
	runLocalEvidenceGit(t, src, "add", "checked.txt", ".github/workflows/ci.yml")
	runLocalEvidenceGit(t, src, "commit", "--quiet", "-m", "exact evidence fixture")
	runLocalEvidenceGit(t, src, "branch", "-M", "main")
	headSHA = runLocalEvidenceGit(t, src, "rev-parse", "HEAD")
	treeSHA = runLocalEvidenceGit(t, src, "rev-parse", "HEAD^{tree}")
	workflowBlobSHA = runLocalEvidenceGit(t, src, "rev-parse", "HEAD:.github/workflows/ci.yml")
	repo = "GroepOnline/private-evidence"
	remote := filepath.Join(root, "remotes", "GroepOnline", "private-evidence")
	if err := os.MkdirAll(filepath.Dir(remote), 0o700); err != nil {
		t.Fatal(err)
	}
	runLocalEvidenceGit(t, root, "clone", "--quiet", "--bare", src, remote)
	return "file://" + filepath.Join(root, "remotes"), repo, headSHA, treeSHA, workflowBlobSHA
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

func writeLocalEvidencePolicy(t *testing.T, repo, poolID, sourceID, profileID string) string {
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
				"events":             []string{"push"},
				"workflow_path":      ".github/workflows/ci.yml",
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

func writeLocalEvidenceClassifier(t *testing.T, workflowBlobSHA string) string {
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
      "workflow": ".github/workflows/ci.yml",
      "trigger_events": ["push"],
      "execution_semantics": "EXACT_SOURCE_EVENT",
      "event_semantics": {"push": "EXACT_SOURCE_EVENT"},
      "blob_sha": "__WORKFLOW_BLOB_SHA__"
    }
  ],
  "jobs": [
    {
      "workflow": ".github/workflows/ci.yml",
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

func startFakeGitHubAPI(t *testing.T, owner, repo, headSHA, treeSHA, resolverToken, checksToken string) (*httptest.Server, *fakeGitHubAPI) {
	t.Helper()
	state := &fakeGitHubAPI{}
	repoPrefix := "/repos/" + owner + "/" + repo
	checksPrefix := repoPrefix + "/check-runs"
	listPath := repoPrefix + "/commits/" + headSHA + "/check-runs"
	refPath := repoPrefix + "/git/ref/heads/main"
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
				"ref":    "refs/heads/main",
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

func postLocalEvidenceSignedPush(t *testing.T, url, secret string, payload []byte) (int, []byte) {
	t.Helper()
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write(payload)
	headers := http.Header{}
	headers.Set(githubbridge.HeaderSignature256, "sha256="+hex.EncodeToString(mac.Sum(nil)))
	headers.Set(githubbridge.HeaderEvent, "push")
	headers.Set(githubbridge.HeaderDeliveryID, "local-direct-delivery-1")
	status, body, _ := harness.Request(t, http.MethodPost, url, "", string(payload), headers)
	return status, body
}

func localEvidencePushPayload(t *testing.T, repo, headSHA, treeSHA string) []byte {
	t.Helper()
	payload, err := json.Marshal(map[string]any{
		"ref":    "refs/heads/main",
		"before": strings.Repeat("0", 40),
		"after":  headSHA,
		"repository": map[string]any{
			"full_name":  repo,
			"id":         987654321,
			"visibility": "private",
			"private":    true,
		},
		"head_commit": map[string]any{
			"id":      headSHA,
			"tree_id": treeSHA,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	return payload
}

// TestLocalDirectSourceEvidenceEndToEnd is the artifact/cache-free local
// migration rehearsal: a signed direct push event enters the real bridge
// webhook ingress, the real control plane admits the canonical impact job,
// the real runner materializes and executes the exact git tree, and the real
// bridge projects terminal canonical evidence into additive local/smart-ci
// GitHub evidence without raw logs.
func TestLocalDirectSourceEvidenceEndToEnd(t *testing.T) {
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
	operator := harness.ControlToken(t, key, jwks.URL, "control:read control:write")
	remoteBase, repo, headSHA, treeSHA, workflowBlobSHA := createLocalEvidenceGitRemote(t)
	owner, repoName, ok := strings.Cut(repo, "/")
	if !ok {
		t.Fatalf("repo %q is not owner/repo", repo)
	}

	const resolverToken = "resolver-token"
	const checksToken = "checks-token"
	const webhookSecret = "webhook-secret"
	github, checks := startFakeGitHubAPI(t, owner, repoName, headSHA, treeSHA, resolverToken, checksToken)
	policyPath := writeLocalEvidencePolicy(t, repo, poolID, sourceID, profileID)
	routeInventoryPath := writeLocalEvidenceRouteInventory(t, repo)
	classifierPath := writeLocalEvidenceClassifier(t, workflowBlobSHA)
	secretPath := writeLocalEvidenceSecret(t, "webhook-secret", webhookSecret)
	resolverTokenFile := writeLocalEvidenceSecret(t, "resolver-token", resolverToken)
	webhookURL := startLocalEvidenceWebhook(t, bridgeBin, base, policyPath, secretPath, github.URL, resolverTokenFile, routeInventoryPath, classifierPath, operator)

	status, body := postLocalEvidenceSignedPush(t, webhookURL, webhookSecret, localEvidencePushPayload(t, repo, headSHA, treeSHA))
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
	createdJobID := admissionResult.ControlJobID
	if err := domain.ValidateEntityID(domain.KindJob, createdJobID); err != nil {
		t.Fatalf("admitted job id %q invalid: %v", createdJobID, err)
	}
	wantKey := "github-direct:groeponline/private-evidence:push:refs/heads/main:" + headSHA + ":.github/workflows/ci.yml:test"
	if admissionResult.IdempotencyKey != wantKey {
		t.Fatalf("idempotency key=%q want %q", admissionResult.IdempotencyKey, wantKey)
	}
	checks.mu.Lock()
	resolverCalls := append([]string(nil), checks.resolverCalls...)
	checks.mu.Unlock()
	wantRefCall := "/repos/" + repo + "/git/ref/heads/main"
	wantCommitCall := "/repos/" + repo + "/commits/" + headSHA
	if len(resolverCalls) != 2 || resolverCalls[0] != wantRefCall || resolverCalls[1] != wantCommitCall {
		t.Fatalf("resolver calls=%v want exact ref then commit readback", resolverCalls)
	}

	status, jobBody, _ := harness.Request(t, http.MethodGet, base+"/v1/control/jobs/"+createdJobID, operator, "", nil)
	if status != http.StatusOK {
		t.Fatalf("read admitted job status=%d body=%s", status, jobBody)
	}
	var admittedJob domain.Job
	if err := json.Unmarshal(jobBody, &admittedJob); err != nil {
		t.Fatalf("decode admitted job: %v\n%s", err, jobBody)
	}
	if admittedJob.Impact == nil {
		t.Fatal("admitted job misses canonical impact")
	}
	impact := admittedJob.Impact
	if impact.Repo != repo || impact.HeadSHA != headSHA || impact.TreeSHA != treeSHA || impact.FreshnessRef != "refs/heads/main" || impact.Command != localEvidenceCommand || !impact.UnknownChanges {
		t.Fatalf("canonical impact=%+v", impact)
	}
	if impact.DependencyClosure == nil || len(impact.DependencyClosure) != 0 {
		t.Fatalf("canonical dependency closure lost empty-array shape: %#v", impact.DependencyClosure)
	}
	if impact.SourceEvent == nil || impact.SourceEvent.EventType != "push" || impact.SourceEvent.Ref != "refs/heads/main" || impact.SourceEvent.WorkflowPath != ".github/workflows/ci.yml" || impact.SourceEvent.WorkflowJobID != "test" || impact.SourceEvent.WorkflowBlobSHA != workflowBlobSHA {
		t.Fatalf("canonical source event=%+v", impact.SourceEvent)
	}
	if len(impact.SourceEvent.TriggerEvents) != 1 || impact.SourceEvent.TriggerEvents[0] != "push" || impact.SourceEvent.ExecutionSemantics != "EXACT_SOURCE_EVENT" || impact.SourceEvent.SelectorState != "STATIC" || !impact.SourceEvent.TargetUntrustedEphemeral {
		t.Fatalf("canonical classification evidence=%+v", impact.SourceEvent)
	}
	if impact.SourceEvent.Capabilities == nil || impact.SourceEvent.Capabilities.WritePermissions == nil || impact.SourceEvent.Capabilities.SecretReferences == nil {
		t.Fatalf("canonical capability evidence incomplete: %+v", impact.SourceEvent.Capabilities)
	}

	attemptID := offeredAttemptIDForJob(t, base, operator, createdJobID)
	tokenFile := filepath.Join(t.TempDir(), "node-token")
	nodeToken := harness.ScopedToken(t, key, jwks.URL, systemID, "")
	if err := os.WriteFile(tokenFile, []byte(nodeToken), 0o600); err != nil {
		t.Fatal(err)
	}
	workspaceRoot := filepath.Join(t.TempDir(), "workspaces")
	ctx, cancel := contextWithLocalEvidenceTimeout(t)
	defer cancel()
	runner := exec.CommandContext(ctx, runnerBin,
		"--run-next", "--derive-job-command", "--node-endpoints", "http://127.0.0.1:1,"+base, "--system-id", systemID, "--token-file", tokenFile,
		"--cpu-millis", "100", "--memory-bytes", "67108864", "--disk-bytes", "1073741824", "--available-slots", "1",
		"--heartbeat-interval-ms", "100", "--accept-ttl-ms", "5000", "--running-lease-ttl-ms", "4000",
		"--reaper-interval-ms", "100", "--failover-budget-ms", "100", "--self-fence-margin-ms", "20", "--offline-log-buffer-bytes", "65536", "--node-max-response-bytes", "65536",
		"--workspace-root", workspaceRoot, "--git-base-url", remoteBase, "--repo-materialize-timeout-ms", "1000", "--exec-env-allow", "PATH",
	)
	out, err := runner.CombinedOutput()
	if err != nil {
		t.Fatalf("derived chef-runner err=%v out=%s", err, out)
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
	_ = waitForAttemptLog(t, base, operator, attemptID, "direct-source-e2e-log")
	completion := waitForLocalCompletionEvent(t, base, operator, attemptID)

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
		cmd.Env = append(os.Environ(), "CHEF_AUTH_TOKEN="+operator)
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
	if strings.Contains(text, "direct-source-e2e-log") || strings.Contains(text, checksToken) || strings.Contains(stdout+stderr, checksToken) {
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

func contextWithLocalEvidenceTimeout(t *testing.T) (context.Context, context.CancelFunc) {
	t.Helper()
	return context.WithTimeout(t.Context(), 20*time.Second)
}
