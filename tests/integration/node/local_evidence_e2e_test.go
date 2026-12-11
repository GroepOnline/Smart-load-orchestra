//go:build integration

package node

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	goruntime "runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/tests/integration/harness"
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

func localEvidenceImpact(headSHA, treeSHA, workflowBlobSHA, repo string, observedAt time.Time) *domain.JobImpact {
	return &domain.JobImpact{
		WorkloadID:        "direct-source-local-evidence",
		WorkloadVersion:   "v1",
		Repo:              repo,
		HeadSHA:           headSHA,
		CurrentHeadSHA:    headSHA,
		FreshnessRef:      "refs/heads/main",
		TreeSHA:           treeSHA,
		Command:           "test \"$(cat checked.txt)\" = exact-content && printf 'direct-source-e2e-''log\\n'",
		LockfileDigest:    "sha256:1111111111111111111111111111111111111111111111111111111111111111",
		Platform:          goruntime.GOOS + "/" + goruntime.GOARCH,
		PolicyDigest:      "sha256:2222222222222222222222222222222222222222222222222222222222222222",
		ScanFreshnessSec:  300,
		ScannedAt:         observedAt,
		DependencyClosure: []domain.ImpactDependency{},
		UnknownChanges:    false,
		SourceEvent: &domain.ImpactSourceEvent{
			EventType:                "push",
			Ref:                      "refs/heads/main",
			WorkflowPath:             ".github/workflows/ci.yml",
			WorkflowJobID:            "test",
			WorkflowBlobSHA:          workflowBlobSHA,
			TriggerEvents:            []string{"push"},
			ExecutionSemantics:       "EXACT_SOURCE_EVENT",
			SelectorState:            "STATIC",
			TargetUntrustedEphemeral: true,
			Capabilities: &domain.ImpactWorkflowCapabilities{
				WritePermissions: []string{},
				SecretReferences: []string{},
			},
			FindingCodes:                []string{},
			ClassificationMode:          domain.ImpactWorkflowClassificationMode,
			ClassificationSchemaVersion: domain.ImpactWorkflowClassificationSchemaVersion,
			ClassificationObservedAt:    observedAt,
		},
	}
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

type fakeChecksAPI struct {
	mu           sync.Mutex
	created      []map[string]any
	createBodies []map[string]any
	patched      []map[string]any
}

func startFakeChecksAPI(t *testing.T, owner, repo, headSHA, token string) (*httptest.Server, *fakeChecksAPI) {
	t.Helper()
	state := &fakeChecksAPI{}
	prefix := "/repos/" + owner + "/" + repo + "/check-runs"
	listPath := "/repos/" + owner + "/" + repo + "/commits/" + headSHA + "/check-runs"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+token {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		state.mu.Lock()
		defer state.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == listPath:
			runs := make([]map[string]any, len(state.created))
			copy(runs, state.created)
			_ = json.NewEncoder(w).Encode(map[string]any{"total_count": len(runs), "check_runs": runs})
		case r.Method == http.MethodPost && r.URL.Path == prefix:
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
		case r.Method == http.MethodPatch && strings.HasPrefix(r.URL.Path, prefix+"/"):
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

// TestLocalDirectSourceEvidenceEndToEnd is the artifact/cache-free local
// migration rehearsal: a canonical direct-source impact job is admitted to the
// real control plane, the real runner materializes the exact git tree and
// executes it, and the real bridge projects the resulting terminal canonical
// event into additive local/smart-ci GitHub evidence without raw logs.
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
	impact := localEvidenceImpact(headSHA, treeSHA, workflowBlobSHA, repo, time.Now().UTC())
	admission := map[string]any{
		"tenant_id":       "m4-integration",
		"pool_id":         poolID,
		"source_id":       sourceID,
		"profile_id":      profileID,
		"priority":        1,
		"trust_tier":      "untrusted_ephemeral_ci",
		"handoff_mode":    "jit_ephemeral",
		"estimated_units": 1,
		"idempotency_key": "local-direct-source-e2e",
		"impact":          impact,
	}
	payload, err := json.Marshal(admission)
	if err != nil {
		t.Fatal(err)
	}
	status, body, _ := harness.Request(t, http.MethodPost, base+"/v1/control/jobs", operator, string(payload), http.Header{"Idempotency-Key": {"create-local-direct-source-e2e"}})
	if status != http.StatusCreated {
		t.Fatalf("create direct-source impact job status=%d body=%s", status, body)
	}
	var createdJob struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(body, &createdJob); err != nil || createdJob.ID == "" {
		t.Fatalf("decode direct-source job id err=%v body=%s", err, body)
	}
	attemptID := offeredAttemptIDForJob(t, base, operator, createdJob.ID)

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

	const checksToken = "checks-token"
	owner, repoName, ok := strings.Cut(repo, "/")
	if !ok {
		t.Fatalf("repo %q is not owner/repo", repo)
	}
	github, checks := startFakeChecksAPI(t, owner, repoName, headSHA, checksToken)
	githubTokenFile := filepath.Join(t.TempDir(), "github-token")
	if err := os.WriteFile(githubTokenFile, []byte(checksToken+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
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
	if createdRun["name"] != "local/smart-ci" || createdRun["head_sha"] != headSHA || createdRun["external_id"] != "smart-local-ci:v1:"+createdJob.ID+":"+attemptID {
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
	for _, required := range []string{headSHA, treeSHA, eventDigest, createdJob.ID, attemptID, systemID, poolID, profileID} {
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
