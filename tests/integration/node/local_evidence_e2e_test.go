//go:build integration

package node

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"net/http"
	"net/http/cgi"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	goruntime "runtime"
	"slices"
	"strconv"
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

const localEvidenceCommand = "export SMART_STEP_LEAK=1; test \"$CI\" = true; test \"$SMART_PORTABLE_GLOBAL\" = workflow; test \"$SMART_PORTABLE_JOB\" = job; test \"$(cat checked.txt)\" = exact-content"
const localEvidenceSecondaryRepositoryID int64 = 1322419725

type localEvidenceScenario struct {
	eventType            string
	branch               string
	workflowFile         string
	workflowJobID        string
	command              string
	secondRun            string
	expectedExitCode     int
	executionSemantics   string
	sourceIdentity       string
	sourceEventRef       string
	pullNumber           int
	baseRef              string
	controlTimeout       string
	executionTimeoutSec  int64
	toolchainNode        bool
	toolchainRust        bool
	toolchainGoMod       bool
	toolchainUV          bool
	checkoutFullHistory  bool
	secondaryCheckout    bool
	secondaryCheckoutSHA string
	expectIncompleteLogs bool
}

func (s localEvidenceScenario) workflowPath() string {
	return ".github/workflows/" + s.workflowFile
}

func (s localEvidenceScenario) jobID() string {
	if s.workflowJobID != "" {
		return s.workflowJobID
	}
	return "test"
}

func (s localEvidenceScenario) discoveryControlTimeout() string {
	if s.controlTimeout != "" {
		return s.controlTimeout
	}
	return "5s"
}

func (s localEvidenceScenario) pullBaseRef() string {
	if s.baseRef != "" {
		return s.baseRef
	}
	return "main"
}

func (s localEvidenceScenario) executionCommand() string {
	if s.command != "" {
		return s.command
	}
	return localEvidenceCommand
}

func (s localEvidenceScenario) secondStepScript() string {
	if s.secondRun != "" {
		return s.secondRun
	}
	return "test -z \"${SMART_STEP_LEAK+x}\"\nprintf 'direct-source-e2e-''log\\n'"
}

func (s localEvidenceScenario) expectedLogMarker() string {
	if s.expectedExitCode != 0 {
		return "direct-source-failing-step"
	}
	return "direct-source-e2e-log"
}

func localEvidencePushScenario() localEvidenceScenario {
	return localEvidenceScenario{
		eventType:           "push",
		branch:              "main",
		workflowFile:        "ci.yml",
		executionSemantics:  "EXACT_SOURCE_EVENT",
		sourceIdentity:      "refs/heads/main",
		sourceEventRef:      "refs/heads/main",
		executionTimeoutSec: 60,
	}
}

func localEvidencePullRequestScenario() localEvidenceScenario {
	return localEvidenceScenario{
		eventType:           "pull_request",
		branch:              "feature",
		workflowFile:        "pr.yml",
		executionSemantics:  "CANDIDATE_MERGE_EVENT",
		sourceIdentity:      "pull/7",
		sourceEventRef:      "feature",
		pullNumber:          7,
		executionTimeoutSec: 60,
	}
}

func localEvidenceMergeGroupScenario() localEvidenceScenario {
	queueBranch := "gh-readonly-queue/main/pr-7-3333333333333333333333333333333333333333"
	queueRef := "refs/heads/" + queueBranch
	return localEvidenceScenario{
		eventType:           "merge_group",
		branch:              queueBranch,
		workflowFile:        "merge-group.yml",
		executionSemantics:  "EXACT_SOURCE_EVENT",
		sourceIdentity:      queueRef,
		sourceEventRef:      queueRef,
		baseRef:             "main",
		executionTimeoutSec: 60,
	}
}

const localEvidenceRepositoryID int64 = 987654321

func localEvidenceIdempotencyKey(repo string, scenario localEvidenceScenario, headSHA string) string {
	return fmt.Sprintf("github-direct:%s:%d:%s:%s:%s:%s:%s", strings.ToLower(repo), localEvidenceRepositoryID, scenario.eventType, scenario.sourceIdentity, headSHA, scenario.workflowPath(), scenario.jobID())
}

func redactLocalEvidenceSecretMaterial(text string, secrets ...string) string {
	for _, secret := range secrets {
		if secret == "" {
			continue
		}
		text = strings.ReplaceAll(text, secret, "[REDACTED]")
		basic := base64.StdEncoding.EncodeToString([]byte("x-access-token:" + secret))
		text = strings.ReplaceAll(text, basic, "[REDACTED]")
	}
	return text
}

func validLiveEvidenceSHA(value string) bool {
	if len(value) != 40 || strings.ToLower(value) != value {
		return false
	}
	_, err := hex.DecodeString(value)
	return err == nil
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

func localEvidenceWorkflowYAML(scenario localEvidenceScenario) []byte {
	return localEvidenceWorkflowYAMLWithTrigger(scenario, "on: ["+scenario.eventType+"]")
}

func localEvidenceWorkflowYAMLWithTrigger(scenario localEvidenceScenario, trigger string) []byte {
	secondStep := strings.ReplaceAll(scenario.secondStepScript(), "\n", "\n          ")
	timeout := ""
	if scenario.executionTimeoutSec != 0 {
		timeout = fmt.Sprintf("    timeout-minutes: %d\n", scenario.executionTimeoutSec/60)
	}
	toolchain := ""
	if scenario.toolchainNode {
		toolchain = "      - uses: actions/setup-node@49933ea5288caeca8642d1e84afbd3f7d6820020\n        with:\n          node-version: 22\n"
	}
	if scenario.toolchainRust {
		toolchain += "      - uses: dtolnay/rust-toolchain@39008827e6b4319a349e9a42dfc90579dd25f1ca\n        with:\n          toolchain: 1.98.0\n          components: rustfmt, clippy\n"
	}
	if scenario.toolchainGoMod {
		toolchain += "      - uses: actions/setup-go@40f1582b2485089dde7abd97c1529aa768e1baff\n        with:\n          go-version-file: go.mod\n          cache: false\n"
	}
	if scenario.toolchainUV {
		toolchain += "      - uses: astral-sh/setup-uv@36300bab3f61b84e19f32b6bd26b7897f3c7e951\n        with:\n          version: '0.13.15'\n          enable-cache: false\n"
	}
	checkoutDepth := ""
	if scenario.checkoutFullHistory {
		checkoutDepth = "          fetch-depth: 0\n"
	}
	secondary := ""
	if scenario.secondaryCheckout {
		secondary = "      - name: Checkout pinned design-system validator\n        uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1\n        with:\n          repository: GroepOnline/design-system\n          ref: " + scenario.secondaryCheckoutSHA + "\n          path: .design-system-validator\n          persist-credentials: false\n"
	}
	return []byte("name: local-evidence\n" + trigger + "\nconcurrency:\n  group: ${{ github.workflow }}-${{ github.event.pull_request.number || github.ref }}\n  cancel-in-progress: ${{ github.event_name == 'pull_request' }}\nenv:\n  SMART_PORTABLE_GLOBAL: workflow\njobs:\n  test:\n    env:\n      SMART_PORTABLE_JOB: job\n    runs-on: chefgroep-ci-oci\n" + timeout + "    steps:\n      - uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1\n        with:\n          persist-credentials: false\n" + checkoutDepth + toolchain + secondary + "      - run: >-\n          " + scenario.executionCommand() + "\n      - name: isolated second step\n        run: |\n          " + secondStep + "\n      - name: explicit bash working-directory evidence\n        run: test \"$(cat checked.txt)\" = nested-content\n        working-directory: pkg\n        shell: bash\n")
}

func localEvidenceGitBlobSHA(content []byte) string {
	sum := sha1.Sum(append([]byte(fmt.Sprintf("blob %d\x00", len(content))), content...))
	return fmt.Sprintf("%x", sum)
}

func localEvidenceGoMod() []byte {
	return []byte("module example.com/local-evidence\n\ngo 1.23.0\n")
}

func localEvidenceWorkflowBindingVariant(scenario localEvidenceScenario, command, suffix string) []byte {
	return []byte("name: local-evidence\non: [" + scenario.eventType + "]\njobs:\n  test:\n    runs-on: chefgroep-ci-oci\n    steps:\n      - run: >-\n          " + command + "\n" + suffix)
}

func rewriteLocalEvidenceClassifierBlob(t *testing.T, path, oldSHA, newSHA string) {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Count(string(raw), oldSHA) != 1 {
		t.Fatalf("classifier blob %q does not occur exactly once", oldSHA)
	}
	updated := strings.Replace(string(raw), oldSHA, newSHA, 1)
	if err := os.WriteFile(path, []byte(updated), 0o700); err != nil {
		t.Fatal(err)
	}
}

type localEvidenceGitFixture struct {
	remoteBase           string
	repo                 string
	headSHA              string
	treeSHA              string
	workflow             []byte
	workflowBlobSHA      string
	secondarySHA         string
	secondaryTreeSHA     string
	caFile               string
	baseSHA              string
	candidateSHA         string
	mergeSHA             string
	mergeTreeSHA         string
	mergeWorkflowBlobSHA string
	mergeWorkflow        []byte
}

func (fixture localEvidenceGitFixture) executionHeadSHA(scenario localEvidenceScenario) string {
	if scenario.eventType == "pull_request" {
		return fixture.mergeSHA
	}
	return fixture.headSHA
}

func (fixture localEvidenceGitFixture) executionTreeSHA(scenario localEvidenceScenario) string {
	if scenario.eventType == "pull_request" {
		return fixture.mergeTreeSHA
	}
	return fixture.treeSHA
}

func (fixture localEvidenceGitFixture) executionWorkflowBlobSHA(scenario localEvidenceScenario) string {
	if scenario.eventType == "pull_request" {
		return fixture.mergeWorkflowBlobSHA
	}
	return fixture.workflowBlobSHA
}

func (fixture localEvidenceGitFixture) executionWorkflow(scenario localEvidenceScenario, fallback []byte) []byte {
	if scenario.eventType == "pull_request" && len(fixture.mergeWorkflow) != 0 {
		return fixture.mergeWorkflow
	}
	return fallback
}

func addLocalEvidenceFixtureFiles(t *testing.T, src string, scenario localEvidenceScenario) {
	t.Helper()
	args := []string{"add", "checked.txt", "pkg/checked.txt", scenario.workflowPath()}
	if scenario.toolchainGoMod {
		args = append(args, "go.mod")
	}
	runLocalEvidenceGit(t, src, args...)
}

func createLocalEvidenceSecondaryGitRemote(t *testing.T, root string) (sha, tree string) {
	t.Helper()
	src := filepath.Join(root, "secondary-src")
	target := filepath.Join(src, "scripts", "validate-consumer-contract.py")
	if err := os.MkdirAll(filepath.Dir(target), 0o700); err != nil {
		t.Fatal(err)
	}
	runLocalEvidenceGit(t, src, "init", "--quiet")
	if err := os.WriteFile(target, []byte("validator\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	runLocalEvidenceGit(t, src, "add", "scripts/validate-consumer-contract.py")
	runLocalEvidenceGit(t, src, "commit", "--quiet", "-m", "validator fixture")
	runLocalEvidenceGit(t, src, "branch", "-M", "main")
	sha = runLocalEvidenceGit(t, src, "rev-parse", "HEAD")
	tree = runLocalEvidenceGit(t, src, "rev-parse", "HEAD^{tree}")
	remote := filepath.Join(root, "remotes", "GroepOnline", "design-system")
	if err := os.MkdirAll(filepath.Dir(remote), 0o700); err != nil {
		t.Fatal(err)
	}
	runLocalEvidenceGit(t, root, "clone", "--quiet", "--bare", src, remote)
	return sha, tree
}

func createLocalEvidenceGitRemote(t *testing.T, scenario localEvidenceScenario, gitToken string) localEvidenceGitFixture {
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
	fixture := localEvidenceGitFixture{repo: "GroepOnline/private-evidence"}
	if scenario.secondaryCheckout {
		fixture.secondarySHA, fixture.secondaryTreeSHA = createLocalEvidenceSecondaryGitRemote(t, root)
		scenario.secondaryCheckoutSHA = fixture.secondarySHA
	}
	writeEvidenceFiles := func() {
		t.Helper()
		if err := os.WriteFile(filepath.Join(src, "checked.txt"), []byte("exact-content\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Join(src, "pkg"), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(src, "pkg", "checked.txt"), []byte("nested-content\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		workflow := localEvidenceWorkflowYAML(scenario)
		fixture.workflow = append([]byte(nil), workflow...)
		if err := os.WriteFile(filepath.Join(src, ".github", "workflows", scenario.workflowFile), workflow, 0o600); err != nil {
			t.Fatal(err)
		}
		if scenario.toolchainGoMod {
			if err := os.WriteFile(filepath.Join(src, "go.mod"), localEvidenceGoMod(), 0o600); err != nil {
				t.Fatal(err)
			}
		}
	}
	switch scenario.eventType {
	case "merge_group":
		if err := os.WriteFile(filepath.Join(src, "base.txt"), []byte("base\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		runLocalEvidenceGit(t, src, "add", "base.txt")
		runLocalEvidenceGit(t, src, "commit", "--quiet", "-m", "merge queue base fixture")
		runLocalEvidenceGit(t, src, "branch", "-M", scenario.pullBaseRef())
		runLocalEvidenceGit(t, src, "checkout", "--quiet", "-b", "feature")
		writeEvidenceFiles()
		addLocalEvidenceFixtureFiles(t, src, scenario)
		runLocalEvidenceGit(t, src, "commit", "--quiet", "-m", "merge queue candidate fixture")
		fixture.candidateSHA = runLocalEvidenceGit(t, src, "rev-parse", "HEAD")

		runLocalEvidenceGit(t, src, "checkout", "--quiet", scenario.pullBaseRef())
		if err := os.WriteFile(filepath.Join(src, "base-only.txt"), []byte("base moved\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		runLocalEvidenceGit(t, src, "add", "base-only.txt")
		runLocalEvidenceGit(t, src, "commit", "--quiet", "-m", "move merge queue base fixture")
		fixture.baseSHA = runLocalEvidenceGit(t, src, "rev-parse", "HEAD")
		runLocalEvidenceGit(t, src, "merge", "--no-ff", "--no-commit", "feature")
		runLocalEvidenceGit(t, src, "commit", "--quiet", "-m", "exact merge group fixture")
		fixture.headSHA = runLocalEvidenceGit(t, src, "rev-parse", "HEAD")
		fixture.treeSHA = runLocalEvidenceGit(t, src, "rev-parse", "HEAD^{tree}")
		fixture.workflowBlobSHA = runLocalEvidenceGit(t, src, "rev-parse", "HEAD:"+scenario.workflowPath())
		runLocalEvidenceGit(t, src, "update-ref", "refs/heads/"+scenario.branch, fixture.headSHA)
	case "pull_request":
		if err := os.WriteFile(filepath.Join(src, "base.txt"), []byte("base\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		runLocalEvidenceGit(t, src, "add", "base.txt")
		runLocalEvidenceGit(t, src, "commit", "--quiet", "-m", "base evidence fixture")
		runLocalEvidenceGit(t, src, "branch", "-M", scenario.pullBaseRef())
		runLocalEvidenceGit(t, src, "checkout", "--quiet", "-b", scenario.branch)
		writeEvidenceFiles()
		addLocalEvidenceFixtureFiles(t, src, scenario)
		runLocalEvidenceGit(t, src, "commit", "--quiet", "-m", "candidate evidence fixture")
		fixture.headSHA = runLocalEvidenceGit(t, src, "rev-parse", "HEAD")
		fixture.treeSHA = runLocalEvidenceGit(t, src, "rev-parse", "HEAD^{tree}")
		fixture.workflowBlobSHA = runLocalEvidenceGit(t, src, "rev-parse", "HEAD:"+scenario.workflowPath())

		runLocalEvidenceGit(t, src, "checkout", "--quiet", scenario.pullBaseRef())
		if err := os.WriteFile(filepath.Join(src, "base-only.txt"), []byte("base moved\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		runLocalEvidenceGit(t, src, "add", "base-only.txt")
		runLocalEvidenceGit(t, src, "commit", "--quiet", "-m", "move base evidence fixture")
		fixture.baseSHA = runLocalEvidenceGit(t, src, "rev-parse", "HEAD")
		runLocalEvidenceGit(t, src, "merge", "--no-ff", "--no-commit", scenario.branch)
		mergeWorkflow := append([]byte(nil), localEvidenceWorkflowYAML(scenario)...)
		mergeWorkflow = append(mergeWorkflow, "# exact merge-commit workflow identity\n"...)
		if err := os.WriteFile(filepath.Join(src, ".github", "workflows", scenario.workflowFile), mergeWorkflow, 0o600); err != nil {
			t.Fatal(err)
		}
		runLocalEvidenceGit(t, src, "add", scenario.workflowPath())
		runLocalEvidenceGit(t, src, "commit", "--quiet", "-m", "exact pull merge fixture")
		fixture.mergeSHA = runLocalEvidenceGit(t, src, "rev-parse", "HEAD")
		fixture.mergeTreeSHA = runLocalEvidenceGit(t, src, "rev-parse", "HEAD^{tree}")
		fixture.mergeWorkflowBlobSHA = runLocalEvidenceGit(t, src, "rev-parse", "HEAD:"+scenario.workflowPath())
		runLocalEvidenceGit(t, src, "update-ref", "refs/pull/"+strconv.Itoa(scenario.pullNumber)+"/merge", fixture.mergeSHA)
		fixture.mergeWorkflow = mergeWorkflow
	default:
		writeEvidenceFiles()
		addLocalEvidenceFixtureFiles(t, src, scenario)
		runLocalEvidenceGit(t, src, "commit", "--quiet", "-m", "exact evidence fixture")
		runLocalEvidenceGit(t, src, "branch", "-M", scenario.branch)
		fixture.headSHA = runLocalEvidenceGit(t, src, "rev-parse", "HEAD")
		fixture.treeSHA = runLocalEvidenceGit(t, src, "rev-parse", "HEAD^{tree}")
		fixture.workflowBlobSHA = runLocalEvidenceGit(t, src, "rev-parse", "HEAD:"+scenario.workflowPath())
	}
	remote := filepath.Join(root, "remotes", "GroepOnline", "private-evidence")
	if err := os.MkdirAll(filepath.Dir(remote), 0o700); err != nil {
		t.Fatal(err)
	}
	runLocalEvidenceGit(t, root, "clone", "--quiet", "--mirror", src, remote)
	fixture.remoteBase, fixture.caFile = startLocalEvidenceAuthenticatedGitHTTP(t, filepath.Join(root, "remotes"), gitToken)
	return fixture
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
		publicSecondary := r.URL.Path == "/GroepOnline/design-system" || strings.HasPrefix(r.URL.Path, "/GroepOnline/design-system/")
		if publicSecondary && r.Header.Get("Authorization") != "" {
			http.Error(w, "public secondary checkout must be credentialless", http.StatusForbidden)
			return
		}
		scheme, encoded, ok := strings.Cut(r.Header.Get("Authorization"), " ")
		if !publicSecondary && (!ok || !strings.EqualFold(scheme, "basic") || encoded != wantBasic) {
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
				"job_id":             scenario.jobID(),
				"evidence_scope":     "artifact_cache_free_local",
				"workload_id":        "direct-source-local-evidence",
				"workload_version":   "v1",
				"command":            scenario.executionCommand(),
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
    "publish evidence only as distinct local/* check-runs for the exact head/tree, never as replacement required checks",
    "resolve GitHub event-specific workflow selection before execution; pull_request_target uses trusted-base workflow semantics and is never ordinary candidate execution"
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
      "job": "__JOB_ID__",
      "shape": "JOB",
      "selector_state": "STATIC",
      "selectors": [{"group": null, "labels": ["chefgroep-ci-oci"]}],
      "target_untrusted_ephemeral": true,
      "capabilities": {
        "write_permissions": [],
        "permission_resolution": "JOB_EXPLICIT",
        "permission_scope_unknown": false,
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
	script = strings.ReplaceAll(script, "__JOB_ID__", scenario.jobID())
	script = strings.ReplaceAll(script, "__WORKFLOW_PATH__", scenario.workflowPath())
	script = strings.ReplaceAll(script, "__EVENT_TYPE__", scenario.eventType)
	script = strings.ReplaceAll(script, "__EXECUTION_SEMANTICS__", scenario.executionSemantics)
	path := filepath.Join(t.TempDir(), "classifier-wrapper")
	if err := os.WriteFile(path, []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	return path
}

func localCompletionEventTimeout(t *testing.T) time.Duration {
	t.Helper()
	const (
		baseTimeout = 5 * time.Second
		maxTimeout  = 30 * time.Second
	)
	scale := 3
	if os.Getenv("CI") == "true" || os.Getenv("GITHUB_ACTIONS") == "true" {
		scale = 4
	}
	timeout := min(baseTimeout*time.Duration(scale), maxTimeout)
	if testDeadline, ok := t.Deadline(); ok {
		if remaining := time.Until(testDeadline) - time.Second; remaining > 0 && remaining < timeout {
			timeout = remaining
		}
	}
	return timeout
}

func waitForLocalCompletionEvent(t *testing.T, base, operator, attemptID string) domain.Event {
	t.Helper()
	deadline := time.Now().Add(localCompletionEventTimeout(t))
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
		case <-time.After(10 * time.Second):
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
	deadline := time.Now().Add(15 * time.Second)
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

func liveEvidenceEnvDefault(name, fallback string) string {
	if value := os.Getenv(name); value != "" {
		return value
	}
	return fallback
}

func liveEvidenceEnvPositiveInt(t *testing.T, name string, fallback int) int {
	t.Helper()
	raw := os.Getenv(name)
	if raw == "" {
		return fallback
	}
	value, err := strconv.Atoi(raw)
	if err != nil || value <= 0 {
		t.Fatalf("%s must be a positive integer millisecond value: %q", name, raw)
	}
	return value
}

func liveEvidenceStringListJSON(t *testing.T, name string, fallback []string, maxLen int) []string {
	t.Helper()
	raw := os.Getenv(name)
	if raw == "" {
		return fallback
	}
	var values []string
	if err := json.Unmarshal([]byte(raw), &values); err != nil || len(values) == 0 || len(values) > 20 {
		t.Fatalf("%s must be a bounded JSON string array: %v", name, err)
	}
	for _, value := range values {
		if value == "" || len(value) > maxLen || strings.ContainsRune(value, '\x00') {
			t.Fatalf("%s contains an invalid value %q", name, value)
		}
	}
	return values
}

func liveEvidenceCommandParts(t *testing.T, fallback []string) []string {
	t.Helper()
	return liveEvidenceStringListJSON(t, "SMART_LIVE_COMMAND_PARTS_JSON", fallback, 512)
}

func liveEvidenceOptionalBool(t *testing.T, name string) *bool {
	t.Helper()
	raw := os.Getenv(name)
	if raw == "" {
		return nil
	}
	value, err := strconv.ParseBool(raw)
	if err != nil {
		t.Fatalf("%s must be a boolean: %q", name, raw)
	}
	return &value
}

func probeLiveNode22Version(t *testing.T) string {
	t.Helper()
	out, err := exec.Command("node", "--version").Output()
	if err != nil {
		t.Fatalf("probe live node toolchain: %v", err)
	}
	version := strings.TrimPrefix(strings.TrimSpace(string(out)), "v")
	if !domain.ToolchainVersionSatisfies("22", version) {
		t.Fatalf("live node probe output %q does not satisfy exact major version 22", strings.TrimSpace(string(out)))
	}
	return version
}

func resolveLivePullRequestMergeEvidence(t *testing.T, repo, resolverTokenFile string, pullNumber int, baseSHA, candidateHeadSHA, workflowPath string) (mergeSHA, mergeTreeSHA, workflowBlobSHA string) {
	t.Helper()
	tokenBytes, err := os.ReadFile(resolverTokenFile)
	if err != nil {
		t.Fatalf("read live resolver token file: %v", err)
	}
	token := strings.TrimSpace(string(tokenBytes))
	if token == "" {
		t.Fatal("live resolver token file is empty")
	}
	client, err := githubbridge.NewChecksClient("https://api.github.com", token, "smart-live-local-evidence", 15*time.Second)
	if err != nil {
		t.Fatalf("construct live GitHub resolver: %v", err)
	}
	owner, repoName, ok := strings.Cut(repo, "/")
	if !ok {
		t.Fatalf("live repo %q is not owner/repo", repo)
	}
	mergeRef := "refs/pull/" + strconv.Itoa(pullNumber) + "/merge"
	mergeSHA, err = client.GetRefHead(t.Context(), owner, repoName, mergeRef)
	if err != nil {
		t.Fatalf("resolve live pull merge ref: %v", err)
	}
	parents, err := client.GetCommitParents(t.Context(), owner, repoName, mergeSHA)
	if err != nil {
		t.Fatalf("resolve live pull merge parents: %v", err)
	}
	if len(parents) != 2 || parents[0] != baseSHA || parents[1] != candidateHeadSHA {
		t.Fatalf("live pull merge parents do not exactly bind base/candidate provenance")
	}
	mergeTreeSHA, err = client.GetCommitTree(t.Context(), owner, repoName, mergeSHA)
	if err != nil {
		t.Fatalf("resolve live pull merge tree: %v", err)
	}
	_, workflowBlobSHA, err = client.GetFileContent(t.Context(), owner, repoName, workflowPath, mergeSHA)
	if err != nil {
		t.Fatalf("resolve live merge workflow blob: %v", err)
	}
	return mergeSHA, mergeTreeSHA, workflowBlobSHA
}

// TestLivePrivateGitHubDiscoveryEvidenceEndToEnd is an opt-in live-network
// rehearsal. It uses a caller-provided least-privilege token file for the real
// private GitHub API and git remote, while evidence publication remains
// projected to the bounded fake Checks API so the rehearsal performs no GitHub
// mutation. The harness supplies exact current candidate head/tree identity in
// the environment; this test re-resolves the exact pull merge commit, parents,
// tree and workflow blob through the authenticated API before execution.
// SMART_LIVE_* overrides select the exact workflow/job/command and expected
// trigger, concurrency and toolchain evidence; the defaults preserve the
// original chefgroep-auth rehearsal.
func TestLivePrivateGitHubDiscoveryEvidenceEndToEnd(t *testing.T) {
	if os.Getenv("SMART_LIVE_PRIVATE_GITHUB_E2E") != "1" {
		t.Skip("live private GitHub evidence rehearsal is opt-in")
	}
	required := []string{
		"SMART_LIVE_GITHUB_TOKEN_FILE",
		"SMART_LIVE_GITHUB_RESOLVER_TOKEN_FILE",
		"SMART_LIVE_GITHUB_REPO",
		"SMART_LIVE_GITHUB_BRANCH",
		"SMART_LIVE_GITHUB_PULL_NUMBER",
		"SMART_LIVE_GITHUB_BASE_REF",
		"SMART_LIVE_GITHUB_BASE_SHA",
		"SMART_LIVE_GITHUB_DRAFT",
		"SMART_LIVE_GITHUB_HEAD_SHA",
		"SMART_LIVE_GITHUB_TREE_SHA",
	}
	missing := make([]string, 0)
	for _, name := range required {
		if os.Getenv(name) == "" {
			missing = append(missing, name)
		}
	}
	if len(missing) != 0 {
		t.Skipf("live private GitHub metadata incomplete: %s", strings.Join(missing, ","))
	}
	tokenFile := os.Getenv("SMART_LIVE_GITHUB_TOKEN_FILE")
	resolverTokenFile := os.Getenv("SMART_LIVE_GITHUB_RESOLVER_TOKEN_FILE")
	repo := os.Getenv("SMART_LIVE_GITHUB_REPO")
	branch := os.Getenv("SMART_LIVE_GITHUB_BRANCH")
	headSHA := os.Getenv("SMART_LIVE_GITHUB_HEAD_SHA")
	treeSHA := os.Getenv("SMART_LIVE_GITHUB_TREE_SHA")
	pullNumber, err := strconv.Atoi(os.Getenv("SMART_LIVE_GITHUB_PULL_NUMBER"))
	if err != nil || pullNumber <= 0 {
		t.Fatalf("SMART_LIVE_GITHUB_PULL_NUMBER is not positive: %q err=%v", os.Getenv("SMART_LIVE_GITHUB_PULL_NUMBER"), err)
	}
	if !validLiveEvidenceSHA(headSHA) || !validLiveEvidenceSHA(treeSHA) {
		t.Fatal("live candidate head/tree identity must be lowercase 40-character hex")
	}
	owner, repoName, ok := strings.Cut(repo, "/")
	if !ok || owner == "" || repoName == "" || strings.ContainsAny(branch, "\x00\r\n") {
		t.Fatalf("live repo/branch metadata invalid repo=%q branch=%q", repo, branch)
	}
	gitTokenBytes, err := os.ReadFile(tokenFile)
	if err != nil {
		t.Fatalf("read live GitHub token file: %v", err)
	}
	gitToken := strings.TrimSpace(string(gitTokenBytes))
	if gitToken == "" {
		t.Fatal("live GitHub token file is empty")
	}

	scenario := localEvidenceScenario{
		eventType:          "pull_request",
		branch:             branch,
		workflowFile:       liveEvidenceEnvDefault("SMART_LIVE_WORKFLOW_FILE", "ui-slop-gate.yml"),
		workflowJobID:      liveEvidenceEnvDefault("SMART_LIVE_WORKFLOW_JOB_ID", "ui-slop-gate"),
		command:            liveEvidenceEnvDefault("SMART_LIVE_COMMAND", "python3 -m unittest tests/test_check_ui_slop.py -v"),
		executionSemantics: "CANDIDATE_MERGE_EVENT",
		sourceIdentity:     "pull/" + strconv.Itoa(pullNumber),
		sourceEventRef:     branch,
		pullNumber:         pullNumber,
		baseRef:            os.Getenv("SMART_LIVE_GITHUB_BASE_REF"),
		controlTimeout:     liveEvidenceEnvDefault("SMART_LIVE_CONTROL_TIMEOUT", "90s"),
		toolchainNode:      os.Getenv("SMART_LIVE_TOOLCHAIN_NODE") == "true",
	}
	acceptLeaseMS := liveEvidenceEnvPositiveInt(t, "SMART_LIVE_ACCEPT_LEASE_MS", 45000)
	runningLeaseMS := liveEvidenceEnvPositiveInt(t, "SMART_LIVE_RUNNING_LEASE_MS", 60000)
	materializeMS := liveEvidenceEnvPositiveInt(t, "SMART_LIVE_MATERIALIZE_MS", 10000)
	nodeVersion := "22.23.2"
	if scenario.toolchainNode {
		nodeVersion = probeLiveNode22Version(t)
	}
	runnerBin := harness.BuildRunner(t)
	bridgeBin := harness.BuildBridge(t)
	valkeyAddr := startValkey(t)
	jwks, key, _ := harness.StartJWKS(t)
	poolID, systemID, profileID, sourceID := seedRuntimeEntitiesWithTimingAndNode(t, valkeyAddr, int64(acceptLeaseMS), int64(runningLeaseMS), nodeVersion)
	brokerURL, brokerSecret := startFakeGitHubAppBroker(t, gitToken)
	base := harness.StartControlPlanesWithEnv(t, valkeyAddr, jwks.URL, jwks.URL+"/jwks.json", "", "control,node,telemetry", map[string]string{
		"CHEF_ACCEPT_TTL_MS":         strconv.Itoa(acceptLeaseMS),
		"CHEF_RUNNING_LEASE_TTL_MS":  strconv.Itoa(runningLeaseMS),
		"CHEF_REAPER_INTERVAL_MS":    "100",
		"CHEF_HEARTBEAT_INTERVAL_MS": "100",
		"CHEF_FAILOVER_BUDGET_MS":    "100",
		"CHEF_SELF_FENCE_MARGIN_MS":  "20",
		"CHEF_GITHUB_API_BASE_URL":   brokerURL,
		"CHEF_TEST_GH_APP_SECRET":    brokerSecret,
		"CHEF_CREDENTIAL_LEDGER_KEY": "0102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f20",
	})
	controlReader := harness.ControlToken(t, key, jwks.URL, "control:read")
	controlEvidence := harness.ControlToken(t, key, jwks.URL, "control:read control:lease:worker")
	controlWriter := harness.ControlToken(t, key, jwks.URL, "control:write")
	const checksToken = "live-local-checks-token"
	const unusedResolverToken = "unused-local-resolver-token"
	github, checks := startFakeGitHubAPI(t, owner, repoName, branch, headSHA, treeSHA, unusedResolverToken, checksToken)
	policyPath := writeLocalEvidencePolicy(t, scenario, repo, poolID, sourceID, profileID)
	routeInventoryPath := os.Getenv("SMART_LIVE_ROUTE_INVENTORY")
	classifierPath := os.Getenv("SMART_LIVE_CLASSIFIER_COMMAND")
	if routeInventoryPath == "" || classifierPath == "" {
		t.Skip("SMART_LIVE_ROUTE_INVENTORY and SMART_LIVE_CLASSIFIER_COMMAND must name the pinned ci-runners contracts for live evidence")
	}
	executionHeadSHA, executionTreeSHA, executionWorkflowBlobSHA := resolveLivePullRequestMergeEvidence(t, repo, resolverTokenFile, pullNumber, os.Getenv("SMART_LIVE_GITHUB_BASE_SHA"), headSHA, scenario.workflowPath())
	createdJobID := runLocalEvidenceDiscoveryAdmission(t, scenario, bridgeBin, base, controlReader, controlWriter, policyPath, "https://api.github.com", resolverTokenFile, routeInventoryPath, classifierPath, repo, headSHA, treeSHA, executionHeadSHA)
	nodeToken := harness.ScopedToken(t, key, jwks.URL, systemID, "")
	proveLocalEvidenceExecution(t, localEvidenceExecutionInput{
		scenario:          scenario,
		runnerBin:         runnerBin,
		bridgeBin:         bridgeBin,
		base:              base,
		controlReader:     controlReader,
		controlEvidence:   controlEvidence,
		controlWriter:     controlWriter,
		createdJobID:      createdJobID,
		systemID:          systemID,
		poolID:            poolID,
		profileID:         profileID,
		repo:              repo,
		headSHA:           executionHeadSHA,
		treeSHA:           executionTreeSHA,
		workflowBlobSHA:   executionWorkflowBlobSHA,
		remoteBase:        "https://github.com",
		gitToken:          gitToken,
		caRequired:        false,
		acceptLeaseMS:     acceptLeaseMS,
		runningLeaseMS:    runningLeaseMS,
		materializeMS:     materializeMS,
		probeFile:         liveEvidenceEnvDefault("SMART_LIVE_PROBE_FILE", "tests/test_check_ui_slop.py"),
		logMarker:         liveEvidenceEnvDefault("SMART_LIVE_LOG_MARKER", "OK"),
		commandParts:      liveEvidenceCommandParts(t, []string{scenario.executionCommand(), "scripts/check-ui-slop.py --format github"}),
		triggerEvents:     liveEvidenceStringListJSON(t, "SMART_LIVE_TRIGGER_EVENTS_JSON", []string{scenario.eventType}, 64),
		concurrencyGroup:  os.Getenv("SMART_LIVE_CONCURRENCY_GROUP"),
		concurrencyCancel: liveEvidenceOptionalBool(t, "SMART_LIVE_CONCURRENCY_CANCEL_IN_PROGRESS"),
		githubURL:         github.URL,
		checksToken:       checksToken,
		checks:            checks,
		nodeToken:         nodeToken,
	})
}

// TestLocalDirectSourceEvidenceEndToEnd is the artifact/cache-free local
// migration rehearsal for signed direct push ingress. The pull_request variant
// below proves the same real process chain with candidate-merge semantics.
func TestLocalDirectSourceEvidenceEndToEnd(t *testing.T) {
	runLocalEvidenceScenario(t, localEvidencePushScenario())
}

func TestLocalDirectSourceIncompleteLogEvidenceEndToEnd(t *testing.T) {
	scenario := localEvidencePushScenario()
	// Emit one logical line larger than two offline-log buffers. The line writer
	// splits it into full-buffer chunks; whether or not a heartbeat flush drains
	// the first chunk, the later remainder must evict a full chunk and therefore
	// attests incomplete logs deterministically.
	overflowBytes := 2*integrationOfflineLogBufferBytes + 1
	scenario.command = fmt.Sprintf(`python3 -c "print(chr(97)*%d)"`, overflowBytes)
	scenario.expectIncompleteLogs = true
	runLocalEvidenceScenario(t, scenario)
}

func installLocalEvidenceRustProbes(t *testing.T) {
	t.Helper()
	bin := t.TempDir()
	probes := map[string]string{
		"rustc":   "#!/bin/sh\nprintf 'rustc 1.98.0 (012345678 2026-01-01)\n'\n",
		"rustfmt": "#!/bin/sh\nprintf 'rustfmt 1.8.0-stable (0123456789 2026-01-01)\n'\n",
		"cargo":   "#!/bin/sh\nif [ \"$1\" = clippy ] && [ \"$2\" = --version ]; then printf 'clippy 0.1.98 (0123456789 2026-01-01)\n'; else exit 64; fi\n",
	}
	for name, content := range probes {
		if err := os.WriteFile(filepath.Join(bin, name), []byte(content), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
}

func TestLocalPullRequestRustToolchainExecutesEndToEnd(t *testing.T) {
	installLocalEvidenceRustProbes(t)
	scenario := localEvidencePullRequestScenario()
	scenario.toolchainRust = true
	scenario.command = localEvidenceCommand + "; rustc --version | grep -q \"rustc 1.98.0\"; rustfmt --version >/dev/null; cargo clippy --version >/dev/null"
	runLocalEvidenceScenario(t, scenario)
}

func installLocalEvidenceGoProbe(t *testing.T) {
	t.Helper()
	realGo, err := exec.LookPath("go")
	if err != nil {
		t.Skip("go toolchain unavailable")
	}
	bin := t.TempDir()
	script := "#!/bin/sh\nif [ \"$1\" = version ] && [ \"$#\" -eq 1 ]; then printf 'go version go1.23.0 linux/amd64\\n'; exit 0; fi\nexec " + strconv.Quote(realGo) + " \"$@\"\n"
	if err := os.WriteFile(filepath.Join(bin, "go"), []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
}

func TestLocalPullRequestGoModToolchainExecutesEndToEnd(t *testing.T) {
	installLocalEvidenceGoProbe(t)
	scenario := localEvidencePullRequestScenario()
	scenario.toolchainGoMod = true
	scenario.command = localEvidenceCommand + "; test \"$(go version)\" = \"go version go1.23.0 linux/amd64\"; grep -q \"go 1.23.0\" go.mod"
	runLocalEvidenceScenario(t, scenario)
}

func installLocalEvidenceUVProbe(t *testing.T) {
	t.Helper()
	bin := t.TempDir()
	if err := os.WriteFile(filepath.Join(bin, "uv"), []byte("#!/bin/sh\nprintf 'uv 0.13.15 (x86_64-unknown-linux-gnu)\n'\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
}

func TestLocalPullRequestUVToolchainExecutesEndToEnd(t *testing.T) {
	installLocalEvidenceUVProbe(t)
	scenario := localEvidencePullRequestScenario()
	scenario.toolchainUV = true
	scenario.command = localEvidenceCommand + "; test \"$(uv --version)\" = \"uv 0.13.15 (x86_64-unknown-linux-gnu)\""
	runLocalEvidenceScenario(t, scenario)
}

func TestLocalPullRequestSecondaryCheckoutExecutesEndToEnd(t *testing.T) {
	scenario := localEvidencePullRequestScenario()
	scenario.secondaryCheckout = true
	scenario.command = localEvidenceCommand + "; test \"$(cat .design-system-validator/scripts/validate-consumer-contract.py)\" = validator"
	runLocalEvidenceScenario(t, scenario)
}

func TestLocalPullRequestFullHistoryCheckoutExecutesEndToEnd(t *testing.T) {
	scenario := localEvidencePullRequestScenario()
	scenario.checkoutFullHistory = true
	scenario.command = localEvidenceCommand + "; test \"$(git rev-list --count HEAD)\" -ge 4"
	runLocalEvidenceScenario(t, scenario)
}

func TestLocalPullRequestDirectSourceEvidenceEndToEnd(t *testing.T) {
	runLocalEvidenceScenario(t, localEvidencePullRequestScenario())
}

func TestLocalMergeGroupDirectSourceEvidenceEndToEnd(t *testing.T) {
	runLocalEvidenceScenario(t, localEvidenceMergeGroupScenario())
}

func TestLocalDirectSourceToolchainEvidenceEndToEnd(t *testing.T) {
	scenario := localEvidencePushScenario()
	scenario.toolchainNode = true
	scenario.command = `test "$(node --version)" = v22.23.2`
	bin := t.TempDir()
	if err := os.WriteFile(filepath.Join(bin, "node"), []byte("#!/bin/sh\nprintf 'v22.23.2\\n'\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	runLocalEvidenceScenario(t, scenario)
}

func TestLocalDirectSourceEvidenceFailureEndToEnd(t *testing.T) {
	scenario := localEvidencePushScenario()
	scenario.secondRun = "test -z \"${SMART_STEP_LEAK+x}\"\nprintf 'direct-source-failing-''step\\n'\nexit 7"
	scenario.expectedExitCode = 7
	runLocalEvidenceScenario(t, scenario)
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

func TestLocalDirectSourceWorkflowCommandBindingFailClosed(t *testing.T) {
	scenario := localEvidencePushScenario()
	bridgeBin := harness.BuildBridge(t)
	valkeyAddr := startValkey(t)
	jwks, key, _ := harness.StartJWKS(t)
	poolID, _, profileID, sourceID := seedRuntimeEntities(t, valkeyAddr)
	base := harness.StartControlPlanes(t, valkeyAddr, jwks.URL, jwks.URL+"/jwks.json", "", "control")
	controlReader := harness.ControlToken(t, key, jwks.URL, "control:read")
	controlWriter := harness.ControlToken(t, key, jwks.URL, "control:write")

	repo := "GroepOnline/private-evidence"
	owner, repoName, ok := strings.Cut(repo, "/")
	if !ok {
		t.Fatalf("repo %q is not owner/repo", repo)
	}
	headSHA := strings.Repeat("1", 40)
	treeSHA := strings.Repeat("2", 40)
	initialContent := localEvidenceWorkflowYAML(scenario)
	initialSHA := localEvidenceGitBlobSHA(initialContent)
	const resolverToken = "binding-resolver-token"
	const checksToken = "binding-checks-token"
	const webhookSecret = "binding-webhook-secret"
	github, githubState := startFakeGitHubAPI(t, owner, repoName, scenario.branch, headSHA, treeSHA, resolverToken, checksToken, fakeGitHubFile{path: scenario.workflowPath(), sha: initialSHA, content: initialContent})
	policyPath := writeLocalEvidencePolicy(t, scenario, repo, poolID, sourceID, profileID)
	routeInventoryPath := writeLocalEvidenceRouteInventory(t, repo)
	classifierPath := writeLocalEvidenceClassifier(t, scenario, initialSHA)
	secretPath := writeLocalEvidenceSecret(t, "webhook-secret", webhookSecret)
	resolverTokenFile := writeLocalEvidenceSecret(t, "resolver-token", resolverToken)
	webhookURL := startLocalEvidenceWebhook(t, bridgeBin, base, policyPath, secretPath, github.URL, resolverTokenFile, routeInventoryPath, classifierPath, controlWriter)

	cases := []struct {
		name    string
		content []byte
	}{
		{name: "selector command missing", content: localEvidenceWorkflowBindingVariant(scenario, "echo different-command", "")},
		{name: "duplicate portable command", content: localEvidenceWorkflowBindingVariant(scenario, scenario.executionCommand(), "      - run: >-\n          "+scenario.executionCommand()+"\n")},
		{name: "unsupported step modifiers", content: localEvidenceWorkflowBindingVariant(scenario, scenario.executionCommand(), "        continue-on-error: true\n")},
	}
	previousSHA := initialSHA
	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			blobSHA := localEvidenceGitBlobSHA(tc.content)
			setFakeWorkflowFile(githubState, scenario, fakeGitHubFile{path: scenario.workflowPath(), sha: blobSHA, content: tc.content})
			rewriteLocalEvidenceClassifierBlob(t, classifierPath, previousSHA, blobSHA)
			previousSHA = blobSHA
			payload := localEvidenceScenarioPayload(t, scenario, repo, headSHA, treeSHA)
			status, body := postLocalEvidenceSignedEvent(t, webhookURL, webhookSecret, scenario.eventType, "workflow-binding-invalid-"+strconv.Itoa(i), payload)
			if status != http.StatusAccepted {
				t.Fatalf("status=%d body=%s", status, body)
			}
			var response struct {
				Result          string `json:"result"`
				AdmissionReason string `json:"admission_reason"`
			}
			if err := json.Unmarshal(body, &response); err != nil {
				t.Fatalf("decode ingress response: %v\n%s", err, body)
			}
			if response.Result != "skipped" || response.AdmissionReason != "workflow_command_binding_invalid" {
				t.Fatalf("response=%+v body=%s", response, body)
			}
			status, listBody, _ := harness.Request(t, http.MethodGet, base+"/v1/control/jobs", controlReader, "", nil)
			if status != http.StatusOK {
				t.Fatalf("list jobs status=%d body=%s", status, listBody)
			}
			var page struct {
				Items []domain.Job `json:"items"`
			}
			if err := json.Unmarshal(listBody, &page); err != nil {
				t.Fatalf("decode jobs: %v\n%s", err, listBody)
			}
			if len(page.Items) != 0 {
				t.Fatalf("invalid workflow binding created control-plane jobs: %#v", page.Items)
			}
		})
	}
}

func assertLocalEvidenceWorkflowFilterRejected(t *testing.T, scenario localEvidenceScenario, githubState *fakeGitHubAPI, classifierPath, webhookURL, webhookSecret, eventType, deliveryID, trigger string, payload []byte, base, controlReader string, previousSHA string, wantJobs int) string {
	t.Helper()
	content := localEvidenceWorkflowYAMLWithTrigger(scenario, trigger)
	blobSHA := localEvidenceGitBlobSHA(content)
	setFakeWorkflowFile(githubState, scenario, fakeGitHubFile{path: scenario.workflowPath(), sha: blobSHA, content: content})
	rewriteLocalEvidenceClassifierBlob(t, classifierPath, previousSHA, blobSHA)
	status, body := postLocalEvidenceSignedEvent(t, webhookURL, webhookSecret, eventType, deliveryID, payload)
	if status != http.StatusAccepted {
		t.Fatalf("status=%d body=%s", status, body)
	}
	var response struct {
		Result          string `json:"result"`
		AdmissionReason string `json:"admission_reason"`
	}
	if err := json.Unmarshal(body, &response); err != nil {
		t.Fatalf("decode ingress response: %v\n%s", err, body)
	}
	if response.Result != "skipped" || response.AdmissionReason != "workflow_filter_binding_invalid" {
		t.Fatalf("response=%+v body=%s", response, body)
	}
	if count := listLocalEvidenceJobCount(t, base, controlReader); count != wantJobs {
		t.Fatalf("invalid workflow filter created wrong control-plane job count: count=%d want=%d", count, wantJobs)
	}
	return blobSHA
}

func TestLocalDirectSourceWorkflowFilterBinding(t *testing.T) {
	scenario := localEvidencePullRequestScenario()
	bridgeBin := harness.BuildBridge(t)
	valkeyAddr := startValkey(t)
	jwks, key, _ := harness.StartJWKS(t)
	poolID, _, profileID, sourceID := seedRuntimeEntities(t, valkeyAddr)
	base := harness.StartControlPlanes(t, valkeyAddr, jwks.URL, jwks.URL+"/jwks.json", "", "control")
	controlReader := harness.ControlToken(t, key, jwks.URL, "control:read")
	controlWriter := harness.ControlToken(t, key, jwks.URL, "control:write")

	repo := "GroepOnline/private-evidence"
	owner, repoName, ok := strings.Cut(repo, "/")
	if !ok {
		t.Fatalf("repo %q is not owner/repo", repo)
	}
	headSHA := strings.Repeat("1", 40)
	treeSHA := strings.Repeat("2", 40)
	initialTrigger := "on:\n  pull_request:\n    types: [opened, synchronize]\n    branches: [main]\n    paths:\n      - checked.txt"
	initialContent := localEvidenceWorkflowYAMLWithTrigger(scenario, initialTrigger)
	initialSHA := localEvidenceGitBlobSHA(initialContent)
	const resolverToken = "filter-resolver-token"
	const checksToken = "filter-checks-token"
	const webhookSecret = "filter-webhook-secret"
	github, githubState := startFakeGitHubAPI(t, owner, repoName, scenario.branch, headSHA, treeSHA, resolverToken, checksToken, fakeGitHubFile{path: scenario.workflowPath(), sha: initialSHA, content: initialContent})
	if scenario.eventType == "pull_request" {
		configureFakePullMerge(githubState, scenario, headSHA, fakeGitHubFile{path: scenario.workflowPath(), sha: initialSHA, content: initialContent})
	}
	githubState.setCompareFiles(strings.Repeat("3", 40), headSHA, []string{"checked.txt"})
	policyPath := writeLocalEvidencePolicy(t, scenario, repo, poolID, sourceID, profileID)
	routeInventoryPath := writeLocalEvidenceRouteInventory(t, repo)
	classifierPath := writeLocalEvidenceClassifier(t, scenario, initialSHA)
	secretPath := writeLocalEvidenceSecret(t, "webhook-secret", webhookSecret)
	resolverTokenFile := writeLocalEvidenceSecret(t, "resolver-token", resolverToken)
	webhookURL := startLocalEvidenceWebhook(t, bridgeBin, base, policyPath, secretPath, github.URL, resolverTokenFile, routeInventoryPath, classifierPath, controlWriter)

	payload := localEvidenceScenarioPayload(t, scenario, repo, headSHA, treeSHA)
	status, body := postLocalEvidenceSignedEvent(t, webhookURL, webhookSecret, scenario.eventType, "workflow-filter-positive", payload)
	if status != http.StatusOK {
		t.Fatalf("positive filter admission status=%d body=%s", status, body)
	}
	var positive struct {
		Result  string `json:"result"`
		Results []struct {
			Posted       bool   `json:"posted"`
			ControlJobID string `json:"control_job_id"`
		} `json:"results"`
	}
	if err := json.Unmarshal(body, &positive); err != nil {
		t.Fatalf("decode positive response: %v\n%s", err, body)
	}
	if positive.Result != "admitted" || len(positive.Results) != 1 || !positive.Results[0].Posted || positive.Results[0].ControlJobID == "" {
		t.Fatalf("positive filter response=%+v body=%s", positive, body)
	}
	if count := listLocalEvidenceJobCount(t, base, controlReader); count != 1 {
		t.Fatalf("positive filter created %d jobs, want 1", count)
	}

	cases := []struct {
		name    string
		trigger string
	}{
		{name: "paths mismatch", trigger: "on:\n  pull_request:\n    branches: [main]\n    paths:\n      - unrelated.txt"},
		{name: "branch mismatch", trigger: "on:\n  pull_request:\n    branches: [dev]\n    paths:\n      - checked.txt"},
		{name: "unsupported path glob", trigger: "on:\n  pull_request:\n    branches: [main]\n    paths:\n      - \"**.txt\""},
		{name: "activity type mismatch", trigger: "on:\n  pull_request:\n    types: [opened]\n    paths:\n      - checked.txt"},
		{name: "unknown activity type", trigger: "on:\n  pull_request:\n    types: [not_a_documented_type]\n    paths:\n      - checked.txt"},
	}
	previousSHA := initialSHA
	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			previousSHA = assertLocalEvidenceWorkflowFilterRejected(t, scenario, githubState, classifierPath, webhookURL, webhookSecret, scenario.eventType, "workflow-filter-invalid-"+strconv.Itoa(i), tc.trigger, payload, base, controlReader, previousSHA, 1)
		})
	}
}

func TestLocalDirectSourcePushTagFilterBinding(t *testing.T) {
	scenario := localEvidencePushScenario()
	bridgeBin := harness.BuildBridge(t)
	valkeyAddr := startValkey(t)
	jwks, key, _ := harness.StartJWKS(t)
	poolID, _, profileID, sourceID := seedRuntimeEntities(t, valkeyAddr)
	base := harness.StartControlPlanes(t, valkeyAddr, jwks.URL, jwks.URL+"/jwks.json", "", "control")
	controlReader := harness.ControlToken(t, key, jwks.URL, "control:read")
	controlWriter := harness.ControlToken(t, key, jwks.URL, "control:write")

	repo := "GroepOnline/private-evidence"
	owner, repoName, ok := strings.Cut(repo, "/")
	if !ok {
		t.Fatalf("repo %q is not owner/repo", repo)
	}
	headSHA := strings.Repeat("1", 40)
	treeSHA := strings.Repeat("2", 40)
	tagRef := "refs/tags/v1"
	initialTrigger := "on:\n  push:\n    tags: [v1]"
	initialContent := localEvidenceWorkflowYAMLWithTrigger(scenario, initialTrigger)
	initialSHA := localEvidenceGitBlobSHA(initialContent)
	const resolverToken = "tag-filter-resolver-token"
	const checksToken = "tag-filter-checks-token"
	const webhookSecret = "tag-filter-webhook-secret"
	github, githubState := startFakeGitHubAPI(t, owner, repoName, scenario.branch, headSHA, treeSHA, resolverToken, checksToken, fakeGitHubFile{path: scenario.workflowPath(), sha: initialSHA, content: initialContent})
	githubState.setRefCommit(tagRef, headSHA, treeSHA, nil)
	policyPath := writeLocalEvidencePolicy(t, scenario, repo, poolID, sourceID, profileID)
	routeInventoryPath := writeLocalEvidenceRouteInventory(t, repo)
	classifierPath := writeLocalEvidenceClassifier(t, scenario, initialSHA)
	secretPath := writeLocalEvidenceSecret(t, "webhook-secret", webhookSecret)
	resolverTokenFile := writeLocalEvidenceSecret(t, "resolver-token", resolverToken)
	webhookURL := startLocalEvidenceWebhook(t, bridgeBin, base, policyPath, secretPath, github.URL, resolverTokenFile, routeInventoryPath, classifierPath, controlWriter)

	tagPayload := localEvidencePushPayloadWithRef(t, scenario, repo, headSHA, treeSHA, tagRef)
	status, body := postLocalEvidenceSignedEvent(t, webhookURL, webhookSecret, scenario.eventType, "tag-filter-tag-source", tagPayload)
	if status != http.StatusBadRequest {
		t.Fatalf("tag push source status=%d body=%s, want 400 because direct-source accepts only exact branch pushes", status, body)
	}
	if count := listLocalEvidenceJobCount(t, base, controlReader); count != 0 {
		t.Fatalf("tag push source created %d jobs, want 0", count)
	}

	branchPayload := localEvidencePushPayloadWithRef(t, scenario, repo, headSHA, treeSHA, "refs/heads/"+scenario.branch)
	status, body = postLocalEvidenceSignedEvent(t, webhookURL, webhookSecret, scenario.eventType, "tag-filter-branch-ref", branchPayload)
	if status != http.StatusAccepted {
		t.Fatalf("tags-only branch push status=%d body=%s", status, body)
	}
	var branchResponse struct {
		Result          string `json:"result"`
		AdmissionReason string `json:"admission_reason"`
	}
	if err := json.Unmarshal(body, &branchResponse); err != nil {
		t.Fatalf("decode branch response: %v\n%s", err, body)
	}
	if branchResponse.Result != "skipped" || branchResponse.AdmissionReason != "workflow_filter_binding_invalid" {
		t.Fatalf("tags-only branch response=%+v body=%s", branchResponse, body)
	}

	cases := []struct {
		name    string
		trigger string
	}{
		{name: "tag mismatch", trigger: "on:\n  push:\n    tags: [v2]"},
		{name: "tag ignored", trigger: "on:\n  push:\n    tags-ignore: [v1]"},
		{name: "branch mismatch", trigger: "on:\n  push:\n    branches: [other]"},
		{name: "unsupported tag glob", trigger: "on:\n  push:\n    tags: [\"v1.*\"]"},
	}
	previousSHA := initialSHA
	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			previousSHA = assertLocalEvidenceWorkflowFilterRejected(t, scenario, githubState, classifierPath, webhookURL, webhookSecret, scenario.eventType, "tag-filter-invalid-"+strconv.Itoa(i), tc.trigger, branchPayload, base, controlReader, previousSHA, 0)
		})
	}
}

func TestLocalDirectSourcePullRequestMissingMergeRefFailsClosed(t *testing.T) {
	scenario := localEvidencePullRequestScenario()
	bridgeBin := harness.BuildBridge(t)
	valkeyAddr := startValkey(t)
	jwks, key, _ := harness.StartJWKS(t)
	poolID, _, profileID, sourceID := seedRuntimeEntities(t, valkeyAddr)
	base := harness.StartControlPlanes(t, valkeyAddr, jwks.URL, jwks.URL+"/jwks.json", "", "control")
	controlReader := harness.ControlToken(t, key, jwks.URL, "control:read")
	controlWriter := harness.ControlToken(t, key, jwks.URL, "control:write")

	repo := "GroepOnline/private-evidence"
	owner, repoName, ok := strings.Cut(repo, "/")
	if !ok {
		t.Fatalf("repo %q is not owner/repo", repo)
	}
	headSHA := strings.Repeat("1", 40)
	treeSHA := strings.Repeat("2", 40)
	content := localEvidenceWorkflowYAML(scenario)
	workflowBlobSHA := localEvidenceGitBlobSHA(content)
	const resolverToken = "missing-merge-resolver-token"
	const checksToken = "missing-merge-checks-token"
	const webhookSecret = "missing-merge-webhook-secret"
	github, githubState := startFakeGitHubAPI(t, owner, repoName, scenario.branch, headSHA, treeSHA, resolverToken, checksToken, fakeGitHubFile{path: scenario.workflowPath(), sha: workflowBlobSHA, content: content})
	policyPath := writeLocalEvidencePolicy(t, scenario, repo, poolID, sourceID, profileID)
	routeInventoryPath := writeLocalEvidenceRouteInventory(t, repo)
	classifierPath := writeLocalEvidenceClassifier(t, scenario, workflowBlobSHA)
	secretPath := writeLocalEvidenceSecret(t, "webhook-secret", webhookSecret)
	resolverTokenFile := writeLocalEvidenceSecret(t, "resolver-token", resolverToken)
	webhookURL := startLocalEvidenceWebhook(t, bridgeBin, base, policyPath, secretPath, github.URL, resolverTokenFile, routeInventoryPath, classifierPath, controlWriter)

	payload := localEvidenceScenarioPayload(t, scenario, repo, headSHA, treeSHA, fakePullBaseSHA)
	status, body := postLocalEvidenceSignedEvent(t, webhookURL, webhookSecret, scenario.eventType, "missing-merge-ref", payload)
	if status != http.StatusBadGateway {
		t.Fatalf("missing merge ref status=%d body=%s, want 502", status, body)
	}
	var response struct {
		Result          string `json:"result"`
		AdmissionReason string `json:"admission_reason"`
		Results         []struct {
			ControlJobID    string `json:"control_job_id"`
			AdmissionReason string `json:"admission_reason"`
		} `json:"results"`
	}
	if err := json.Unmarshal(body, &response); err != nil {
		t.Fatalf("decode missing merge response: %v\n%s", err, body)
	}
	if response.Result != "error" || response.AdmissionReason != "merge_ref_missing" || len(response.Results) != 1 || response.Results[0].AdmissionReason != "merge_ref_missing" || response.Results[0].ControlJobID != "" {
		t.Fatalf("missing merge response=%+v body=%s", response, body)
	}
	if count := listLocalEvidenceJobCount(t, base, controlReader); count != 0 {
		t.Fatalf("missing merge ref created %d control-plane jobs", count)
	}
	githubState.mu.Lock()
	resolverCalls := append([]string(nil), githubState.resolverCalls...)
	githubState.mu.Unlock()
	wantRefCall := "/repos/" + repo + "/git/ref/pull/" + strconv.Itoa(scenario.pullNumber) + "/merge"
	if len(resolverCalls) != 1 || resolverCalls[0] != wantRefCall {
		t.Fatalf("missing merge resolver calls=%v want only %q", resolverCalls, wantRefCall)
	}
}

func TestLocalDiscoveryPullRequestWorkflowFilterUsesCurrentFileEvidence(t *testing.T) {
	scenario := localEvidencePullRequestScenario()
	bridgeBin := harness.BuildBridge(t)
	valkeyAddr := startValkey(t)
	jwks, key, _ := harness.StartJWKS(t)
	poolID, _, profileID, sourceID := seedRuntimeEntities(t, valkeyAddr)
	base := harness.StartControlPlanes(t, valkeyAddr, jwks.URL, jwks.URL+"/jwks.json", "", "control")
	controlReader := harness.ControlToken(t, key, jwks.URL, "control:read")
	controlWriter := harness.ControlToken(t, key, jwks.URL, "control:write")

	repo := "GroepOnline/private-evidence"
	owner, repoName, ok := strings.Cut(repo, "/")
	if !ok {
		t.Fatalf("repo %q is not owner/repo", repo)
	}
	headSHA := strings.Repeat("1", 40)
	treeSHA := strings.Repeat("2", 40)
	trigger := "on:\n  pull_request:\n    branches: [main]\n    paths:\n      - checked.txt"
	content := localEvidenceWorkflowYAMLWithTrigger(scenario, trigger)
	workflowBlobSHA := localEvidenceGitBlobSHA(content)
	const resolverToken = "discovery-pr-filter-resolver-token"
	const checksToken = "discovery-pr-filter-checks-token"
	github, githubState := startFakeGitHubAPI(t, owner, repoName, scenario.branch, headSHA, treeSHA, resolverToken, checksToken, fakeGitHubFile{path: scenario.workflowPath(), sha: workflowBlobSHA, content: content})
	configureFakePullMerge(githubState, scenario, headSHA, fakeGitHubFile{path: scenario.workflowPath(), sha: workflowBlobSHA, content: content})
	githubState.setPullFiles(scenario.pullNumber, []string{"checked.txt"})
	githubState.setCompareFiles(fakePullBaseSHA, headSHA, []string{"checked.txt"})
	policyPath := writeLocalEvidencePolicy(t, scenario, repo, poolID, sourceID, profileID)
	routeInventoryPath := writeLocalEvidenceRouteInventory(t, repo)
	classifierPath := writeLocalEvidenceClassifier(t, scenario, workflowBlobSHA)
	resolverTokenFile := writeLocalEvidenceSecret(t, "resolver-token", resolverToken)
	discoveryPath := writeLocalEvidenceDiscoveryReport(t, scenario, repo, headSHA, treeSHA, fakePullBaseSHA)

	stdout, stderr, err := runLocalEvidenceDiscoveryCommand(t, scenario, bridgeBin, base, policyPath, discoveryPath, github.URL, resolverTokenFile, routeInventoryPath, classifierPath, controlWriter)
	if err != nil {
		t.Fatalf("paths-filtered pull_request discovery failed: %v\nstdout=%s\nstderr=%s", err, stdout, stderr)
	}
	report := decodeLocalEvidenceDiscoveryReport(t, stdout)
	if len(report.Items) != 1 || len(report.Items[0].Admissions) != 1 {
		t.Fatalf("discovery report shape=%+v stdout=%s", report, stdout)
	}
	admission := report.Items[0].Admissions[0]
	if !admission.Posted || admission.ControlJobID == "" || admission.AdmissionReason != "admission_posted" {
		t.Fatalf("paths-filtered pull_request discovery admission=%+v", admission)
	}
	if count := listLocalEvidenceJobCount(t, base, controlReader); count != 1 {
		t.Fatalf("paths-filtered pull_request discovery created %d control-plane jobs", count)
	}
}

func TestLocalDiscoveryPullRequestDeterministicJobIfBindsEndToEnd(t *testing.T) {
	scenario := localEvidencePullRequestScenario()
	bridgeBin := harness.BuildBridge(t)
	valkeyAddr := startValkey(t)
	jwks, key, _ := harness.StartJWKS(t)
	poolID, _, profileID, sourceID := seedRuntimeEntities(t, valkeyAddr)
	base := harness.StartControlPlanes(t, valkeyAddr, jwks.URL, jwks.URL+"/jwks.json", "", "control")
	controlReader := harness.ControlToken(t, key, jwks.URL, "control:read")
	controlWriter := harness.ControlToken(t, key, jwks.URL, "control:write")

	repo := "GroepOnline/private-evidence"
	owner, repoName, ok := strings.Cut(repo, "/")
	if !ok {
		t.Fatalf("repo %q is not owner/repo", repo)
	}
	headSHA := strings.Repeat("1", 40)
	treeSHA := strings.Repeat("2", 40)
	content := bytes.Replace(localEvidenceWorkflowYAML(scenario), []byte("jobs:\n  test:\n"), []byte("jobs:\n  test:\n    if: github.event_name != 'pull_request' || github.event.pull_request.head.repo.full_name == github.repository\n"), 1)
	workflowBlobSHA := localEvidenceGitBlobSHA(content)
	workflowFile := fakeGitHubFile{path: scenario.workflowPath(), sha: workflowBlobSHA, content: content}
	const resolverToken = "discovery-pr-job-if-resolver-token"
	const checksToken = "discovery-pr-job-if-checks-token"
	github, githubState := startFakeGitHubAPI(t, owner, repoName, scenario.branch, headSHA, treeSHA, resolverToken, checksToken, workflowFile)
	configureFakePullMerge(githubState, scenario, headSHA, workflowFile)
	githubState.setPullFiles(scenario.pullNumber, []string{"checked.txt"})
	policyPath := writeLocalEvidencePolicy(t, scenario, repo, poolID, sourceID, profileID)
	routeInventoryPath := writeLocalEvidenceRouteInventory(t, repo)
	classifierPath := writeLocalEvidenceClassifier(t, scenario, workflowBlobSHA)
	resolverTokenFile := writeLocalEvidenceSecret(t, "resolver-token", resolverToken)
	discoveryPath := writeLocalEvidenceDiscoveryReport(t, scenario, repo, headSHA, treeSHA, fakePullBaseSHA)

	stdout, stderr, err := runLocalEvidenceDiscoveryCommand(t, scenario, bridgeBin, base, policyPath, discoveryPath, github.URL, resolverTokenFile, routeInventoryPath, classifierPath, controlWriter)
	if err != nil {
		t.Fatalf("deterministic job-if pull_request discovery failed: %v\nstdout=%s\nstderr=%s", err, stdout, stderr)
	}
	report := decodeLocalEvidenceDiscoveryReport(t, stdout)
	if len(report.Items) != 1 || len(report.Items[0].Admissions) != 1 {
		t.Fatalf("discovery report shape=%+v stdout=%s", report, stdout)
	}
	admission := report.Items[0].Admissions[0]
	if !admission.Posted || admission.ControlJobID == "" || admission.AdmissionReason != "admission_posted" {
		t.Fatalf("deterministic job-if pull_request discovery admission=%+v", admission)
	}
	if count := listLocalEvidenceJobCount(t, base, controlReader); count != 1 {
		t.Fatalf("deterministic job-if pull_request discovery created %d control-plane jobs", count)
	}
}

func TestLocalDiscoveryPullRequestTypesFilterNeedsExactActivityEvidence(t *testing.T) {
	scenario := localEvidencePullRequestScenario()
	bridgeBin := harness.BuildBridge(t)
	valkeyAddr := startValkey(t)
	jwks, key, _ := harness.StartJWKS(t)
	poolID, _, profileID, sourceID := seedRuntimeEntities(t, valkeyAddr)
	base := harness.StartControlPlanes(t, valkeyAddr, jwks.URL, jwks.URL+"/jwks.json", "", "control")
	controlReader := harness.ControlToken(t, key, jwks.URL, "control:read")
	controlWriter := harness.ControlToken(t, key, jwks.URL, "control:write")

	repo := "GroepOnline/private-evidence"
	owner, repoName, ok := strings.Cut(repo, "/")
	if !ok {
		t.Fatalf("repo %q is not owner/repo", repo)
	}
	headSHA := strings.Repeat("1", 40)
	treeSHA := strings.Repeat("2", 40)
	trigger := "on:\n  pull_request:\n    types: [synchronize]"
	content := localEvidenceWorkflowYAMLWithTrigger(scenario, trigger)
	workflowBlobSHA := localEvidenceGitBlobSHA(content)
	const resolverToken = "discovery-pr-types-resolver-token"
	const checksToken = "discovery-pr-types-checks-token"
	github, githubState := startFakeGitHubAPI(t, owner, repoName, scenario.branch, headSHA, treeSHA, resolverToken, checksToken, fakeGitHubFile{path: scenario.workflowPath(), sha: workflowBlobSHA, content: content})
	configureFakePullMerge(githubState, scenario, headSHA, fakeGitHubFile{path: scenario.workflowPath(), sha: workflowBlobSHA, content: content})
	policyPath := writeLocalEvidencePolicy(t, scenario, repo, poolID, sourceID, profileID)
	routeInventoryPath := writeLocalEvidenceRouteInventory(t, repo)
	classifierPath := writeLocalEvidenceClassifier(t, scenario, workflowBlobSHA)
	resolverTokenFile := writeLocalEvidenceSecret(t, "resolver-token", resolverToken)
	discoveryPath := writeLocalEvidenceDiscoveryReport(t, scenario, repo, headSHA, treeSHA, fakePullBaseSHA)

	stdout, stderr, err := runLocalEvidenceDiscoveryCommand(t, scenario, bridgeBin, base, policyPath, discoveryPath, github.URL, resolverTokenFile, routeInventoryPath, classifierPath, controlWriter)
	if err == nil {
		t.Fatalf("types-filtered discovery unexpectedly succeeded stdout=%s stderr=%s", stdout, stderr)
	}
	report := decodeLocalEvidenceDiscoveryReport(t, stdout)
	if len(report.Items) != 1 || len(report.Items[0].Admissions) != 1 {
		t.Fatalf("discovery report shape=%+v stdout=%s", report, stdout)
	}
	admission := report.Items[0].Admissions[0]
	if admission.AdmissionReason != "workflow_filter_binding_unverified" || admission.ControlJobID != "" {
		t.Fatalf("types-filtered discovery was not fail-closed: %+v", admission)
	}
	if count := listLocalEvidenceJobCount(t, base, controlReader); count != 0 {
		t.Fatalf("types-filtered discovery created %d control-plane jobs", count)
	}
}

func TestLocalDiscoveryPollingLoopConvergesEndToEnd(t *testing.T) {
	scenario := localEvidencePushScenario()
	bridgeBin := harness.BuildBridge(t)
	valkeyAddr := startValkey(t)
	jwks, key, _ := harness.StartJWKS(t)
	poolID, _, profileID, sourceID := seedRuntimeEntities(t, valkeyAddr)
	base := harness.StartControlPlanes(t, valkeyAddr, jwks.URL, jwks.URL+"/jwks.json", "", "control")
	controlReader := harness.ControlToken(t, key, jwks.URL, "control:read")
	controlWriter := harness.ControlToken(t, key, jwks.URL, "control:read control:write")

	repo := "GroepOnline/private-evidence"
	owner, repoName, ok := strings.Cut(repo, "/")
	if !ok {
		t.Fatalf("repo %q is not owner/repo", repo)
	}
	headSHA := strings.Repeat("1", 40)
	treeSHA := strings.Repeat("2", 40)
	content := localEvidenceWorkflowYAML(scenario)
	workflowBlobSHA := localEvidenceGitBlobSHA(content)
	const resolverToken = "poll-discovery-resolver-token"
	const checksToken = "poll-discovery-checks-token"
	github, githubState := startFakeGitHubAPI(t, owner, repoName, scenario.branch, headSHA, treeSHA, resolverToken, checksToken, fakeGitHubFile{path: scenario.workflowPath(), sha: workflowBlobSHA, content: content})
	policyPath := writeLocalEvidencePolicy(t, scenario, repo, poolID, sourceID, profileID)
	routeInventoryPath := writeLocalEvidenceRouteInventory(t, repo)
	classifierPath := writeLocalEvidenceClassifier(t, scenario, workflowBlobSHA)
	resolverTokenFile := writeLocalEvidenceSecret(t, "resolver-token", resolverToken)
	discoveryPath := writeLocalEvidenceDiscoveryReport(t, scenario, repo, headSHA, treeSHA)
	discoveryCommand := filepath.Join(t.TempDir(), "discovery-command")
	if err := os.WriteFile(discoveryCommand, []byte("#!/bin/sh\ntest \"${CHEF_AUTH_TOKEN+x}\" != x || exit 23\ncat "+discoveryPath+"\nprintf 'hidden-discovery-stderr\\n' >&2\n"), 0o700); err != nil {
		t.Fatal(err)
	}

	runPoll := func(maxCycles string) (string, string, error) {
		cmd := exec.CommandContext(t.Context(), bridgeBin,
			"poll-discovery",
			"--policy", policyPath,
			"--discovery-command", discoveryCommand,
			"--github-api-url", github.URL,
			"--github-token-file", resolverTokenFile,
			"--route-inventory", routeInventoryPath,
			"--classifier-command", classifierPath,
			"--endpoint", base,
			"--interval", "1ms",
			"--discovery-timeout", "2s",
			"--control-timeout", scenario.discoveryControlTimeout(),
			"--max-cycles", maxCycles,
			"--max-consecutive-failures", "1",
		)
		cmd.Env = append(os.Environ(), "CHEF_AUTH_TOKEN="+controlWriter)
		var stdout, stderr bytes.Buffer
		cmd.Stdout = &stdout
		cmd.Stderr = &stderr
		runErr := cmd.Run()
		combined := stdout.String() + stderr.String()
		if strings.Contains(combined, resolverToken) || strings.Contains(combined, "hidden-discovery-stderr") {
			t.Fatalf("poll-discovery output leaks credential or command stderr stdout=%q stderr=%q", stdout.String(), stderr.String())
		}
		return stdout.String(), stderr.String(), runErr
	}
	stdout, _, err := runPoll("2")
	if err != nil {
		t.Fatalf("poll-discovery failed: %v\nstdout=%s", err, stdout)
	}
	lines := strings.Split(strings.TrimSpace(stdout), "\n")
	if len(lines) != 2 {
		t.Fatalf("poll-discovery lines=%d stdout=%s", len(lines), stdout)
	}
	type pollCycle struct {
		Cycle     int                          `json:"cycle"`
		Result    string                       `json:"result"`
		Admission localEvidenceDiscoveryReport `json:"admission"`
	}
	cycles := make([]pollCycle, 0, len(lines))
	for _, line := range lines {
		var cycle pollCycle
		if err := json.Unmarshal([]byte(line), &cycle); err != nil {
			t.Fatalf("decode poll cycle %q: %v", line, err)
		}
		if cycle.Result != "completed" || len(cycle.Admission.Items) != 1 || len(cycle.Admission.Items[0].Admissions) != 1 {
			t.Fatalf("poll cycle=%+v", cycle)
		}
		cycles = append(cycles, cycle)
	}
	first := cycles[0].Admission.Items[0].Admissions[0]
	second := cycles[1].Admission.Items[0].Admissions[0]
	if first.ControlJobID == "" || second.ControlJobID != first.ControlJobID || first.IdempotencyKey != second.IdempotencyKey {
		t.Fatalf("polling cycles did not converge: first=%+v second=%+v", first, second)
	}
	if count := listLocalEvidenceJobCount(t, base, controlReader); count != 1 {
		t.Fatalf("polling loop created %d control-plane jobs", count)
	}

	changedHeadSHA := strings.Repeat("a", 40)
	changedTreeSHA := strings.Repeat("b", 40)
	githubState.mu.Lock()
	githubState.refs["refs/heads/"+scenario.branch] = changedHeadSHA
	githubState.commits[changedHeadSHA] = fakeGitHubCommit{treeSHA: changedTreeSHA}
	githubState.mu.Unlock()
	githubState.setFileAtCommit(changedHeadSHA, fakeGitHubFile{path: scenario.workflowPath(), sha: workflowBlobSHA, content: content})
	changedDiscoveryPath := writeLocalEvidenceDiscoveryReport(t, scenario, repo, changedHeadSHA, changedTreeSHA)
	changedDiscovery, err := os.ReadFile(changedDiscoveryPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(discoveryPath, changedDiscovery, 0o600); err != nil {
		t.Fatal(err)
	}
	changedStdout, _, changedErr := runPoll("1")
	if changedErr != nil {
		t.Fatalf("changed-head poll-discovery failed: %v\nstdout=%s", changedErr, changedStdout)
	}
	changedLines := strings.Split(strings.TrimSpace(changedStdout), "\n")
	if len(changedLines) != 1 {
		t.Fatalf("changed-head poll-discovery lines=%d stdout=%s", len(changedLines), changedStdout)
	}
	var changedCycle pollCycle
	if err := json.Unmarshal([]byte(changedLines[0]), &changedCycle); err != nil {
		t.Fatalf("decode changed-head poll cycle: %v", err)
	}
	if changedCycle.Result != "completed" || len(changedCycle.Admission.Items) != 1 || len(changedCycle.Admission.Items[0].Admissions) != 1 {
		t.Fatalf("changed-head poll cycle=%+v", changedCycle)
	}
	changed := changedCycle.Admission.Items[0].Admissions[0]
	if changed.ControlJobID == "" || changed.ControlJobID == first.ControlJobID || changed.HTTPStatus != http.StatusCreated || changed.AdmissionReason != "admission_posted" || changed.IdempotencyKey == first.IdempotencyKey {
		t.Fatalf("changed head was not admitted as a separate pending workflow occupant: first=%+v changed=%+v", first, changed)
	}
	firstStatus, firstBody, _ := harness.Request(t, http.MethodGet, base+"/v1/control/jobs/"+first.ControlJobID, controlReader, "", nil)
	if firstStatus != http.StatusOK {
		t.Fatalf("read first holder status=%d body=%s", firstStatus, firstBody)
	}
	var firstJob struct {
		State string `json:"state"`
	}
	if err := json.Unmarshal(firstBody, &firstJob); err != nil {
		t.Fatalf("decode first holder: %v", err)
	}
	if firstJob.State == string(domain.JobCancelled) {
		t.Fatalf("cancel-in-progress=false changed head cancelled the active holder: %+v", firstJob)
	}
	changedStatus, changedBody, _ := harness.Request(t, http.MethodGet, base+"/v1/control/jobs/"+changed.ControlJobID, controlReader, "", nil)
	if changedStatus != http.StatusOK {
		t.Fatalf("read changed pending job status=%d body=%s", changedStatus, changedBody)
	}
	var changedJob struct {
		State string `json:"state"`
	}
	if err := json.Unmarshal(changedBody, &changedJob); err != nil {
		t.Fatalf("decode changed pending job: %v", err)
	}
	if changedJob.State != string(domain.JobQueued) {
		t.Fatalf("changed head state=%q, want queued pending occupant", changedJob.State)
	}
	if count := listLocalEvidenceJobCount(t, base, controlReader); count != 2 {
		t.Fatalf("changed-head polling loop created %d control-plane jobs, want holder plus pending replacement", count)
	}
}

func TestLocalDiscoveryPollingPullRequestStaleHeadSupersedesExactOccupantEndToEnd(t *testing.T) {
	scenario := localEvidencePullRequestScenario()
	bridgeBin := harness.BuildBridge(t)
	valkeyAddr := startValkey(t)
	jwks, key, _ := harness.StartJWKS(t)
	poolID, _, profileID, sourceID := seedRuntimeEntities(t, valkeyAddr)
	base := harness.StartControlPlanes(t, valkeyAddr, jwks.URL, jwks.URL+"/jwks.json", "", "control")
	controlReader := harness.ControlToken(t, key, jwks.URL, "control:read")
	controlWriter := harness.ControlToken(t, key, jwks.URL, "control:read control:write")

	repo := "GroepOnline/private-evidence"
	owner, repoName, ok := strings.Cut(repo, "/")
	if !ok {
		t.Fatalf("repo %q is not owner/repo", repo)
	}
	headSHA := strings.Repeat("1", 40)
	treeSHA := strings.Repeat("2", 40)
	content := localEvidenceWorkflowYAML(scenario)
	workflowBlobSHA := localEvidenceGitBlobSHA(content)
	workflowFile := fakeGitHubFile{path: scenario.workflowPath(), sha: workflowBlobSHA, content: content}
	const resolverToken = "poll-stale-head-resolver-token"
	const checksToken = "poll-stale-head-checks-token"
	github, githubState := startFakeGitHubAPI(t, owner, repoName, scenario.branch, headSHA, treeSHA, resolverToken, checksToken, workflowFile)
	configureFakePullMerge(githubState, scenario, headSHA, workflowFile)
	githubState.setPullFiles(scenario.pullNumber, []string{"checked.txt"})
	policyPath := writeLocalEvidencePolicy(t, scenario, repo, poolID, sourceID, profileID)
	routeInventoryPath := writeLocalEvidenceRouteInventory(t, repo)
	classifierPath := writeLocalEvidenceClassifier(t, scenario, workflowBlobSHA)
	resolverTokenFile := writeLocalEvidenceSecret(t, "resolver-token", resolverToken)
	discoveryPath := writeLocalEvidenceDiscoveryReport(t, scenario, repo, headSHA, treeSHA, fakePullBaseSHA)
	discoveryCommand := filepath.Join(t.TempDir(), "discovery-command")
	if err := os.WriteFile(discoveryCommand, []byte("#!/bin/sh\ncat "+discoveryPath+"\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	runPoll := func() (string, error) {
		cmd := exec.CommandContext(t.Context(), bridgeBin,
			"poll-discovery",
			"--policy", policyPath,
			"--discovery-command", discoveryCommand,
			"--github-api-url", github.URL,
			"--github-token-file", resolverTokenFile,
			"--route-inventory", routeInventoryPath,
			"--classifier-command", classifierPath,
			"--endpoint", base,
			"--interval", "1ms",
			"--discovery-timeout", "2s",
			"--control-timeout", scenario.discoveryControlTimeout(),
			"--max-cycles", "1",
			"--max-consecutive-failures", "1",
		)
		cmd.Env = append(os.Environ(), "CHEF_AUTH_TOKEN="+controlWriter)
		var stdout, stderr bytes.Buffer
		cmd.Stdout = &stdout
		cmd.Stderr = &stderr
		runErr := cmd.Run()
		if strings.Contains(stdout.String()+stderr.String(), resolverToken) {
			t.Fatalf("poll-discovery output leaks resolver credential stdout=%q stderr=%q", stdout.String(), stderr.String())
		}
		return stdout.String(), runErr
	}
	decodeAdmission := func(stdout string) (string, string) {
		t.Helper()
		lines := strings.Split(strings.TrimSpace(stdout), "\n")
		if len(lines) != 1 {
			t.Fatalf("poll-discovery lines=%d stdout=%s", len(lines), stdout)
		}
		var cycle struct {
			Result    string                       `json:"result"`
			Admission localEvidenceDiscoveryReport `json:"admission"`
		}
		if err := json.Unmarshal([]byte(lines[0]), &cycle); err != nil {
			t.Fatalf("decode poll cycle %q: %v", lines[0], err)
		}
		if cycle.Result != "completed" || len(cycle.Admission.Items) != 1 || len(cycle.Admission.Items[0].Admissions) != 1 {
			t.Fatalf("poll cycle=%+v", cycle)
		}
		admission := cycle.Admission.Items[0].Admissions[0]
		if admission.ControlJobID == "" || admission.HTTPStatus != http.StatusCreated || admission.AdmissionReason != "admission_posted" {
			t.Fatalf("admission=%+v", admission)
		}
		return admission.ControlJobID, admission.IdempotencyKey
	}
	readJob := func(jobID string) domain.Job {
		t.Helper()
		status, body, _ := harness.Request(t, http.MethodGet, base+"/v1/control/jobs/"+jobID, controlReader, "", nil)
		if status != http.StatusOK {
			t.Fatalf("read job %s status=%d body=%s", jobID, status, body)
		}
		var job domain.Job
		if err := json.Unmarshal(body, &job); err != nil {
			t.Fatalf("decode job %s: %v\n%s", jobID, err, body)
		}
		return job
	}

	stdout, err := runPoll()
	if err != nil {
		t.Fatalf("initial poll-discovery failed: %v\nstdout=%s", err, stdout)
	}
	firstJobID, firstKey := decodeAdmission(stdout)
	firstJob := readJob(firstJobID)
	if firstJob.Impact == nil || firstJob.Impact.HeadSHA != fakePullMergeSHA || firstJob.Impact.TreeSHA != fakePullMergeTreeSHA {
		t.Fatalf("initial impact=%+v", firstJob.Impact)
	}

	changedHeadSHA := strings.Repeat("a", 40)
	changedTreeSHA := strings.Repeat("b", 40)
	changedMergeSHA := strings.Repeat("c", 40)
	changedMergeTreeSHA := strings.Repeat("d", 40)
	githubState.setRefCommit("refs/heads/"+scenario.branch, changedHeadSHA, changedTreeSHA, nil)
	githubState.setPullMerge(scenario.pullNumber, changedMergeSHA, changedMergeTreeSHA, fakePullBaseSHA, changedHeadSHA)
	githubState.setFileAtCommit(changedHeadSHA, workflowFile)
	githubState.setFileAtCommit(changedMergeSHA, workflowFile)
	changedDiscoveryPath := writeLocalEvidenceDiscoveryReport(t, scenario, repo, changedHeadSHA, changedTreeSHA, fakePullBaseSHA)
	changedDiscovery, err := os.ReadFile(changedDiscoveryPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(discoveryPath, changedDiscovery, 0o600); err != nil {
		t.Fatal(err)
	}

	stdout, err = runPoll()
	if err != nil {
		t.Fatalf("stale-head poll-discovery failed: %v\nstdout=%s", err, stdout)
	}
	replacementJobID, replacementKey := decodeAdmission(stdout)
	if replacementJobID == firstJobID || replacementKey == firstKey {
		t.Fatalf("stale head did not produce a distinct exact admission first=%q/%q replacement=%q/%q", firstJobID, firstKey, replacementJobID, replacementKey)
	}
	firstAfter := readJob(firstJobID)
	if firstAfter.State != domain.JobCancelled {
		t.Fatalf("stale first job state=%q, want cancelled", firstAfter.State)
	}
	replacement := readJob(replacementJobID)
	if replacement.State != domain.JobQueued && replacement.State != domain.JobDispatching {
		t.Fatalf("replacement state=%q, want active queued/dispatching occupancy", replacement.State)
	}
	if replacement.Impact == nil || replacement.Impact.HeadSHA != changedMergeSHA || replacement.Impact.TreeSHA != changedMergeTreeSHA || replacement.Impact.RepositoryID != localEvidenceRepositoryID {
		t.Fatalf("replacement impact=%+v", replacement.Impact)
	}
	if replacement.Impact.SourceEvent == nil || replacement.Impact.SourceEvent.PullNumber != scenario.pullNumber || replacement.Impact.SourceEvent.Concurrency == nil || !replacement.Impact.SourceEvent.Concurrency.CancelInProgress {
		t.Fatalf("replacement source event=%+v", replacement.Impact.SourceEvent)
	}
	if count := listLocalEvidenceJobCount(t, base, controlReader); count != 2 {
		t.Fatalf("stale-head polling created %d control-plane jobs, want cancelled predecessor plus replacement", count)
	}
}

func TestLocalDiscoveryPollingReconcilesAbsentPullRequestEndToEnd(t *testing.T) {
	scenario := localEvidencePullRequestScenario()
	bridgeBin := harness.BuildBridge(t)
	valkeyAddr := startValkey(t)
	jwks, key, _ := harness.StartJWKS(t)
	poolID, _, profileID, sourceID := seedRuntimeEntities(t, valkeyAddr)
	base := harness.StartControlPlanes(t, valkeyAddr, jwks.URL, jwks.URL+"/jwks.json", "", "control")
	controlReader := harness.ControlToken(t, key, jwks.URL, "control:read")
	controlWriter := harness.ControlToken(t, key, jwks.URL, "control:read control:write")

	repo := "GroepOnline/private-evidence"
	owner, repoName, ok := strings.Cut(repo, "/")
	if !ok {
		t.Fatalf("repo %q is not owner/repo", repo)
	}
	headSHA := strings.Repeat("1", 40)
	treeSHA := strings.Repeat("2", 40)
	content := localEvidenceWorkflowYAML(scenario)
	workflowBlobSHA := localEvidenceGitBlobSHA(content)
	workflowFile := fakeGitHubFile{path: scenario.workflowPath(), sha: workflowBlobSHA, content: content}
	const resolverToken = "poll-reconcile-resolver-token"
	const checksToken = "poll-reconcile-checks-token"
	github, githubState := startFakeGitHubAPI(t, owner, repoName, scenario.branch, headSHA, treeSHA, resolverToken, checksToken, workflowFile)
	configureFakePullMerge(githubState, scenario, headSHA, workflowFile)
	githubState.setPullFiles(scenario.pullNumber, []string{"checked.txt"})
	policyPath := writeLocalEvidencePolicy(t, scenario, repo, poolID, sourceID, profileID)
	routeInventoryPath := writeLocalEvidenceRouteInventory(t, repo)
	classifierPath := writeLocalEvidenceClassifier(t, scenario, workflowBlobSHA)
	resolverTokenFile := writeLocalEvidenceSecret(t, "resolver-token", resolverToken)
	discoveryPath := writeLocalEvidenceDiscoveryReport(t, scenario, repo, headSHA, treeSHA, fakePullBaseSHA)
	discoveryCommand := filepath.Join(t.TempDir(), "discovery-command")
	if err := os.WriteFile(discoveryCommand, []byte("#!/bin/sh\ncat "+discoveryPath+"\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	runPoll := func() (string, string, error) {
		cmd := exec.CommandContext(t.Context(), bridgeBin,
			"poll-discovery",
			"--policy", policyPath,
			"--discovery-command", discoveryCommand,
			"--github-api-url", github.URL,
			"--github-token-file", resolverTokenFile,
			"--route-inventory", routeInventoryPath,
			"--classifier-command", classifierPath,
			"--endpoint", base,
			"--interval", "1ms",
			"--discovery-timeout", "2s",
			"--control-timeout", scenario.discoveryControlTimeout(),
			"--max-cycles", "1",
			"--max-consecutive-failures", "1",
		)
		cmd.Env = append(os.Environ(), "CHEF_AUTH_TOKEN="+controlWriter)
		var stdout, stderr bytes.Buffer
		cmd.Stdout = &stdout
		cmd.Stderr = &stderr
		runErr := cmd.Run()
		if strings.Contains(stdout.String()+stderr.String(), resolverToken) {
			t.Fatalf("poll-discovery output leaks resolver credential stdout=%q stderr=%q", stdout.String(), stderr.String())
		}
		return stdout.String(), stderr.String(), runErr
	}
	decodeCycle := func(stdout string) localEvidenceDiscoveryReport {
		t.Helper()
		lines := strings.Split(strings.TrimSpace(stdout), "\n")
		if len(lines) != 1 {
			t.Fatalf("poll-discovery lines=%d stdout=%s", len(lines), stdout)
		}
		var cycle struct {
			Result    string                       `json:"result"`
			Admission localEvidenceDiscoveryReport `json:"admission"`
		}
		if err := json.Unmarshal([]byte(lines[0]), &cycle); err != nil {
			t.Fatalf("decode poll cycle %q: %v", lines[0], err)
		}
		if cycle.Result != "completed" {
			t.Fatalf("poll cycle result=%q admission=%+v", cycle.Result, cycle.Admission)
		}
		return cycle.Admission
	}

	stdout, stderr, err := runPoll()
	if err != nil {
		t.Fatalf("initial poll-discovery failed: %v\nstdout=%s\nstderr=%s", err, stdout, stderr)
	}
	initial := decodeCycle(stdout)
	if initial.CandidatesSeen != 1 || initial.CandidatesEligible != 1 || len(initial.Items) != 1 || len(initial.Items[0].Admissions) != 1 {
		t.Fatalf("initial admission=%+v", initial)
	}
	jobID := initial.Items[0].Admissions[0].ControlJobID
	if err := domain.ValidateEntityID(domain.KindJob, jobID); err != nil {
		t.Fatalf("initial job id %q invalid: %v", jobID, err)
	}
	if initial.Reconciliation == nil || initial.Reconciliation.Matched != 0 || initial.Reconciliation.Cancelled != 0 {
		t.Fatalf("initial reconciliation=%+v", initial.Reconciliation)
	}

	raw, err := os.ReadFile(discoveryPath)
	if err != nil {
		t.Fatal(err)
	}
	var emptyReport map[string]any
	if err := json.Unmarshal(raw, &emptyReport); err != nil {
		t.Fatal(err)
	}
	repositories, ok := emptyReport["repositories"].([]any)
	if !ok || len(repositories) != 1 {
		t.Fatalf("discovery repositories shape=%T %v", emptyReport["repositories"], emptyReport["repositories"])
	}
	repository, ok := repositories[0].(map[string]any)
	if !ok {
		t.Fatalf("discovery repository shape=%T", repositories[0])
	}
	repository["candidates"] = []any{}
	emptyReport["source_candidates"] = 0
	raw, err = json.Marshal(emptyReport)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(discoveryPath, raw, 0o600); err != nil {
		t.Fatal(err)
	}

	stdout, stderr, err = runPoll()
	if err != nil {
		t.Fatalf("absence poll-discovery failed: %v\nstdout=%s\nstderr=%s", err, stdout, stderr)
	}
	absence := decodeCycle(stdout)
	if absence.CandidatesSeen != 0 || len(absence.Items) != 0 {
		t.Fatalf("absence admission=%+v", absence)
	}
	reconciliation := absence.Reconciliation
	if reconciliation == nil || reconciliation.Scanned != 1 || reconciliation.Matched != 1 || reconciliation.Cancelled != 1 || len(reconciliation.Items) != 1 {
		t.Fatalf("absence reconciliation=%+v admission=%+v", reconciliation, absence)
	}
	item := reconciliation.Items[0]
	if item.JobID != jobID || item.RepositoryID != localEvidenceRepositoryID || item.PullNumber != scenario.pullNumber || item.Reason != "absent_from_complete_discovery" || item.Result != "cancelled" {
		t.Fatalf("reconciliation item=%+v want job %q", item, jobID)
	}
	status, body, _ := harness.Request(t, http.MethodGet, base+"/v1/control/jobs/"+jobID, controlReader, "", nil)
	if status != http.StatusOK {
		t.Fatalf("read reconciled job status=%d body=%s", status, body)
	}
	var job struct {
		State string `json:"state"`
	}
	if err := json.Unmarshal(body, &job); err != nil {
		t.Fatalf("decode reconciled job: %v\n%s", err, body)
	}
	if job.State != string(domain.JobCancelled) {
		t.Fatalf("reconciled job state=%q, want cancelled", job.State)
	}
}

func TestLocalDiscoveryWorkflowFilterNeedsExactDiffEvidence(t *testing.T) {
	scenario := localEvidencePushScenario()
	bridgeBin := harness.BuildBridge(t)
	valkeyAddr := startValkey(t)
	jwks, key, _ := harness.StartJWKS(t)
	poolID, _, profileID, sourceID := seedRuntimeEntities(t, valkeyAddr)
	base := harness.StartControlPlanes(t, valkeyAddr, jwks.URL, jwks.URL+"/jwks.json", "", "control")
	controlReader := harness.ControlToken(t, key, jwks.URL, "control:read")
	controlWriter := harness.ControlToken(t, key, jwks.URL, "control:write")

	repo := "GroepOnline/private-evidence"
	owner, repoName, ok := strings.Cut(repo, "/")
	if !ok {
		t.Fatalf("repo %q is not owner/repo", repo)
	}
	headSHA := strings.Repeat("1", 40)
	treeSHA := strings.Repeat("2", 40)
	trigger := "on:\n  push:\n    branches: [main]\n    paths:\n      - checked.txt"
	content := localEvidenceWorkflowYAMLWithTrigger(scenario, trigger)
	workflowBlobSHA := localEvidenceGitBlobSHA(content)
	const resolverToken = "discovery-filter-resolver-token"
	const checksToken = "discovery-filter-checks-token"
	github, _ := startFakeGitHubAPI(t, owner, repoName, scenario.branch, headSHA, treeSHA, resolverToken, checksToken, fakeGitHubFile{path: scenario.workflowPath(), sha: workflowBlobSHA, content: content})
	policyPath := writeLocalEvidencePolicy(t, scenario, repo, poolID, sourceID, profileID)
	routeInventoryPath := writeLocalEvidenceRouteInventory(t, repo)
	classifierPath := writeLocalEvidenceClassifier(t, scenario, workflowBlobSHA)
	resolverTokenFile := writeLocalEvidenceSecret(t, "resolver-token", resolverToken)
	discoveryPath := writeLocalEvidenceDiscoveryReport(t, scenario, repo, headSHA, treeSHA)

	stdout, stderr, err := runLocalEvidenceDiscoveryCommand(t, scenario, bridgeBin, base, policyPath, discoveryPath, github.URL, resolverTokenFile, routeInventoryPath, classifierPath, controlWriter)
	if err == nil {
		t.Fatalf("paths-filtered discovery without exact diff evidence unexpectedly succeeded stdout=%s stderr=%s", stdout, stderr)
	}
	report := decodeLocalEvidenceDiscoveryReport(t, stdout)
	if len(report.Items) != 1 || len(report.Items[0].Admissions) != 1 {
		t.Fatalf("discovery report shape=%+v stdout=%s", report, stdout)
	}
	admission := report.Items[0].Admissions[0]
	if admission.AdmissionReason != "workflow_filter_binding_unverified" || admission.ControlJobID != "" {
		t.Fatalf("paths-filtered discovery was not fail-closed: %+v", admission)
	}
	if count := listLocalEvidenceJobCount(t, base, controlReader); count != 0 {
		t.Fatalf("paths-filtered discovery created %d control-plane jobs", count)
	}
}

func runLocalEvidenceScenario(t *testing.T, scenario localEvidenceScenario) {
	t.Helper()
	runLocalEvidenceScenarioWithIngress(t, scenario, localEvidenceWebhookIngress)
}

func runLocalEvidenceScenarioWithIngress(t *testing.T, scenario localEvidenceScenario, ingressMode localEvidenceIngressMode) {
	runnerBin := harness.BuildRunner(t)
	bridgeBin := harness.BuildBridge(t)
	valkeyAddr := startValkey(t)
	harness.ActivateDrainedJobConcurrencyIdentityCutover(t, valkeyAddr)
	jwks, key, _ := harness.StartJWKS(t)
	poolID, systemID, profileID, sourceID := seedRuntimeEntitiesWithTiming(t, valkeyAddr, 15000, 15000)
	const gitToken = "private-git-token"
	brokerURL, brokerSecret := startFakeGitHubAppBroker(t, gitToken)
	base := harness.StartControlPlanesWithEnv(t, valkeyAddr, jwks.URL, jwks.URL+"/jwks.json", "", "control,node,telemetry", map[string]string{
		"CHEF_ACCEPT_TTL_MS":         "15000",
		"CHEF_RUNNING_LEASE_TTL_MS":  "15000",
		"CHEF_REAPER_INTERVAL_MS":    "100",
		"CHEF_HEARTBEAT_INTERVAL_MS": "100",
		"CHEF_FAILOVER_BUDGET_MS":    "100",
		"CHEF_SELF_FENCE_MARGIN_MS":  "20",
		"CHEF_GITHUB_API_BASE_URL":   brokerURL,
		"CHEF_TEST_GH_APP_SECRET":    brokerSecret,
		"CHEF_CREDENTIAL_LEDGER_KEY": "0102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f20",
	})
	controlReader := harness.ControlToken(t, key, jwks.URL, "control:read")
	controlEvidence := harness.ControlToken(t, key, jwks.URL, "control:read control:lease:worker")
	controlWriter := harness.ControlToken(t, key, jwks.URL, "control:write")
	fixture := createLocalEvidenceGitRemote(t, scenario, gitToken)
	remoteBase, repo, headSHA, treeSHA, gitCAFile := fixture.remoteBase, fixture.repo, fixture.headSHA, fixture.treeSHA, fixture.caFile
	executionHeadSHA := fixture.executionHeadSHA(scenario)
	executionTreeSHA := fixture.executionTreeSHA(scenario)
	executionWorkflowBlobSHA := fixture.executionWorkflowBlobSHA(scenario)
	candidateWorkflow := append([]byte(nil), fixture.workflow...)
	executionWorkflow := fixture.executionWorkflow(scenario, candidateWorkflow)
	owner, repoName, ok := strings.Cut(repo, "/")
	if !ok {
		t.Fatalf("repo %q is not owner/repo", repo)
	}

	const resolverToken = "resolver-token"
	const checksToken = "checks-token"
	const webhookSecret = "webhook-secret"
	apiFiles := []fakeGitHubFile{{path: scenario.workflowPath(), sha: fixture.workflowBlobSHA, content: candidateWorkflow}}
	if scenario.toolchainGoMod {
		goMod := localEvidenceGoMod()
		apiFiles = append(apiFiles, fakeGitHubFile{path: "go.mod", sha: localEvidenceGitBlobSHA(goMod), content: goMod})
	}
	github, checks := startFakeGitHubAPI(t, owner, repoName, scenario.branch, headSHA, treeSHA, resolverToken, checksToken, apiFiles...)
	if scenario.secondaryCheckout {
		checks.setSecondaryRepository(fixture.secondarySHA, fixture.secondaryTreeSHA)
	}
	if scenario.eventType == "pull_request" {
		checks.setPullMerge(scenario.pullNumber, fixture.mergeSHA, fixture.mergeTreeSHA, fixture.baseSHA, fixture.headSHA)
		checks.setFileAtCommit(fixture.mergeSHA, fakeGitHubFile{path: scenario.workflowPath(), sha: fixture.mergeWorkflowBlobSHA, content: executionWorkflow})
		if scenario.toolchainGoMod {
			goMod := localEvidenceGoMod()
			checks.setFileAtCommit(fixture.mergeSHA, fakeGitHubFile{path: "go.mod", sha: localEvidenceGitBlobSHA(goMod), content: goMod})
		}
	}
	if scenario.eventType == "merge_group" {
		checks.setRefCommit("refs/heads/"+scenario.branch, fixture.headSHA, fixture.treeSHA, []string{fixture.baseSHA, fixture.candidateSHA})
		checks.setFileAtCommit(fixture.headSHA, fakeGitHubFile{path: scenario.workflowPath(), sha: fixture.workflowBlobSHA, content: executionWorkflow})
		if scenario.toolchainGoMod {
			goMod := localEvidenceGoMod()
			checks.setFileAtCommit(fixture.headSHA, fakeGitHubFile{path: "go.mod", sha: localEvidenceGitBlobSHA(goMod), content: goMod})
		}
	}
	policyPath := writeLocalEvidencePolicy(t, scenario, repo, poolID, sourceID, profileID)
	routeInventoryPath := writeLocalEvidenceRouteInventory(t, repo)
	classifierPath := writeLocalEvidenceClassifier(t, scenario, executionWorkflowBlobSHA)
	secretPath := writeLocalEvidenceSecret(t, "webhook-secret", webhookSecret)
	resolverTokenFile := writeLocalEvidenceSecret(t, "resolver-token", resolverToken)
	var createdJobID string
	if ingressMode == localEvidenceWebhookIngress {
		webhookURL := startLocalEvidenceWebhook(t, bridgeBin, base, policyPath, secretPath, github.URL, resolverTokenFile, routeInventoryPath, classifierPath, controlWriter)

		staleHeadSHA := mutatedLocalEvidenceSHA(headSHA)
		staleStatus, staleBody := postLocalEvidenceSignedEvent(t, webhookURL, webhookSecret, scenario.eventType, "local-direct-42184a6d-96f1-df60-b572-c4038ad765a5"+scenario.eventType, localEvidenceScenarioPayload(t, scenario, repo, staleHeadSHA, treeSHA, fixture.baseSHA))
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

		if scenario.eventType == "merge_group" {
			queueRef := "refs/heads/" + scenario.branch
			for _, probe := range []struct {
				name       string
				mutate     func()
				wantReason string
			}{
				{
					name: "wrong-parent",
					mutate: func() {
						checks.setRefCommit(queueRef, fixture.headSHA, fixture.treeSHA, []string{fixture.candidateSHA, fixture.baseSHA})
					},
					wantReason: "stale_source_head",
				},
				{
					name: "missing-queue-ref",
					mutate: func() {
						checks.setRefCommit(queueRef, fixture.headSHA, fixture.treeSHA, []string{fixture.baseSHA, fixture.candidateSHA})
						checks.deleteRef(queueRef)
					},
					wantReason: "merge_group_ref_missing",
				},
			} {
				probe.mutate()
				probeStatus, probeBody := postLocalEvidenceSignedEvent(t, webhookURL, webhookSecret, scenario.eventType, "local-direct-delivery-"+probe.name, localEvidenceScenarioPayload(t, scenario, repo, headSHA, treeSHA, fixture.baseSHA))
				var probeIngress struct {
					AdmissionReason string `json:"admission_reason"`
				}
				if err := json.Unmarshal(probeBody, &probeIngress); err != nil {
					t.Fatalf("decode merge_group %s ingress response %q: %v", probe.name, probeBody, err)
				}
				if probeStatus != http.StatusBadGateway || probeIngress.AdmissionReason != probe.wantReason {
					t.Fatalf("merge_group %s status=%d body=%s, want fail-closed %s", probe.name, probeStatus, probeBody, probe.wantReason)
				}
			}
			checks.setRefCommit(queueRef, fixture.headSHA, fixture.treeSHA, []string{fixture.baseSHA, fixture.candidateSHA})
		}

		status, body := postLocalEvidenceSignedEvent(t, webhookURL, webhookSecret, scenario.eventType, "local-direct-9ec43d5e-ba9d-65b3-4d07-cb6b589d56e0"+scenario.eventType, localEvidenceScenarioPayload(t, scenario, repo, headSHA, treeSHA, fixture.baseSHA))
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
		wantKey := localEvidenceIdempotencyKey(repo, scenario, executionHeadSHA)
		if admissionResult.IdempotencyKey != wantKey {
			t.Fatalf("idempotency key=%q want %q", admissionResult.IdempotencyKey, wantKey)
		}
	} else {
		createdJobID = runLocalEvidenceDiscoveryAdmission(t, scenario, bridgeBin, base, controlReader, controlWriter, policyPath, github.URL, resolverTokenFile, routeInventoryPath, classifierPath, repo, headSHA, treeSHA, executionHeadSHA, fixture.baseSHA)
	}

	checks.mu.Lock()
	resolverCalls := append([]string(nil), checks.resolverCalls...)
	checks.mu.Unlock()
	wantRefCall := "/repos/" + repo + "/git/ref/heads/" + scenario.branch
	if scenario.eventType == "pull_request" {
		wantRefCall = "/repos/" + repo + "/git/ref/pull/" + strconv.Itoa(scenario.pullNumber) + "/merge"
	}
	wantCommitCall := "/repos/" + repo + "/commits/" + executionHeadSHA
	wantContentsCall := "/repos/" + repo + "/contents/" + scenario.workflowPath()
	staleResolverCalls := []string{wantRefCall}
	validResolverCalls := []string{wantRefCall, wantCommitCall, wantContentsCall}
	if scenario.eventType == "pull_request" {
		staleResolverCalls = []string{wantRefCall, wantCommitCall}
		validResolverCalls = []string{wantRefCall, wantCommitCall, wantCommitCall, wantContentsCall}
	}
	if scenario.eventType == "merge_group" {
		validResolverCalls = []string{wantRefCall, wantCommitCall, wantCommitCall, wantContentsCall}
	}
	if scenario.toolchainGoMod {
		validResolverCalls = append(validResolverCalls, "/repos/"+repo+"/contents/go.mod")
	}
	if scenario.secondaryCheckout {
		validResolverCalls = append(validResolverCalls, "/repos/GroepOnline/design-system", "/repos/GroepOnline/design-system/commits/"+fixture.secondarySHA)
	}
	wantResolverCalls := append(append([]string(nil), staleResolverCalls...), validResolverCalls...)
	if scenario.eventType == "merge_group" && ingressMode == localEvidenceWebhookIngress {
		wantResolverCalls = []string{
			wantRefCall,
			wantRefCall, wantCommitCall,
			wantRefCall,
			wantRefCall, wantCommitCall, wantCommitCall, wantContentsCall,
		}
	}
	if ingressMode == localEvidenceDiscoveryIngress {
		wantResolverCalls = append(wantResolverCalls, validResolverCalls...)
	}
	if !slices.Equal(resolverCalls, wantResolverCalls) {
		t.Fatalf("resolver calls=%v want %v", resolverCalls, wantResolverCalls)
	}

	nodeToken := harness.ScopedToken(t, key, jwks.URL, systemID, "")
	proveLocalEvidenceExecution(t, localEvidenceExecutionInput{
		scenario:         scenario,
		runnerBin:        runnerBin,
		bridgeBin:        bridgeBin,
		base:             base,
		controlReader:    controlReader,
		controlEvidence:  controlEvidence,
		controlWriter:    controlWriter,
		createdJobID:     createdJobID,
		systemID:         systemID,
		poolID:           poolID,
		profileID:        profileID,
		repo:             repo,
		headSHA:          executionHeadSHA,
		treeSHA:          executionTreeSHA,
		workflowBlobSHA:  executionWorkflowBlobSHA,
		remoteBase:       remoteBase,
		gitCAFile:        gitCAFile,
		gitToken:         gitToken,
		caRequired:       true,
		acceptLeaseMS:    15000,
		runningLeaseMS:   15000,
		materializeMS:    10000,
		logMarker:        scenario.expectedLogMarker(),
		expectedExitCode: scenario.expectedExitCode,
		probeFile:        "checked.txt",
		probeContent:     "exact-content\n",
		githubURL:        github.URL,
		checksToken:      checksToken,
		checks:           checks,
		nodeToken:        nodeToken,
	})
}

type localEvidenceExecutionInput struct {
	scenario          localEvidenceScenario
	runnerBin         string
	bridgeBin         string
	base              string
	controlReader     string
	controlEvidence   string
	controlWriter     string
	createdJobID      string
	systemID          string
	poolID            string
	profileID         string
	repo              string
	headSHA           string
	treeSHA           string
	workflowBlobSHA   string
	remoteBase        string
	gitCAFile         string
	gitToken          string
	caRequired        bool
	acceptLeaseMS     int
	runningLeaseMS    int
	materializeMS     int
	probeFile         string
	logMarker         string
	expectedExitCode  int
	probeContent      string
	commandParts      []string
	triggerEvents     []string
	concurrencyGroup  string
	concurrencyCancel *bool
	githubURL         string
	checksToken       string
	checks            *fakeGitHubAPI
	nodeToken         string
}

func proveLocalEvidenceExecution(t *testing.T, in localEvidenceExecutionInput) {
	t.Helper()
	status, jobBody, _ := harness.Request(t, http.MethodGet, in.base+"/v1/control/jobs/"+in.createdJobID, in.controlReader, "", nil)
	if status != http.StatusOK {
		t.Fatalf("read admitted job status=%d body=%s", status, jobBody)
	}
	var admittedJob domain.Job
	if err := json.Unmarshal(jobBody, &admittedJob); err != nil {
		t.Fatalf("decode admitted job: %v\n%s", err, jobBody)
	}
	status, listBody, _ := harness.Request(t, http.MethodGet, in.base+"/v1/control/jobs", in.controlReader, "", nil)
	if status != http.StatusOK {
		t.Fatalf("list admitted jobs status=%d body=%s", status, listBody)
	}
	var jobPage struct {
		Items []domain.Job `json:"items"`
	}
	if err := json.Unmarshal(listBody, &jobPage); err != nil {
		t.Fatalf("decode admitted job list: %v\n%s", err, listBody)
	}
	if len(jobPage.Items) != 1 || jobPage.Items[0].ID != in.createdJobID {
		t.Fatalf("stale provenance created extra control-plane jobs: %#v", jobPage.Items)
	}
	status, deniedReadBody, _ := harness.Request(t, http.MethodGet, in.base+"/v1/control/jobs/"+in.createdJobID, in.controlWriter, "", nil)
	if status != http.StatusForbidden {
		t.Fatalf("write-only admission credential read status=%d body=%s", status, deniedReadBody)
	}
	status, deniedWriteBody, _ := harness.Request(t, http.MethodPost, in.base+"/v1/control/jobs", in.controlReader, "{}", nil)
	if status != http.StatusForbidden {
		t.Fatalf("read-only evidence credential write status=%d body=%s", status, deniedWriteBody)
	}
	if admittedJob.Impact == nil {
		t.Fatal("admitted job misses canonical impact")
	}
	impact := admittedJob.Impact
	commandParts := in.commandParts
	if len(commandParts) == 0 {
		commandParts = []string{in.scenario.executionCommand(), "SMART_STEP_LEAK+x", "SMART_PORTABLE_GLOBAL=workflow", "SMART_PORTABLE_JOB=job", "--noprofile --norc", "cd -- ", "nested-content"}
	}
	missingCommandParts := make([]string, 0)
	for _, part := range commandParts {
		if !strings.Contains(impact.Command, part) {
			missingCommandParts = append(missingCommandParts, part)
		}
	}
	wantFreshnessRef := "refs/heads/" + in.scenario.branch
	if in.scenario.eventType == "pull_request" {
		wantFreshnessRef = "refs/pull/" + strconv.Itoa(in.scenario.pullNumber) + "/merge"
	}
	if impact.Repo != in.repo || impact.HeadSHA != in.headSHA || impact.TreeSHA != in.treeSHA || impact.FreshnessRef != wantFreshnessRef || impact.Command == in.scenario.executionCommand() || len(missingCommandParts) != 0 || !impact.UnknownChanges {
		t.Fatalf("canonical impact=%+v missing_command_parts=%q", impact, missingCommandParts)
	}
	if impact.DependencyClosure == nil || len(impact.DependencyClosure) != 0 {
		t.Fatalf("canonical dependency closure lost empty-array shape: %#v", impact.DependencyClosure)
	}
	if in.scenario.toolchainNode {
		if len(impact.ToolchainRequirements) != 1 || impact.ToolchainRequirements[0].Toolchain != domain.ToolchainNode || impact.ToolchainRequirements[0].VersionSpec != "22" || impact.ToolchainRequirements[0].Action != "actions/setup-node@49933ea5288caeca8642d1e84afbd3f7d6820020" {
			t.Fatalf("canonical toolchain requirements=%+v", impact.ToolchainRequirements)
		}
	} else if in.scenario.toolchainGoMod {
		if len(impact.ToolchainRequirements) != 1 || impact.ToolchainRequirements[0].Toolchain != domain.ToolchainGo || impact.ToolchainRequirements[0].VersionSpec != "1.23.0" || impact.ToolchainRequirements[0].Action != "actions/setup-go@40f1582b2485089dde7abd97c1529aa768e1baff" {
			t.Fatalf("canonical go toolchain requirements=%+v", impact.ToolchainRequirements)
		}
	} else if in.scenario.toolchainUV {
		if len(impact.ToolchainRequirements) != 1 || impact.ToolchainRequirements[0].Toolchain != domain.ToolchainUV || impact.ToolchainRequirements[0].VersionSpec != "0.13.15" || impact.ToolchainRequirements[0].Action != "astral-sh/setup-uv@36300bab3f61b84e19f32b6bd26b7897f3c7e951" {
			t.Fatalf("canonical uv toolchain requirements=%+v", impact.ToolchainRequirements)
		}
	} else if in.scenario.toolchainRust {
		if len(impact.ToolchainRequirements) != 1 || impact.ToolchainRequirements[0].Toolchain != domain.ToolchainRust || impact.ToolchainRequirements[0].VersionSpec != "1.98.0" || impact.ToolchainRequirements[0].Action != "dtolnay/rust-toolchain@39008827e6b4319a349e9a42dfc90579dd25f1ca" || !slices.Equal(impact.ToolchainRequirements[0].Components, []string{domain.ToolchainComponentClippy, domain.ToolchainComponentRustfmt}) {
			t.Fatalf("canonical rust toolchain requirements=%+v", impact.ToolchainRequirements)
		}
	} else if len(impact.ToolchainRequirements) != 0 {
		t.Fatalf("unexpected canonical toolchain requirements=%+v", impact.ToolchainRequirements)
	}
	if impact.SourceEvent == nil || impact.SourceEvent.EventType != in.scenario.eventType || impact.SourceEvent.Ref != in.scenario.sourceEventRef || impact.SourceEvent.PullNumber != in.scenario.pullNumber || impact.SourceEvent.WorkflowPath != in.scenario.workflowPath() || impact.SourceEvent.WorkflowJobID != in.scenario.jobID() || impact.SourceEvent.WorkflowBlobSHA != in.workflowBlobSHA {
		t.Fatalf("canonical source event=%+v", impact.SourceEvent)
	}
	triggerEvents := in.triggerEvents
	if len(triggerEvents) == 0 {
		triggerEvents = []string{in.scenario.eventType}
	}
	if !slices.Equal(impact.SourceEvent.TriggerEvents, triggerEvents) || impact.SourceEvent.ExecutionSemantics != in.scenario.executionSemantics || impact.SourceEvent.SelectorState != "STATIC" || !impact.SourceEvent.TargetUntrustedEphemeral {
		t.Fatalf("canonical classification evidence=%+v want triggers=%q", impact.SourceEvent, triggerEvents)
	}
	if impact.SourceEvent.Capabilities == nil || impact.SourceEvent.Capabilities.WritePermissions == nil || impact.SourceEvent.Capabilities.SecretReferences == nil {
		t.Fatalf("canonical capability evidence incomplete: %+v", impact.SourceEvent.Capabilities)
	}
	wantGroup := "local-evidence-" + in.scenario.sourceEventRef
	wantCancel := false
	if in.scenario.eventType == "pull_request" {
		wantGroup = fmt.Sprintf("local-evidence-%d", in.scenario.pullNumber)
		wantCancel = true
	}
	if in.concurrencyGroup != "" {
		wantGroup = in.concurrencyGroup
	}
	if in.concurrencyCancel != nil {
		wantCancel = *in.concurrencyCancel
	}
	if impact.SourceEvent.Concurrency == nil || impact.SourceEvent.Concurrency.Group != wantGroup || impact.SourceEvent.Concurrency.CancelInProgress != wantCancel {
		t.Fatalf("canonical concurrency evidence=%+v want group=%q cancel=%v", impact.SourceEvent.Concurrency, wantGroup, wantCancel)
	}

	proveLocalEvidenceAuthenticatedMaterialization(t, in.remoteBase, in.gitCAFile, in.gitToken, *impact, in.caRequired, in.probeFile, in.probeContent)

	acceptLeaseMS := in.acceptLeaseMS
	if acceptLeaseMS == 0 {
		acceptLeaseMS = 15000
	}
	runningLeaseMS := in.runningLeaseMS
	if runningLeaseMS == 0 {
		runningLeaseMS = 15000
	}
	materializeMS := in.materializeMS
	if materializeMS == 0 {
		materializeMS = 10000
	}
	attemptID := offeredAttemptIDForJob(t, in.base, in.controlReader, in.createdJobID)
	tokenFile := filepath.Join(t.TempDir(), "node-token")
	if err := os.WriteFile(tokenFile, []byte(in.nodeToken), 0o600); err != nil {
		t.Fatal(err)
	}
	workspaceRoot := filepath.Join(t.TempDir(), "workspaces")
	ctx, cancel := contextWithLocalEvidenceTimeout(t)
	defer cancel()
	runner := exec.CommandContext(ctx, in.runnerBin,
		"--run-next", "--derive-job-command", "--node-endpoints", "http://127.0.0.1:1,"+in.base, "--system-id", in.systemID, "--token-file", tokenFile,
		"--cpu-millis", "100", "--memory-bytes", "67108864", "--disk-bytes", "1073741824", "--available-slots", "1",
		"--heartbeat-interval-ms", "100", "--accept-ttl-ms", strconv.Itoa(acceptLeaseMS), "--running-lease-ttl-ms", strconv.Itoa(runningLeaseMS),
		"--reaper-interval-ms", "100", "--failover-budget-ms", "100", "--self-fence-margin-ms", "20", "--output-drain-timeout-ms", "1000", "--offline-log-buffer-bytes", "65536", "--node-max-response-bytes", "65536",
		"--workspace-root", workspaceRoot, "--git-base-url", in.remoteBase, "--git-ca-file", in.gitCAFile, "--repo-materialize-timeout-ms", strconv.Itoa(materializeMS), "--toolchain-probe-timeout-ms", strconv.Itoa(materializeMS), "--exec-env-allow", "PATH",
	)
	out, err := runner.CombinedOutput()
	runnerOut := string(out)
	safeRunnerOut := redactLocalEvidenceSecretMaterial(runnerOut, in.gitToken, in.checksToken)
	expectedExitCode := in.expectedExitCode
	if expectedExitCode == 0 {
		if err != nil {
			t.Fatalf("derived chef-runner err=%v out=%s", err, safeRunnerOut)
		}
	} else {
		var exitErr *exec.ExitError
		if !errors.As(err, &exitErr) || exitErr.ExitCode() != expectedExitCode {
			t.Fatalf("derived chef-runner err=%v out=%s, want exit code %d", err, safeRunnerOut, expectedExitCode)
		}
	}
	if strings.Contains(runnerOut, in.gitToken) || strings.Contains(runnerOut, base64.StdEncoding.EncodeToString([]byte("x-access-token:"+in.gitToken))) {
		t.Fatalf("runner output leaks git credential material: %s", safeRunnerOut)
	}
	wantOK := "true"
	if expectedExitCode != 0 {
		wantOK = "false"
	}
	if !strings.Contains(runnerOut, `"attempt_id":"`+attemptID+`"`) || !strings.Contains(runnerOut, `"exit_code":`+strconv.Itoa(expectedExitCode)) || !strings.Contains(runnerOut, `"ok":`+wantOK) {
		t.Fatalf("runner output does not prove derived attempt %q with exit %d: %s", attemptID, expectedExitCode, safeRunnerOut)
	}
	entries, err := os.ReadDir(workspaceRoot)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("derived execution leaked workspace entries=%v", entries)
	}
	_ = waitForAttemptLog(t, in.base, in.controlReader, attemptID, in.logMarker)
	completion := waitForLocalCompletionEvent(t, in.base, in.controlReader, attemptID)
	wantState := string(domain.AttemptSucceeded)
	wantOutcome := string(domain.OutcomeClassPassed)
	wantConclusion := "success"
	if expectedExitCode != 0 {
		wantState = string(domain.AttemptFailed)
		wantOutcome = string(domain.OutcomeClassFailed)
		wantConclusion = "failure"
	}
	if completion.Data["state"] != wantState || completion.Data["outcome_class"] != wantOutcome {
		t.Fatalf("completion state/outcome=%q/%q want %q/%q", completion.Data["state"], completion.Data["outcome_class"], wantState, wantOutcome)
	}
	measuredUsage, measuredOK := completion.Data["measured_usage"].(float64)
	if !measuredOK || measuredUsage < 1 || measuredUsage > 30 {
		t.Fatalf("completion measured_usage=%v, want bounded positive wall-clock seconds", completion.Data["measured_usage"])
	}
	measuredDurationMS, durationOK := completion.Data["measured_duration_ms"].(float64)
	if !durationOK || measuredDurationMS < 1 || measuredDurationMS > 30000 {
		t.Fatalf("completion measured_duration_ms=%v, want bounded positive wall-clock milliseconds", completion.Data["measured_duration_ms"])
	}
	if measuredDurationMS > measuredUsage*1000 || measuredDurationMS <= (measuredUsage-1)*1000 {
		t.Fatalf("completion measured_duration_ms=%v inconsistent with ceiling measured_usage seconds=%v", measuredDurationMS, measuredUsage)
	}
	logComplete, logCompleteOK := completion.Data["log_complete"].(bool)
	if !logCompleteOK || logComplete == in.scenario.expectIncompleteLogs {
		t.Fatalf("completion log_complete=%v, want exact %v", completion.Data["log_complete"], !in.scenario.expectIncompleteLogs)
	}
	t.Logf("measured usage=%v seconds measured duration=%v milliseconds", measuredUsage, measuredDurationMS)

	deniedStatus, deniedBody, _ := harness.Request(t, http.MethodPost, in.base+"/v1/control/exclusive-leases/acquire", in.controlReader, `{"key":"worker:smart-ci-evidence:projection","holder_id":"read-only-denied","ttl_ms":1000}`, nil)
	if deniedStatus != http.StatusForbidden {
		t.Fatalf("read-only control token acquired worker lease status=%d body=%s", deniedStatus, deniedBody)
	}

	githubTokenFile := writeLocalEvidenceSecret(t, "github-token", in.checksToken)
	cursorFile := filepath.Join(t.TempDir(), "evidence-cursor")
	runPublisher := func(cursor string) (string, string, error) {
		t.Helper()
		args := []string{
			"publish-local-evidence",
			"--control-url", in.base,
			"--telemetry-url", in.base,
			"--github-api-url", in.githubURL,
			"--github-token-file", githubTokenFile,
			"--cursor-file", cursor,
			"--lease-key", "worker:smart-ci-evidence:projection",
			"--lease-holder-id", "integration-projector-" + in.scenario.eventType,
			"--lease-ttl", "21s",
			"--lease-renew-interval", "500ms",
			"--max-events", "500",
		}
		cmd := exec.CommandContext(t.Context(), in.bridgeBin, args...)
		cmd.Env = append(os.Environ(), "CHEF_AUTH_TOKEN="+in.controlEvidence)
		var stdout, stderr bytes.Buffer
		cmd.Stdout = &stdout
		cmd.Stderr = &stderr
		err := cmd.Run()
		return stdout.String(), stderr.String(), err
	}
	stdout, stderr, err := runPublisher(cursorFile)
	if err != nil {
		t.Fatalf("publish-local-evidence failed: %v\nstderr=%s\nstdout=%s", err, redactLocalEvidenceSecretMaterial(stderr, in.gitToken, in.checksToken), redactLocalEvidenceSecretMaterial(stdout, in.gitToken, in.checksToken))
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
	in.checks.mu.Lock()
	createdCount := len(in.checks.created)
	var createdRun, createBody map[string]any
	if createdCount != 0 {
		createdRun = in.checks.created[0]
		createBody = in.checks.createBodies[0]
	}
	in.checks.mu.Unlock()
	if createdCount != 1 {
		t.Fatalf("created check count=%d", createdCount)
	}
	if createdRun["name"] != "local/smart-ci" || createdRun["head_sha"] != in.headSHA || createdRun["external_id"] != "smart-local-ci:v1:"+in.createdJobID+":"+attemptID {
		t.Fatalf("created check run=%#v", createdRun)
	}
	eventDigest, _ := completion.Data["executor_digest"].(string)
	if createBody["status"] != "completed" || createBody["conclusion"] != wantConclusion || createBody["details_url"] != in.base+"/v1/telemetry/attempts/"+attemptID {
		t.Fatalf("created check body identity=%#v", createBody)
	}
	output, ok := createBody["output"].(map[string]any)
	if !ok {
		t.Fatalf("created check output missing: %#v", createBody)
	}
	text, _ := output["text"].(string)
	for _, required := range []string{in.headSHA, in.treeSHA, eventDigest, in.createdJobID, attemptID, in.systemID, in.poolID, in.profileID, "log_complete"} {
		if !strings.Contains(text, required) {
			t.Fatalf("check output omits exact evidence %q:\n%s", required, text)
		}
	}
	if in.scenario.executionTimeoutSec != 0 {
		expectedTimeout := fmt.Sprintf("<code>&#34;%d&#34;</code>", in.scenario.executionTimeoutSec)
		for _, required := range []string{"execution_timeout_sec", expectedTimeout} {
			if !strings.Contains(text, required) {
				t.Fatalf("check output omits exact timeout evidence %q:\n%s", required, text)
			}
		}
	}
	gitBasic := base64.StdEncoding.EncodeToString([]byte("x-access-token:" + in.gitToken))
	if strings.Contains(text, in.logMarker) || strings.Contains(text, in.checksToken) || strings.Contains(stdout+stderr, in.checksToken) || strings.Contains(text, in.gitToken) || strings.Contains(text, gitBasic) || strings.Contains(stdout+stderr, in.gitToken) || strings.Contains(stdout+stderr, gitBasic) {
		t.Fatalf("publisher output violates evidence boundary stdout=%q stderr=%q text=%q", redactLocalEvidenceSecretMaterial(stdout, in.gitToken, in.checksToken), redactLocalEvidenceSecretMaterial(stderr, in.gitToken, in.checksToken), redactLocalEvidenceSecretMaterial(text, in.gitToken, in.checksToken))
	}
	cursorRaw, err := os.ReadFile(cursorFile)
	if err != nil || strings.TrimSpace(string(cursorRaw)) == "" {
		t.Fatalf("evidence cursor missing or unreadable: %q err=%v", string(cursorRaw), err)
	}

	secondCursor := filepath.Join(t.TempDir(), "evidence-cursor-second")
	stdout, stderr, err = runPublisher(secondCursor)
	if err != nil {
		t.Fatalf("second publish-local-evidence failed: %v\nstderr=%s\nstdout=%s", err, redactLocalEvidenceSecretMaterial(stderr, in.gitToken, in.checksToken), redactLocalEvidenceSecretMaterial(stdout, in.gitToken, in.checksToken))
	}
	in.checks.mu.Lock()
	createdCount = len(in.checks.created)
	patchedCount := len(in.checks.patched)
	in.checks.mu.Unlock()
	if createdCount != 1 || patchedCount != 1 {
		t.Fatalf("dedupe convergence created=%d patched=%d, want 1/1", createdCount, patchedCount)
	}

	stdout, stderr, err = runPublisher(cursorFile)
	if err != nil {
		t.Fatalf("same-cursor publish-local-evidence failed: %v\nstderr=%s\nstdout=%s", err, redactLocalEvidenceSecretMaterial(stderr, in.gitToken, in.checksToken), redactLocalEvidenceSecretMaterial(stdout, in.gitToken, in.checksToken))
	}
	if err := json.Unmarshal([]byte(stdout), &report); err != nil {
		t.Fatalf("decode same-cursor evidence report %q: %v", stdout, err)
	}
	if report.Published != 0 || report.TerminalError {
		t.Fatalf("same-cursor evidence report=%+v output=%s", report, stdout)
	}
	in.checks.mu.Lock()
	createdCount = len(in.checks.created)
	patchedCount = len(in.checks.patched)
	in.checks.mu.Unlock()
	if createdCount != 1 || patchedCount != 1 {
		t.Fatalf("clean processed-event cursor repeated mutation created=%d patched=%d, want 1/1", createdCount, patchedCount)
	}

	proveLocalParityProjection(t, in, completion)

	releaseInput := map[string]any{
		"tenant_id":       admittedJob.TenantID,
		"pool_id":         admittedJob.PoolID,
		"source_id":       admittedJob.SourceID,
		"profile_id":      admittedJob.ProfileID,
		"priority":        admittedJob.Priority,
		"trust_tier":      admittedJob.TrustTier,
		"handoff_mode":    admittedJob.HandoffMode,
		"estimated_units": admittedJob.EstimatedUnits,
		"idempotency_key": "concurrency-release-probe",
		"impact":          admittedJob.Impact,
	}
	releaseRaw, err := json.Marshal(releaseInput)
	if err != nil {
		t.Fatal(err)
	}
	releaseHeaders := http.Header{}
	releaseHeaders.Set("Idempotency-Key", "concurrency-release-"+in.createdJobID)
	status, releaseBody, _ := harness.Request(t, http.MethodPost, in.base+"/v1/control/jobs", in.controlWriter, string(releaseRaw), releaseHeaders)
	if status != http.StatusCreated {
		t.Fatalf("workflow concurrency admission after terminal release status=%d body=%s, want 201", status, releaseBody)
	}
	t.Logf("direct-source evidence proved repo=%s head=%s tree=%s workflow=%s job=%s exit=%d marker=%q conclusion=%s check=%s", in.repo, in.headSHA, in.treeSHA, in.scenario.workflowPath(), in.scenario.jobID(), expectedExitCode, in.logMarker, wantConclusion, createdRun["name"])
}

func proveLocalParityProjection(t *testing.T, in localEvidenceExecutionInput, completion domain.Event) {
	t.Helper()
	cohortPath := writeLocalEvidenceJSON(t, "parity-cohort.json", map[string]any{
		"schema_version":       "ci03-shadow-cohort/v2",
		"repo":                 in.repo,
		"workflow":             in.scenario.workflowPath(),
		"workflow_name":        "Local Evidence CI",
		"runner_labels":        []string{"chefgroep-ci-oci"},
		"minimum_events":       1,
		"minimum_comparisons":  1,
		"required_event_types": []string{in.scenario.eventType},
		"required_injections":  []string{"none"},
		"required_gates": []map[string]any{{
			"job":                    in.scenario.jobID(),
			"gate":                   in.scenario.jobID(),
			"fixture_duration_scale": 100,
		}},
		"required_checks_evidence": map[string]any{
			"type":                   "documented-required-checks",
			"source_repository":      in.repo,
			"source_sha":             in.headSHA,
			"path":                   "docs/evidence.md",
			"live_branch_protection": "not-verified",
		},
	})
	outputPath := filepath.Join(t.TempDir(), "orchestrator.jsonl")
	cmd := exec.CommandContext(t.Context(), in.bridgeBin,
		"project-parity-evidence",
		"--control-url", in.base,
		"--telemetry-url", in.base,
		"--cohort", cohortPath,
		"--output", outputPath,
		"--stability-min-runs", "2",
		"--window-start", completion.CreatedAt.Add(-time.Minute).UTC().Format(time.RFC3339Nano),
		"--window-end", completion.CreatedAt.Add(time.Minute).UTC().Format(time.RFC3339Nano),
	)
	cmd.Env = append(os.Environ(), "CHEF_AUTH_TOKEN="+in.controlEvidence)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	runErr := cmd.Run()
	var report struct {
		ScannedEvents      int            `json:"scanned_events"`
		CompletionEvents   int            `json:"completion_events"`
		ProjectedRecords   int            `json:"projected_records"`
		SkippedCompletions int            `json:"skipped_completions"`
		SkipReasons        map[string]int `json:"skip_reasons"`
		CostModel          string         `json:"cost_model"`
		WindowStart        string         `json:"window_start"`
		WindowEnd          string         `json:"window_end"`
		ArtifactMode       string         `json:"artifact_mode"`
		CacheState         string         `json:"cache_state"`
	}
	if err := json.Unmarshal(stdout.Bytes(), &report); err != nil {
		t.Fatalf("decode parity projection report %q: %v stderr=%s", stdout.String(), err, stderr.String())
	}
	if report.ScannedEvents == 0 || report.CompletionEvents == 0 || report.WindowStart == "" || report.WindowEnd == "" || report.CostModel != "runner_budget_seconds_microunits_v1" || report.ArtifactMode != "logs-only" || report.CacheState != "disabled" {
		t.Fatalf("parity projection report=%+v stderr=%s", report, stderr.String())
	}
	if runErr != nil {
		t.Fatalf("project-parity-evidence failed: %v\nstderr=%s\nstdout=%s", runErr, stderr.String(), stdout.String())
	}
	if report.ProjectedRecords != 1 || report.SkippedCompletions != 0 {
		t.Fatalf("parity projection report=%+v", report)
	}
	raw, err := os.ReadFile(outputPath)
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(raw)), "\n")
	if len(lines) != 1 {
		t.Fatalf("parity JSONL lines=%d raw=%q", len(lines), raw)
	}
	var record map[string]any
	if err := json.Unmarshal([]byte(lines[0]), &record); err != nil {
		t.Fatalf("decode parity record: %v\n%s", err, lines[0])
	}
	wantRef := in.scenario.sourceEventRef
	if in.scenario.eventType == "pull_request" {
		wantRef = "refs/pull/" + strconv.Itoa(in.scenario.pullNumber) + "/merge"
	}
	wantEventID := "direct-src-v1:" + in.scenario.eventType + ":" + in.repo + ":" + wantRef + ":" + in.headSHA
	for field, want := range map[string]string{
		"event_id":      wantEventID,
		"repo":          in.repo,
		"ref":           wantRef,
		"head_sha":      in.headSHA,
		"workflow":      in.scenario.workflowPath(),
		"job":           in.scenario.jobID(),
		"gate":          in.scenario.jobID(),
		"event_type":    in.scenario.eventType,
		"injection":     "none",
		"cost_model":    "runner_budget_seconds_microunits_v1",
		"cache_state":   "disabled",
		"stability":     "unknown",
		"artifact_mode": "logs-only",
	} {
		if record[field] != want {
			t.Fatalf("parity record %s=%v want %q record=%v", field, record[field], want, record)
		}
	}
	artifacts, ok := record["artifact_hashes"].(map[string]any)
	if !ok || len(artifacts) != 0 {
		t.Fatalf("parity artifact_hashes=%v, want exact empty object", record["artifact_hashes"])
	}
	durationValue, ok := completion.Data["measured_duration_ms"].(float64)
	if !ok {
		t.Fatalf("completion measured duration missing: %+v", completion.Data)
	}
	durationMS := int64(durationValue)
	measuredUsageValue, ok := completion.Data["measured_usage"].(float64)
	if !ok {
		t.Fatalf("completion measured usage missing: %+v", completion.Data)
	}
	wantCostMicros := int64(measuredUsageValue) * 1000000
	if int64(record["duration_ms"].(float64)) != durationMS || int64(record["cost_micros"].(float64)) != wantCostMicros {
		t.Fatalf("parity duration/cost=%v/%v want duration %d and exact budget-second micro-units %d", record["duration_ms"], record["cost_micros"], durationMS, wantCostMicros)
	}
	if record["log_complete"] != completion.Data["log_complete"] {
		t.Fatalf("parity log_complete=%v completion=%v", record["log_complete"], completion.Data["log_complete"])
	}
	wantOutcome := "failure"
	switch completion.Data["outcome_class"] {
	case string(domain.OutcomeClassPassed):
		wantOutcome = "success"
	case string(domain.OutcomeClassTimedOut):
		wantOutcome = "timed_out"
	case string(domain.OutcomeClassSkipped), string(domain.OutcomeClassCancelled), string(domain.OutcomeClassSuperseded):
		wantOutcome = "cancelled"
	}
	if record["outcome"] != wantOutcome || record["outcome_class"] != completion.Data["outcome_class"] {
		t.Fatalf("parity outcome=%v/%v completion outcome=%v", record["outcome"], record["outcome_class"], completion.Data["outcome_class"])
	}
}

func proveLocalEvidenceAuthenticatedMaterialization(t *testing.T, remoteBase, caFile, gitToken string, impact domain.JobImpact, caRequired bool, probeFile, probeContent string) {
	t.Helper()
	workspaceRoot := filepath.Join(t.TempDir(), "materialize-probes")
	newMaterializer := func(token, caPath string) *smartruntime.ExactRepoMaterializer {
		t.Helper()
		materializer, err := smartruntime.NewExactRepoMaterializer(smartruntime.ExactRepoMaterializerConfig{
			WorkspaceRoot:      workspaceRoot,
			RemoteBase:         remoteBase,
			GitToken:           token,
			GitCAFile:          caPath,
			MaterializeTimeout: 15 * time.Second,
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
	if caRequired {
		checkout, err := newMaterializer(gitToken, "").Materialize(t.Context(), "att_auth_no_ca", impact)
		if err == nil {
			_ = checkout.Cleanup()
			t.Fatal("private HTTPS materialization trusted the fixture without the explicit CA bundle")
		}
		assertWorkspaceEmpty()
	}

	checkout, err := newMaterializer(gitToken, caFile).Materialize(t.Context(), "att_auth_positive", impact)
	if err != nil {
		t.Fatalf("authenticated HTTPS materialization failed: %v", err)
	}
	content, err := os.ReadFile(filepath.Join(checkout.Dir, probeFile))
	if err != nil {
		t.Fatal(err)
	}
	if probeContent != "" {
		if string(content) != probeContent {
			t.Fatalf("authenticated checkout content=%q", content)
		}
	} else if len(content) == 0 {
		t.Fatalf("authenticated checkout probe %s is empty", probeFile)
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
	return context.WithTimeout(t.Context(), 120*time.Second)
}
