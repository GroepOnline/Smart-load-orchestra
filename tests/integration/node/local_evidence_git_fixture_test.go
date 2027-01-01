//go:build integration

package node

import (
	"crypto/sha1"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"net/http"
	"net/http/cgi"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	goruntime "runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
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
	return harness.ScaledTimeout(5 * time.Second).String()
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
		return clampTimeoutToRemaining(timeout, time.Until(testDeadline), true)
	}
	return timeout
}

func clampTimeoutToRemaining(timeout, remaining time.Duration, hasDeadline bool) time.Duration {
	if !hasDeadline {
		return timeout
	}
	if remaining <= 0 {
		return 0
	}
	slack := min(time.Second, remaining/2)
	return min(timeout, remaining-slack)
}

func waitForLocalCompletionEvent(t *testing.T, base, operator, attemptID string) domain.Event {
	t.Helper()
	event, err := waitForLocalCompletionEventWithTimeout(
		localCompletionEventTimeout(t),
		attemptID,
		func() (int, []byte) {
			status, body, _ := harness.Request(t, http.MethodGet, base+"/v1/telemetry/events", operator, "", nil)
			return status, body
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	return event
}

func waitForLocalCompletionEventWithTimeout(
	timeout time.Duration,
	attemptID string,
	fetch func() (int, []byte),
) (domain.Event, error) {
	if timeout <= 0 {
		return domain.Event{}, fmt.Errorf("test deadline expired before waiting for attempt.completed event for %q", attemptID)
	}
	deadline := time.Now().Add(timeout) // flake-guard:allow timeout is scaled and clamped by localCompletionEventTimeout
	var lastBody []byte
	for {
		status, body := fetch()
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
						return event, nil
					}
				}
			}
		}
		if time.Now().After(deadline) {
			return domain.Event{}, fmt.Errorf("attempt.completed with executor digest missing for %q; last events status=%d body=%s", attemptID, status, lastBody)
		}
		time.Sleep(50 * time.Millisecond)
	}
}
