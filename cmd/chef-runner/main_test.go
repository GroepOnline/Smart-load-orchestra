package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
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

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/runtime"
	"github.com/coder/websocket"
)

func runCLI(t *testing.T, args ...string) (int, string, string) {
	t.Helper()
	var out, errOut bytes.Buffer
	code := run(args, strings.NewReader(""), &out, &errOut)
	return code, out.String(), errOut.String()
}

func TestVersion(t *testing.T) {
	old := version
	version = "1.2.3"
	defer func() { version = old }()
	code, out, _ := runCLI(t, "--version")
	if code != 0 || !strings.Contains(out, "chef-runner 1.2.3") {
		t.Fatalf("code=%d out=%q", code, out)
	}
}

func TestNoAction(t *testing.T) {
	code, _, errOut := runCLI(t)
	if code != 2 || !strings.Contains(errOut, "action flag") {
		t.Fatalf("code=%d err=%q", code, errOut)
	}
}

func TestMutuallyExclusiveActions(t *testing.T) {
	code, _, errOut := runCLI(t, "--version", "--check-psi")
	if code != 2 || !strings.Contains(errOut, "mutually exclusive") {
		t.Fatalf("code=%d err=%q", code, errOut)
	}
}

func TestUnknownFlag(t *testing.T) {
	if code, _, _ := runCLI(t, "--bogus"); code != 2 {
		t.Fatalf("code=%d", code)
	}
}

// --help is a request for usage, not a flag error, so it exits 0.
func TestHelp(t *testing.T) {
	code, _, errOut := runCLI(t, "--help")
	if code != 0 {
		t.Fatalf("code=%d; want 0", code)
	}
	if !strings.Contains(errOut, "Usage of chef-runner") || !strings.Contains(errOut, "check-psi") {
		t.Fatalf("usage missing from stderr: %q", errOut)
	}
	if code, _, _ := runCLI(t, "-h"); code != 0 {
		t.Fatalf("-h code=%d; want 0", code)
	}
}

// A stray positional argument is a usage error, not something to ignore.
func TestUnexpectedArgument(t *testing.T) {
	for _, args := range [][]string{
		{"--version", "extra"},
		{"--check-psi", "--psi-root", t.TempDir(), "extra"},
	} {
		code, _, errOut := runCLI(t, args...)
		if code != 2 || !strings.Contains(errOut, "unexpected argument") {
			t.Fatalf("%v: code=%d err=%q; want 2 and an unexpected-argument error", args, code, errOut)
		}
	}
}

func psiFixtureDir(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	line := "some avg10=1.00 avg60=0.50 avg300=0.10 total=10\n"
	full := "full avg10=0.10 avg60=0.05 avg300=0.01 total=2\n"
	for name, data := range map[string]string{
		"cpu":    line,
		"memory": line + full,
		"io":     line + full,
	} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(data), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

func TestCheckPSI(t *testing.T) {
	code, out, _ := runCLI(t, "--check-psi", "--psi-root", psiFixtureDir(t))
	if code != 0 {
		t.Fatalf("code=%d", code)
	}
	var report struct {
		Available bool `json:"available"`
		CPU       struct {
			Some struct {
				Avg10 float64 `json:"avg10"`
			} `json:"some"`
		} `json:"cpu"`
		Memory struct {
			Full *struct{} `json:"full"`
		} `json:"memory"`
	}
	if err := json.Unmarshal([]byte(out), &report); err != nil {
		t.Fatalf("bad json %q: %v", out, err)
	}
	if !report.Available || report.CPU.Some.Avg10 != 1.0 || report.Memory.Full == nil {
		t.Fatalf("report = %+v", report)
	}
}

type failingWriter struct{}

func (failingWriter) Write([]byte) (int, error) { return 0, errors.New("stdout closed") }

// Encode failures must reach the injected stderr, not the process's.
func TestReportEncodeFailureUsesInjectedStderr(t *testing.T) {
	for _, tc := range []struct {
		name string
		args []string
		want string
	}{
		{"psi", []string{"--check-psi", "--psi-root", psiFixtureDir(t)}, "encode psi report: stdout closed"},
		{"timers", validTimerArgs(), "encode timers report: stdout closed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var errOut bytes.Buffer
			code := run(tc.args, strings.NewReader(""), failingWriter{}, &errOut)
			if code != 1 || !strings.Contains(errOut.String(), tc.want) {
				t.Fatalf("code=%d stderr=%q, want 1 and %q", code, errOut.String(), tc.want)
			}
		})
	}
}

func TestCheckPSIMissing(t *testing.T) {
	code, out, _ := runCLI(t, "--check-psi", "--psi-root", filepath.Join(t.TempDir(), "none"))
	if code != 1 {
		t.Fatalf("code=%d", code)
	}
	var report struct {
		Available bool   `json:"available"`
		Error     string `json:"error"`
	}
	if err := json.Unmarshal([]byte(out), &report); err != nil {
		t.Fatal(err)
	}
	if report.Available || report.Error == "" {
		t.Fatalf("report = %+v", report)
	}
}

func validTimerArgs() []string {
	return []string{
		"--validate-timers",
		"--heartbeat-interval-ms", "5000",
		"--accept-ttl-ms", "20000",
		"--running-lease-ttl-ms", "45000",
		"--reaper-interval-ms", "5000",
		"--failover-budget-ms", "15000",
		"--self-fence-margin-ms", "5000",
		"--output-drain-timeout-ms", "5000",
		"--offline-log-buffer-bytes", "1048576",
		"--node-max-response-bytes", "65536",
	}
}

func TestValidateTimersFlags(t *testing.T) {
	code, out, _ := runCLI(t, validTimerArgs()...)
	if code != 0 {
		t.Fatalf("code=%d out=%s", code, out)
	}
	var report struct {
		Valid  bool   `json:"valid"`
		Source string `json:"source"`
	}
	if err := json.Unmarshal([]byte(out), &report); err != nil {
		t.Fatal(err)
	}
	if !report.Valid || report.Source != "flags" {
		t.Fatalf("report = %+v", report)
	}
}

func TestValidateTimersFlagsInvalid(t *testing.T) {
	// A heartbeat larger than the lease timings can cover breaks both
	// invariants: running_lease_ttl_ms >= 3*heartbeat + failover and
	// accept_ttl_ms >= failover + heartbeat.
	args := validTimerArgs()
	args[2] = "15000" // --heartbeat-interval-ms value
	code, out, _ := runCLI(t, args...)
	if code != 1 {
		t.Fatalf("code=%d out=%s", code, out)
	}
	var report struct {
		Valid      bool     `json:"valid"`
		Violations []string `json:"violations"`
	}
	if err := json.Unmarshal([]byte(out), &report); err != nil {
		t.Fatal(err)
	}
	if report.Valid || len(report.Violations) < 2 {
		t.Fatalf("report = %+v; want both lease invariants reported", report)
	}
}

func TestValidateTimersJSON(t *testing.T) {
	j := `{"heartbeat_interval_ms":5000,"accept_ttl_ms":20000,"running_lease_ttl_ms":45000,"reaper_interval_ms":5000,"failover_budget_ms":15000,"self_fence_margin_ms":5000,"offline_log_buffer_bytes":1048576,"limits":[{"name":"node_response_body","value":65536,"unit":"bytes"},{"name":"command_output_drain","value":5000,"unit":"milliseconds"}],"dispatch_mode":"live","extra_unknown":true}`
	code, out, _ := runCLI(t, "--validate-timers", "--timers-json", j)
	if code != 0 {
		t.Fatalf("code=%d out=%s", code, out)
	}
	var report struct {
		Valid  bool   `json:"valid"`
		Source string `json:"source"`
	}
	if err := json.Unmarshal([]byte(out), &report); err != nil {
		t.Fatal(err)
	}
	if !report.Valid || report.Source != "json" {
		t.Fatalf("report = %+v", report)
	}
}

func TestValidateTimersJSONInvalid(t *testing.T) {
	code, out, _ := runCLI(t, "--validate-timers", "--timers-json", `{"heartbeat_interval_ms":0}`)
	if code != 1 {
		t.Fatalf("code=%d", code)
	}
	var report struct {
		Valid      bool     `json:"valid"`
		Violations []string `json:"violations"`
	}
	if err := json.Unmarshal([]byte(out), &report); err != nil {
		t.Fatal(err)
	}
	if report.Valid || len(report.Violations) == 0 {
		t.Fatalf("report = %+v", report)
	}
}

func TestValidateTimersBadJSON(t *testing.T) {
	code, _, errOut := runCLI(t, "--validate-timers", "--timers-json", `{bad`)
	if code != 2 || !strings.Contains(errOut, "parse timers JSON") {
		t.Fatalf("code=%d err=%q", code, errOut)
	}
}

func TestValidateTimersFileAndStdin(t *testing.T) {
	j := `{"heartbeat_interval_ms":5000,"accept_ttl_ms":20000,"running_lease_ttl_ms":45000,"reaper_interval_ms":5000,"failover_budget_ms":15000,"self_fence_margin_ms":5000,"offline_log_buffer_bytes":1048576,"limits":[{"name":"node_response_body","value":65536,"unit":"bytes"},{"name":"command_output_drain","value":5000,"unit":"milliseconds"}]}`
	f := filepath.Join(t.TempDir(), "timers.json")
	if err := os.WriteFile(f, []byte(j), 0o600); err != nil {
		t.Fatal(err)
	}
	if code, _, _ := runCLI(t, "--validate-timers", "--timers-file", f); code != 0 {
		t.Fatalf("file mode code=%d", code)
	}
	var out, errOut bytes.Buffer
	if code := run([]string{"--validate-timers", "--timers-file", "-"}, strings.NewReader(j), &out, &errOut); code != 0 {
		t.Fatalf("stdin mode code=%d err=%s", code, errOut.String())
	}
}

func TestValidateTimersConflicts(t *testing.T) {
	if code, _, errOut := runCLI(t, "--validate-timers", "--timers-json", `{}`, "--timers-file", "x"); code != 2 {
		t.Fatalf("json+file code=%d err=%q", code, errOut)
	}
	if code, _, errOut := runCLI(t, "--validate-timers", "--timers-json", `{}`, "--heartbeat-interval-ms", "1"); code != 2 {
		t.Fatalf("json+flags code=%d err=%q", code, errOut)
	}
	if code, _, errOut := runCLI(t, "--validate-timers"); code != 2 {
		t.Fatalf("no source code=%d err=%q", code, errOut)
	}
	if code, _, _ := runCLI(t, "--validate-timers", "--timers-file", filepath.Join(t.TempDir(), "missing.json")); code != 2 {
		t.Fatalf("missing file code=%d", code)
	}
}

func TestRunAttemptEndToEndAgainstNodePlane(t *testing.T) {
	attempt := map[string]any{
		"id": "att_1", "schema_version": "v1", "revision": 1,
		"created_at": "2026-01-01T00:00:00Z", "updated_at": "2026-01-01T00:00:00Z",
		"job_id": "job_01HF7YAT004ZTR3BYN73C0QP75", "system_id": "sys_1", "fence_token": 1,
		"lease_expires_at_ms": 4102444800000, "handoff_mode": "process", "isolation_class": "process",
		"estimated_units": 1, "measured_usage": 0, "state": "CLAIMED",
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.HasSuffix(r.URL.Path, "/heartbeat"):
			w.WriteHeader(202)
		case strings.HasSuffix(r.URL.Path, "/leases/claim"), strings.HasSuffix(r.URL.Path, "/lease/renew"), strings.HasSuffix(r.URL.Path, "/complete"):
			_ = json.NewEncoder(w).Encode(attempt)
		case strings.HasSuffix(r.URL.Path, "/logs"):
			w.WriteHeader(202)
		default:
			w.WriteHeader(404)
		}
	}))
	defer srv.Close()
	tokenFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokenFile, []byte("test-token"), 0o600); err != nil {
		t.Fatal(err)
	}
	code, out, errOut := runCLI(t,
		"--run-attempt", "att_1",
		"--node-endpoints", srv.URL,
		"--system-id", "sys_1",
		"--token-file", tokenFile,
		"--cpu-millis", "1000", "--memory-bytes", "1048576", "--disk-bytes", "1048576", "--available-slots", "1",
		"--heartbeat-interval-ms", "20", "--accept-ttl-ms", "100", "--running-lease-ttl-ms", "100",
		"--reaper-interval-ms", "10", "--failover-budget-ms", "10", "--self-fence-margin-ms", "5", "--output-drain-timeout-ms", "100", "--offline-log-buffer-bytes", "128", "--node-max-response-bytes", "4096",
		"/bin/sh", "-c", "printf 'ok\\n'",
	)
	if code != 0 {
		t.Fatalf("code=%d out=%q err=%q", code, out, errOut)
	}
	if !strings.Contains(out, `"ok":true`) {
		t.Fatalf("out=%q", out)
	}
}

func TestRunAttemptValidation(t *testing.T) {
	code, _, errOut := runCLI(t, "--run-attempt", "att_1", "/bin/true")
	if code != 2 || !strings.Contains(errOut, "timers source required") {
		t.Fatalf("code=%d err=%q", code, errOut)
	}
	if got := endpointsFromCSV(" http://a, ,http://b "); len(got) != 2 || got[0] != "http://a" || got[1] != "http://b" {
		t.Fatalf("endpoints %#v", got)
	}
}

func runCLITestGit(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", args...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(),
		"GIT_AUTHOR_NAME=test", "GIT_AUTHOR_EMAIL=test@example.com",
		"GIT_COMMITTER_NAME=test", "GIT_COMMITTER_EMAIL=test@example.com",
		"GIT_CONFIG_NOSYSTEM=1",
	)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %s: %v\n%s", strings.Join(args, " "), err, out)
	}
	return strings.TrimSpace(string(out))
}

func createRunnerCLIExactGitRemote(t *testing.T) (base, sha, tree string) {
	t.Helper()
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git unavailable")
	}
	root := t.TempDir()
	src := filepath.Join(root, "src")
	if err := os.Mkdir(src, 0o700); err != nil {
		t.Fatal(err)
	}
	runCLITestGit(t, src, "init", "--quiet")
	if err := os.WriteFile(filepath.Join(src, "checked.txt"), []byte("exact-content\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	runCLITestGit(t, src, "add", "checked.txt")
	runCLITestGit(t, src, "commit", "--quiet", "-m", "initial")
	sha = runCLITestGit(t, src, "rev-parse", "HEAD")
	tree = runCLITestGit(t, src, "rev-parse", "HEAD^{tree}")
	remote := filepath.Join(root, "remotes", "org", "repo")
	if err := os.MkdirAll(filepath.Dir(remote), 0o700); err != nil {
		t.Fatal(err)
	}
	runCLITestGit(t, root, "clone", "--quiet", "--bare", src, remote)
	return "file://" + filepath.Join(root, "remotes"), sha, tree
}

func runnerAttemptArgs(tokenFile, endpoint string) []string {
	return runnerAttemptArgsWithLease(tokenFile, endpoint, "1000")
}

func runnerAttemptArgsWithLease(tokenFile, endpoint, runningLeaseMS string) []string {
	return []string{
		"--node-endpoints", endpoint,
		"--system-id", "sys_1",
		"--token-file", tokenFile,
		"--cpu-millis", "1000", "--memory-bytes", "1048576", "--disk-bytes", "1048576", "--available-slots", "1",
		"--heartbeat-interval-ms", "20", "--accept-ttl-ms", "100", "--running-lease-ttl-ms", runningLeaseMS,
		"--reaper-interval-ms", "10", "--failover-budget-ms", "10", "--self-fence-margin-ms", "5", "--output-drain-timeout-ms", "100", "--offline-log-buffer-bytes", "4096", "--node-max-response-bytes", "65536",
	}
}

// These E2E cases assert exact checkout and credential behavior, not checkout
// latency. Keep a bounded, shared fixture budget with room for a cold CI worker;
// the runtime's deadline and lease behavior have independent, short tests.
const (
	runnerGitE2EMaterializeMS = "10000"
	runnerGitE2ELeaseMS       = "30000"
)

func TestRunAttemptDerivesAndExecutesJobImpactEndToEnd(t *testing.T) {
	remoteBase, sha, tree := createRunnerCLIExactGitRemote(t)
	attempt := map[string]any{
		"id": "att_1", "schema_version": "v1", "revision": 1,
		"created_at": "2026-01-01T00:00:00Z", "updated_at": "2026-01-01T00:00:00Z",
		"job_id": "job_01HF7YAT004ZTR3BYN73C0QP75", "system_id": "sys_1", "fence_token": 1,
		"lease_expires_at_ms": 4102444800000, "handoff_mode": "process", "isolation_class": "process",
		"estimated_units": 1, "measured_usage": 0, "state": "CLAIMED",
	}
	impact := map[string]any{
		"job_id": "job_01HF7YAT004ZTR3BYN73C0QP75", "source_id": "src_01HF7YAT00WBSRZFD8Z37HR6B7", "profile_id": "prf_01HF7YAT01JKA4Y4FW9RWGNGW3", "trust_tier": "trusted", "handoff_mode": "jit_ephemeral",
		"impact": map[string]any{
			"workload_id": "workload", "workload_version": "v1", "repo": "org/repo",
			"head_sha": sha, "tree_sha": tree, "command": "test \"$(cat checked.txt)\" = exact-content",
			"lockfile_digest":    "sha256:3333333333333333333333333333333333333333333333333333333333333333",
			"platform":           goruntime.GOOS + "/" + goruntime.GOARCH,
			"policy_digest":      "sha256:4444444444444444444444444444444444444444444444444444444444444444",
			"scan_freshness_sec": 60, "scanned_at": "2026-01-01T00:00:00Z", "dependency_closure": []any{}, "unknown_changes": true,
		},
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.HasSuffix(r.URL.Path, "/heartbeat"):
			w.WriteHeader(202)
		case strings.HasSuffix(r.URL.Path, "/job"):
			_ = json.NewEncoder(w).Encode(impact)
		case strings.HasSuffix(r.URL.Path, "/leases/claim"), strings.HasSuffix(r.URL.Path, "/lease/renew"), strings.HasSuffix(r.URL.Path, "/complete"):
			_ = json.NewEncoder(w).Encode(attempt)
		case strings.HasSuffix(r.URL.Path, "/logs"):
			w.WriteHeader(202)
		default:
			w.WriteHeader(404)
		}
	}))
	defer srv.Close()
	tokenFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokenFile, []byte("test-token"), 0o600); err != nil {
		t.Fatal(err)
	}
	workspaceRoot := filepath.Join(t.TempDir(), "workspaces")
	args := append([]string{"--run-attempt", "att_1", "--derive-job-command"}, runnerAttemptArgsWithLease(tokenFile, srv.URL, runnerGitE2ELeaseMS)...)
	args = append(args,
		"--workspace-root", workspaceRoot,
		"--git-base-url", remoteBase,
		"--repo-materialize-timeout-ms", runnerGitE2EMaterializeMS, "--toolchain-probe-timeout-ms", "500",
		"--exec-env-allow", "PATH",
	)
	code, out, errOut := runCLI(t, args...)
	if code != 0 {
		t.Fatalf("code=%d out=%q err=%q", code, out, errOut)
	}
	if !strings.Contains(out, `"ok":true`) {
		t.Fatalf("out=%q", out)
	}
	entries, err := os.ReadDir(workspaceRoot)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("workspace leak=%v", entries)
	}
}

func TestRunAttemptDerivationValidation(t *testing.T) {
	code, _, errOut := runCLI(t, "--run-attempt", "att_1", "--derive-job-command", "/bin/true")
	if code != 2 || !strings.Contains(errOut, "mutually exclusive") {
		t.Fatalf("positional derive code=%d err=%q", code, errOut)
	}
	tokenFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokenFile, []byte("test-token"), 0o600); err != nil {
		t.Fatal(err)
	}
	base := append([]string{"--run-attempt", "att_1", "--derive-job-command"}, runnerAttemptArgs(tokenFile, "http://127.0.0.1:1")...)
	code, _, errOut = runCLI(t, base...)
	if code != 2 || !strings.Contains(errOut, "--workspace-root") {
		t.Fatalf("missing derive input code=%d err=%q", code, errOut)
	}
	workspaceRoot := t.TempDir()
	configuredWithoutMode := append([]string{"--run-attempt", "att_1"}, runnerAttemptArgs(tokenFile, "http://127.0.0.1:1")...)
	configuredWithoutMode = append(configuredWithoutMode, "--workspace-root", workspaceRoot, "/bin/true")
	code, _, errOut = runCLI(t, configuredWithoutMode...)
	if code != 2 || !strings.Contains(errOut, "require --derive-job-command") {
		t.Fatalf("derivation without mode code=%d err=%q", code, errOut)
	}
	cacheArgs := append([]string{}, base...)
	cacheArgs = append(cacheArgs,
		"--workspace-root", workspaceRoot,
		"--git-base-url", "file:///tmp",
		"--repo-materialize-timeout-ms", "500", "--toolchain-probe-timeout-ms", "200",
		"--exec-env-allow", "PATH,GOCACHE",
	)
	code, _, errOut = runCLI(t, cacheArgs...)
	if code != 2 || !strings.Contains(errOut, "cache or home override") {
		t.Fatalf("cache env code=%d err=%q", code, errOut)
	}
	timeoutArgs := append([]string{}, base...)
	timeoutArgs = append(timeoutArgs,
		"--workspace-root", workspaceRoot,
		"--git-base-url", "file:///tmp",
		"--repo-materialize-timeout-ms", "-1", "--toolchain-probe-timeout-ms", "500",
		"--exec-env-allow", "PATH",
	)
	code, _, errOut = runCLI(t, timeoutArgs...)
	if code != 2 || !strings.Contains(errOut, "--repo-materialize-timeout-ms must be positive") {
		t.Fatalf("timeout code=%d err=%q", code, errOut)
	}
}

func TestValidateDerivationTimeoutsAllowsExceedingRunningLeaseTTL(t *testing.T) {
	t.Parallel()
	base := derivationCLIInput{
		enabled:       true,
		workspaceRoot: "/work",
		gitBaseURL:    "https://git.example",
		execEnvAllow:  "PATH",
	}
	valid := []derivationCLIInput{
		{enabled: base.enabled, workspaceRoot: base.workspaceRoot, gitBaseURL: base.gitBaseURL, execEnvAllow: base.execEnvAllow, repoMaterializeMS: 45000, toolchainProbeMS: 45000},
		{enabled: base.enabled, workspaceRoot: base.workspaceRoot, gitBaseURL: base.gitBaseURL, execEnvAllow: base.execEnvAllow, repoMaterializeMS: 120000, toolchainProbeMS: 60000},
		{enabled: base.enabled, workspaceRoot: base.workspaceRoot, gitBaseURL: base.gitBaseURL, execEnvAllow: base.execEnvAllow, repoMaterializeMS: 1, toolchainProbeMS: 1},
	}
	for _, in := range valid {
		if got := validateDerivationViolations(in); len(got) != 0 {
			t.Fatalf("validateDerivationViolations(%+v) = %v, want empty", in, got)
		}
	}
	invalid := []struct {
		in   derivationCLIInput
		want string
	}{
		{in: derivationCLIInput{enabled: true, workspaceRoot: base.workspaceRoot, gitBaseURL: base.gitBaseURL, execEnvAllow: base.execEnvAllow, repoMaterializeMS: 0, toolchainProbeMS: 1000}, want: "--repo-materialize-timeout-ms"},
		{in: derivationCLIInput{enabled: true, workspaceRoot: base.workspaceRoot, gitBaseURL: base.gitBaseURL, execEnvAllow: base.execEnvAllow, repoMaterializeMS: -5, toolchainProbeMS: 1000}, want: "--repo-materialize-timeout-ms must be positive"},
		{in: derivationCLIInput{enabled: true, workspaceRoot: base.workspaceRoot, gitBaseURL: base.gitBaseURL, execEnvAllow: base.execEnvAllow, repoMaterializeMS: 1000, toolchainProbeMS: 0}, want: "--toolchain-probe-timeout-ms"},
		{in: derivationCLIInput{enabled: true, workspaceRoot: base.workspaceRoot, gitBaseURL: base.gitBaseURL, execEnvAllow: base.execEnvAllow, repoMaterializeMS: 1000, toolchainProbeMS: -10}, want: "--toolchain-probe-timeout-ms must be positive"},
	}
	for _, tc := range invalid {
		got := validateDerivationViolations(tc.in)
		joined := strings.Join(got, "; ")
		if len(got) == 0 || !strings.Contains(joined, tc.want) {
			t.Fatalf("validateDerivationViolations(%+v) = %v, want substring %q", tc.in, got, tc.want)
		}
	}
}

func TestRunNextDiscoversOfferThroughNodeChannel(t *testing.T) {
	attempt := map[string]any{
		"id": "att_offer", "schema_version": "v1", "revision": 1,
		"created_at": "2026-01-01T00:00:00Z", "updated_at": "2026-01-01T00:00:00Z",
		"job_id": "job_01HF7YAT004ZTR3BYN73C0QP75", "system_id": "sys_1", "fence_token": 1,
		"lease_expires_at_ms": 4102444800000, "handoff_mode": "process", "isolation_class": "process",
		"estimated_units": 1, "measured_usage": 0, "state": "CLAIMED",
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.HasSuffix(r.URL.Path, "/ws-ticket"):
			_ = json.NewEncoder(w).Encode(map[string]any{"ticket": "one-time", "expires_at": "2026-01-01T00:01:00Z"})
		case strings.HasSuffix(r.URL.Path, "/channel"):
			proto := r.Header.Get("Sec-WebSocket-Protocol")
			if proto != "ticket.one-time" {
				w.WriteHeader(403)
				return
			}
			conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{proto}})
			if err != nil {
				return
			}
			defer func() { _ = conn.Close(websocket.StatusNormalClosure, "sent") }()
			_ = conn.Write(r.Context(), websocket.MessageText, []byte(`{"type":"offer","sequence":0,"payload":{"attempt":{"id":"att_offer"}}}`))
		case strings.HasSuffix(r.URL.Path, "/heartbeat"):
			w.WriteHeader(202)
		case strings.HasSuffix(r.URL.Path, "/leases/claim"), strings.HasSuffix(r.URL.Path, "/lease/renew"), strings.HasSuffix(r.URL.Path, "/complete"):
			_ = json.NewEncoder(w).Encode(attempt)
		case strings.HasSuffix(r.URL.Path, "/logs"):
			w.WriteHeader(202)
		default:
			w.WriteHeader(404)
		}
	}))
	defer srv.Close()
	tokenFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokenFile, []byte("test-token"), 0o600); err != nil {
		t.Fatal(err)
	}
	code, out, errOut := runCLI(t,
		"--run-next",
		"--node-endpoints", srv.URL,
		"--system-id", "sys_1",
		"--token-file", tokenFile,
		"--cpu-millis", "1000", "--memory-bytes", "1048576", "--disk-bytes", "1048576", "--available-slots", "1",
		"--heartbeat-interval-ms", "20", "--accept-ttl-ms", "100", "--running-lease-ttl-ms", "100",
		"--reaper-interval-ms", "10", "--failover-budget-ms", "10", "--self-fence-margin-ms", "250", "--output-drain-timeout-ms", "100", "--offline-log-buffer-bytes", "4096", "--node-max-response-bytes", "65536",
		"/bin/sh", "-c", "printf 'discovered\\n'",
	)
	if code != 0 {
		t.Fatalf("code=%d out=%q err=%q", code, out, errOut)
	}
	if !strings.Contains(out, `"attempt_id":"att_offer"`) || !strings.Contains(out, `"ok":true`) {
		t.Fatalf("out=%q", out)
	}
}

func TestDaemonFlagValidation(t *testing.T) {
	incompatible := [][]string{
		{"--daemon", "--version", "/bin/true"},
		{"--daemon", "--check-psi", "/bin/true"},
		{"--daemon", "--validate-timers", "/bin/true"},
		{"--daemon", "--run-attempt", "att_1", "/bin/true"},
		{"--daemon", "--run-next", "/bin/true"},
	}
	for _, args := range incompatible {
		code, _, errOut := runCLI(t, args...)
		if code != 2 || !strings.Contains(errOut, "mutually exclusive") {
			t.Fatalf("%v: code=%d err=%q; want 2 and mutually exclusive", args, code, errOut)
		}
	}

	if code, _, errOut := runCLI(t, "--daemon"); code != 2 || !strings.Contains(errOut, "execution command is required") {
		t.Fatalf("missing command: code=%d err=%q", code, errOut)
	}
	if code, _, errOut := runCLI(t, "--daemon", "--derive-job-command", "/bin/true"); code != 2 || !strings.Contains(errOut, "mutually exclusive") {
		t.Fatalf("derive+positional: code=%d err=%q", code, errOut)
	}
	if code, _, errOut := runCLI(t, "--daemon", "/bin/true"); code != 2 || !strings.Contains(errOut, "timers source required") {
		t.Fatalf("missing timers: code=%d err=%q", code, errOut)
	}
}

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func TestDaemonCLISIGTERMGracefulDrain(t *testing.T) {
	attempt := map[string]any{
		"id": "att_daemon_sig", "schema_version": "v1", "revision": 1,
		"created_at": "2026-01-01T00:00:00Z", "updated_at": "2026-01-01T00:00:00Z",
		"job_id": "job_01HF7YAT004ZTR3BYN73C0QP75", "system_id": "sys_1", "fence_token": 1,
		"lease_expires_at_ms": 4102444800000, "handoff_mode": "process", "isolation_class": "process",
		"estimated_units": 1, "measured_usage": 0, "state": "CLAIMED",
	}
	var mu sync.Mutex
	var slots []int64
	claimedCh := make(chan struct{}, 1)
	offers := make(chan string, 1)
	offers <- "att_daemon_sig"

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.HasSuffix(r.URL.Path, "/ws-ticket"):
			_ = json.NewEncoder(w).Encode(map[string]any{"ticket": "one-time", "expires_at": "2099-01-01T00:00:00Z"})
		case strings.HasSuffix(r.URL.Path, "/channel"):
			proto := r.Header.Get("Sec-WebSocket-Protocol")
			conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{proto}})
			if err != nil {
				return
			}
			defer func() { _ = conn.Close(websocket.StatusNormalClosure, "done") }()
			select {
			case <-r.Context().Done():
			case id := <-offers:
				_ = conn.Write(r.Context(), websocket.MessageText, []byte(`{"type":"offer","sequence":0,"payload":{"attempt":{"id":"`+id+`"}}}`))
				_, _, _ = conn.Read(r.Context())
			}
		case strings.HasSuffix(r.URL.Path, "/heartbeat"):
			var body struct {
				AvailableSlots int64 `json:"available_slots"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			mu.Lock()
			slots = append(slots, body.AvailableSlots)
			mu.Unlock()
			w.WriteHeader(202)
		case strings.HasSuffix(r.URL.Path, "/leases/claim"):
			select {
			case claimedCh <- struct{}{}:
			default:
			}
			_ = json.NewEncoder(w).Encode(attempt)
		case strings.HasSuffix(r.URL.Path, "/lease/renew"), strings.HasSuffix(r.URL.Path, "/complete"):
			_ = json.NewEncoder(w).Encode(attempt)
		case strings.HasSuffix(r.URL.Path, "/logs"):
			w.WriteHeader(202)
		default:
			w.WriteHeader(404)
		}
	}))
	defer srv.Close()

	tokenFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokenFile, []byte("test-token"), 0o600); err != nil {
		t.Fatal(err)
	}
	args := append([]string{"--daemon"}, runnerAttemptArgs(tokenFile, srv.URL)...)
	args = append(args, "/bin/sh", "-c", "sleep 0.15; printf 'sigterm-ok\\n'")

	var out, errOut syncBuffer
	codeCh := make(chan int, 1)
	go func() {
		codeCh <- run(args, strings.NewReader(""), &out, &errOut)
	}()

	select {
	case <-claimedCh:
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for daemon claim; stderr=%q", errOut.String())
	}

	// Send real SIGTERM to this process; daemonSignalContexts catches it via signal.Notify.
	if err := syscall.Kill(os.Getpid(), syscall.SIGTERM); err != nil {
		t.Fatalf("send SIGTERM: %v", err)
	}

	select {
	case code := <-codeCh:
		if code != 0 {
			t.Fatalf("code=%d out=%q err=%q; want 0 on graceful drain", code, out.String(), errOut.String())
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for daemon graceful exit; stderr=%q", errOut.String())
	}

	if !strings.Contains(out.String(), `"attempt_id":"att_daemon_sig"`) || !strings.Contains(out.String(), `"ok":true`) {
		t.Fatalf("out=%q", out.String())
	}
	mu.Lock()
	defer mu.Unlock()
	if len(slots) == 0 || slots[len(slots)-1] != 0 {
		t.Fatalf("heartbeat slots=%v, want trailing available_slots=0", slots)
	}
}

func TestDaemonSignalContextsSecondSignalAbortsAttempt(t *testing.T) {
	intakeCtx, attemptCtx, stop := daemonSignalContexts(context.Background())
	defer stop()

	if err := syscall.Kill(os.Getpid(), syscall.SIGTERM); err != nil {
		t.Fatalf("first SIGTERM: %v", err)
	}
	select {
	case <-intakeCtx.Done():
	case <-time.After(time.Second):
		t.Fatal("first SIGTERM did not cancel intakeCtx")
	}
	if attemptCtx.Err() != nil {
		t.Fatal("first SIGTERM must not cancel attemptCtx")
	}

	if err := syscall.Kill(os.Getpid(), syscall.SIGTERM); err != nil {
		t.Fatalf("second SIGTERM: %v", err)
	}
	select {
	case <-attemptCtx.Done():
	case <-time.After(time.Second):
		t.Fatal("second SIGTERM did not cancel attemptCtx")
	}
}

func TestRunnerTokenRequestTimeoutShorterThanLease(t *testing.T) {
	policy := runtime.RuntimePolicy{
		HeartbeatIntervalMs: 50,
		RunningLeaseTTLMs:   400,
	}
	got := runnerTokenRequestTimeout(policy)
	if got <= 0 || got >= time.Duration(policy.RunningLeaseTTLMs)*time.Millisecond {
		t.Fatalf("runnerTokenRequestTimeout = %v; want positive and < %dms", got, policy.RunningLeaseTTLMs)
	}
	if got != 50*time.Millisecond {
		t.Fatalf("runnerTokenRequestTimeout = %v; want 50ms", got)
	}

	// Verify buildRunnerTokenSource fails a slow token server before the full lease TTL elapses.
	slowSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-time.After(500 * time.Millisecond):
		case <-r.Context().Done():
		}
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(slowSrv.Close)

	t.Setenv(auth.EnvAuthClientSecret, "runner-timeout-sec")
	t.Setenv(auth.EnvAuthPrivateKeyFile, "")
	ts, err := buildRunnerTokenSource(attemptCLIInput{
		policy: policy,
		oauth: oauthCLIInput{
			tokenURL: slowSrv.URL + "/oauth/token",
			clientID: "svc-runner-timeout",
		},
	})
	if err != nil {
		t.Fatalf("buildRunnerTokenSource: %v", err)
	}
	start := time.Now()
	_, err = ts.Token(t.Context())
	elapsed := time.Since(start)
	if err == nil {
		t.Fatal("expected token exchange timeout error, got nil")
	}
	if elapsed >= time.Duration(policy.RunningLeaseTTLMs)*time.Millisecond {
		t.Fatalf("token exchange took %v; want < lease TTL (%dms)", elapsed, policy.RunningLeaseTTLMs)
	}
}

func TestLoadAttemptCLIInputAcceptsEnvAuthTokenFallback(t *testing.T) {
	t.Setenv(auth.EnvAuthTokenURL, "")
	t.Setenv(auth.EnvAuthToken, "env-static-runner-tok")

	fs := flag.NewFlagSet("chef-runner", flag.ContinueOnError)
	timersJSON := `{"heartbeat_interval_ms":100,"accept_ttl_ms":400,"running_lease_ttl_ms":1000,"reaper_interval_ms":200,"failover_budget_ms":200,"self_fence_margin_ms":100,"output_drain_timeout_ms":100,"offline_log_buffer_bytes":1024,"node_max_response_bytes":1024}`
	in, err := loadAttemptCLIInput(fs, strings.NewReader(""),
		"att_1", "http://127.0.0.1:8080", "sys_1", "", oauthCLIInput{},
		1000, 1024, 1024, 1,
		timersJSON, "",
		0, 0, 0, 0, 0, 0, 0, 0, 0,
		derivationCLIInput{}, artifactCLIInput{}, []string{"/bin/true"})
	if err != nil {
		t.Fatalf("loadAttemptCLIInput with CHEF_AUTH_TOKEN failed: %v", err)
	}
	ts, err := buildRunnerTokenSource(in)
	if err != nil {
		t.Fatalf("buildRunnerTokenSource: %v", err)
	}
	tok, err := ts.Token(t.Context())
	if err != nil || tok != "env-static-runner-tok" {
		t.Fatalf("Token = (%q, %v); want env-static-runner-tok", tok, err)
	}

	// Clearing CHEF_AUTH_TOKEN must still fail validation.
	t.Setenv(auth.EnvAuthToken, "")
	if _, err := loadAttemptCLIInput(fs, strings.NewReader(""),
		"att_1", "http://127.0.0.1:8080", "sys_1", "", oauthCLIInput{},
		1000, 1024, 1024, 1,
		timersJSON, "",
		0, 0, 0, 0, 0, 0, 0, 0, 0,
		derivationCLIInput{}, artifactCLIInput{}, []string{"/bin/true"}); err == nil {
		t.Fatal("expected error when no token-file, CHEF_AUTH_TOKEN, or OAuth URL is set")
	}
}

func TestNodeClientRequestTimeout(t *testing.T) {
	bootstrap := runtime.RuntimePolicy{
		HeartbeatIntervalMs: 5000,
		FailoverBudgetMs:    15000,
		RunningLeaseTTLMs:   45000,
		SelfFenceMarginMs:   5000,
	}
	if got := nodeClientRequestTimeout(bootstrap, 1); got != 45*time.Second {
		t.Fatalf("single-endpoint timeout = %v; want 45s", got)
	}
	if got := nodeClientRequestTimeout(bootstrap, 2); got != 40*time.Second {
		t.Fatalf("multi-endpoint timeout = %v; want 40s (RunningLeaseTTLMs - SelfFenceMarginMs)", got)
	}

	noMargin := bootstrap
	noMargin.SelfFenceMarginMs = 0
	if got := nodeClientRequestTimeout(noMargin, 2); got != 45*time.Second {
		t.Fatalf("multi-endpoint zero-margin timeout = %v; want 45s (RunningLeaseTTLMs)", got)
	}

	smallHeartbeat := runtime.RuntimePolicy{
		HeartbeatIntervalMs: 100,
		FailoverBudgetMs:    100,
		RunningLeaseTTLMs:   15000,
		SelfFenceMarginMs:   20,
	}
	if got := nodeClientRequestTimeout(smallHeartbeat, 2); got != 14980*time.Millisecond {
		t.Fatalf("multi-endpoint small-heartbeat timeout = %v; want 14980ms", got)
	}
}

func TestBuildNodeClientMultiEndpointAllowsSlowSecondaryWithinLease(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		timer := time.NewTimer(120 * time.Millisecond)
		defer timer.Stop()
		select {
		case <-timer.C:
		case <-r.Context().Done():
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"lease_expires_at":"2026-12-22T12:00:00Z","fence_token":1,"cancel_requested":false}`))
	}))
	defer srv.Close()

	in := attemptCLIInput{
		endpointsRaw: "http://127.0.0.1:1," + srv.URL,
		systemID:     "sys_01",
		policy: runtime.RuntimePolicy{
			HeartbeatIntervalMs:  100,
			FailoverBudgetMs:     100,
			RunningLeaseTTLMs:    15000,
			SelfFenceMarginMs:    20,
			NodeMaxResponseBytes: 65536,
		},
	}
	client, err := buildNodeClient(in, auth.NewStaticTokenSource("tok"))
	if err != nil {
		t.Fatalf("buildNodeClient: %v", err)
	}
	if _, err := client.RenewLease(context.Background(), "att_01", 1); err != nil {
		t.Fatalf("RenewLease against healthy secondary within RunningLeaseTTLMs failed: %v", err)
	}
}
