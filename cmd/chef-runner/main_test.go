package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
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
	args := append([]string{"--run-attempt", "att_1", "--derive-job-command"}, runnerAttemptArgsWithLease(tokenFile, srv.URL, "4000")...)
	args = append(args,
		"--workspace-root", workspaceRoot,
		"--git-base-url", remoteBase,
		"--repo-materialize-timeout-ms", "2000", "--toolchain-probe-timeout-ms", "500",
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
		"--repo-materialize-timeout-ms", "1000", "--toolchain-probe-timeout-ms", "500",
		"--exec-env-allow", "PATH",
	)
	code, _, errOut = runCLI(t, timeoutArgs...)
	if code != 2 || !strings.Contains(errOut, "lower than running_lease_ttl_ms") {
		t.Fatalf("timeout code=%d err=%q", code, errOut)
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

func TestRunAttemptSecretDirValidationAndConfinedResolution(t *testing.T) {
	tokenFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokenFile, []byte("test-token"), 0o600); err != nil {
		t.Fatal(err)
	}
	base := append([]string{"--run-attempt", "att_1", "--derive-job-command"}, runnerAttemptArgsWithLease(tokenFile, "http://127.0.0.1:1", "4000")...)
	common := []string{
		"--workspace-root", t.TempDir(),
		"--git-base-url", "https://git.local.test",
		"--repo-materialize-timeout-ms", "500",
		"--toolchain-probe-timeout-ms", "200",
		"--exec-env-allow", "PATH",
	}

	// Mutually exclusive --git-token-file and --secret-dir.
	bothArgs := append(append([]string{}, base...), common...)
	bothArgs = append(bothArgs, "--git-token-file", tokenFile, "--secret-dir", t.TempDir(), "--secret-max-bytes", "1024")
	if code, _, errOut := runCLI(t, bothArgs...); code != 2 || !strings.Contains(errOut, "mutually exclusive") {
		t.Fatalf("both token-file and secret-dir code=%d err=%q", code, errOut)
	}

	// --secret-dir without --secret-max-bytes.
	noMaxArgs := append(append([]string{}, base...), common...)
	noMaxArgs = append(noMaxArgs, "--secret-dir", t.TempDir())
	if code, _, errOut := runCLI(t, noMaxArgs...); code != 2 || !strings.Contains(errOut, "--secret-max-bytes") {
		t.Fatalf("missing secret-max-bytes code=%d err=%q", code, errOut)
	}

	// --secret-max-bytes without --secret-dir.
	noDirArgs := append(append([]string{}, base...), common...)
	noDirArgs = append(noDirArgs, "--secret-max-bytes", "1024")
	if code, _, errOut := runCLI(t, noDirArgs...); code != 2 || !strings.Contains(errOut, "requires --secret-dir") {
		t.Fatalf("secret-max-bytes without secret-dir code=%d err=%q", code, errOut)
	}

	// End-to-end: runner calls /credentials, resolves returned secret_ref from
	// confined local secret dir (no --git-token-file), and verifies presign endpoint.
	remoteBase, sha, tree := createRunnerCLIExactGitRemote(t)
	secID := "sec_01J00000000000000000000001"
	secretDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(secretDir, secID), []byte("ephemeral-local-git-token\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	attempt := map[string]any{
		"id": "att_sec_1", "schema_version": "1.0", "revision": 1,
		"created_at": "2026-01-01T00:00:00Z", "updated_at": "2026-01-01T00:00:00Z",
		"job_id": "job_01HF7YAT004ZTR3BYN73C0QP75", "system_id": "sys_1", "fence_token": 3,
		"lease_expires_at_ms": 4102444800000, "handoff_mode": "jit_ephemeral", "isolation_class": "process",
		"estimated_units": 1, "measured_usage": 0, "state": "claimed",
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
	var credsCalled, presignCalled bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.HasSuffix(r.URL.Path, "/heartbeat"):
			w.WriteHeader(202)
		case strings.HasSuffix(r.URL.Path, "/job"):
			_ = json.NewEncoder(w).Encode(impact)
		case strings.HasSuffix(r.URL.Path, "/credentials"):
			credsCalled = true
			if r.Header.Get("X-Fence-Token") != "3" || r.Header.Get("Idempotency-Key") == "" {
				w.WriteHeader(400)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"secret_ref": secID,
				"expires_at": "2099-01-01T00:00:00Z",
			})
		case strings.HasSuffix(r.URL.Path, "/artifacts/presign"):
			presignCalled = true
			_ = json.NewEncoder(w).Encode(map[string]any{
				"url":        "https://s3.local.test/artifacts/trusted/ten_1/job_1/att_sec_1/out.bin?X-Amz-Algorithm=AWS4-HMAC-SHA256",
				"expires_at": "2099-01-01T00:00:00Z",
			})
		case strings.HasSuffix(r.URL.Path, "/leases/claim"), strings.HasSuffix(r.URL.Path, "/lease/renew"), strings.HasSuffix(r.URL.Path, "/complete"):
			_ = json.NewEncoder(w).Encode(attempt)
		case strings.HasSuffix(r.URL.Path, "/logs"):
			w.WriteHeader(202)
		default:
			w.WriteHeader(404)
		}
	}))
	defer srv.Close()

	// Note: local file:// mirror rejects non-HTTPS git tokens, so verify that
	// --secret-dir called /credentials, resolved the token from secretDir, and
	// reached MaterializeWithToken (which enforces the HTTPS remote guard).
	workspaceRoot := filepath.Join(t.TempDir(), "workspaces")
	args := append([]string{"--run-attempt", "att_sec_1", "--derive-job-command"}, runnerAttemptArgsWithLease(tokenFile, srv.URL, "4000")...)
	args = append(args,
		"--workspace-root", workspaceRoot,
		"--git-base-url", remoteBase,
		"--secret-dir", secretDir,
		"--secret-max-bytes", "4096",
		"--repo-materialize-timeout-ms", "2000", "--toolchain-probe-timeout-ms", "500",
		"--exec-env-allow", "PATH",
	)
	code, _, errOut := runCLI(t, args...)
	if !credsCalled {
		t.Fatalf("expected /credentials to be called; code=%d err=%q", code, errOut)
	}
	if !strings.Contains(errOut, "git token requires an https remote base") {
		t.Fatalf("expected resolved secret token to reach https guard, got code=%d err=%q", code, errOut)
	}
	if strings.Contains(errOut, "ephemeral-local-git-token") {
		t.Fatalf("raw secret leaked into runner stderr: %q", errOut)
	}

	// Verify NodeClient built by chef-runner can call PresignArtifact directly.
	client, err := buildNodeClient(attemptCLIInput{
		endpointsRaw: srv.URL,
		systemID:     "sys_1",
		policy: runtime.RuntimePolicy{
			HeartbeatIntervalMs:   20,
			AcceptTTLMs:           100,
			RunningLeaseTTLMs:     4000,
			ReaperIntervalMs:      10,
			FailoverBudgetMs:      10,
			SelfFenceMarginMs:     5,
			OutputDrainTimeoutMs:  100,
			OfflineLogBufferBytes: 4096,
			NodeMaxResponseBytes:  65536,
		},
	}, "test-token")
	if err != nil {
		t.Fatal(err)
	}
	presigned, err := client.PresignArtifact(t.Context(), "att_sec_1", 3, runtime.PresignRequest{
		ArtifactPath: "out.bin",
		Method:       "PUT",
	})
	if err != nil {
		t.Fatalf("PresignArtifact: %v", err)
	}
	if !presignCalled || !strings.Contains(presigned.URL, "AWS4-HMAC-SHA256") {
		t.Fatalf("unexpected presign result: called=%v res=%+v", presignCalled, presigned)
	}
}
