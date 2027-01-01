package cliapp

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

func TestOperabilityReadCommands(t *testing.T) {
	isolateEnv(t)
	seen := map[string]int{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen[r.Method+" "+r.URL.Path]++
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"path":"`+r.URL.Path+`"}`)
	}))
	defer server.Close()
	for _, tc := range []struct {
		args []string
		path string
	}{
		{[]string{"health"}, "/healthz"},
		{[]string{"ready"}, "/readyz"},
		{[]string{"job", "job_01"}, "/v1/control/jobs/job_01"},
		{[]string{"attempt", "att_01"}, "/v1/telemetry/attempts/att_01"},
		{[]string{"system", "sys_01"}, "/v1/control/systems/sys_01"},
		{[]string{"enrollment", "reg_01"}, "/v1/control/registrations/reg_01"},
		{[]string{"logs", "att_01"}, "/v1/telemetry/attempts/att_01/logs"},
		{[]string{"export-config"}, "/v1/control/config/export"},
	} {
		args := append(append([]string{}, tc.args...), "--endpoint", server.URL)
		out, _, err := runCLI(t, args, "")
		if err != nil {
			t.Errorf("%v: %v", tc.args, err)
			continue
		}
		if !strings.Contains(out, tc.path) {
			t.Errorf("%v output %q missing %s", tc.args, out, tc.path)
		}
		if seen["GET "+tc.path] != 1 {
			t.Errorf("%v made %d GETs to %s", tc.args, seen["GET "+tc.path], tc.path)
		}
	}
}

func TestOperabilityRejectsUnsafeIDs(t *testing.T) {
	isolateEnv(t)
	for _, args := range [][]string{
		{"job", "../policy"},
		{"job", "cancel", "../policy"},
		{"job", "retry", "job/01"},
		{"system", "sys/01"},
		{"enrollment", ""},
		{"logs", "att?x"},
	} {
		if _, _, err := runCLI(t, append(args, "--endpoint", "http://127.0.0.1:1"), ""); err == nil {
			t.Errorf("%v succeeded; want unsafe id rejection", args)
		}
	}
}

func TestJobCancelAndRetryCommands(t *testing.T) {
	isolateEnv(t)
	type captured struct {
		method string
		path   string
		query  string
		key    string
		ua     string
	}
	var (
		mu  sync.Mutex
		got captured
	)
	lastReq := func() captured {
		mu.Lock()
		defer mu.Unlock()
		return got
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		got = captured{
			method: r.Method,
			path:   r.URL.Path,
			query:  r.URL.RawQuery,
			key:    r.Header.Get("Idempotency-Key"),
			ua:     r.Header.Get("User-Agent"),
		}
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		if strings.HasSuffix(r.URL.Path, "/retry") {
			w.WriteHeader(http.StatusCreated)
			_, _ = io.WriteString(w, `{"id":"job_02","state":"queued","retry_of_job_id":"job_01"}`)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, `{"id":"job_01","state":"cancelled"}`)
	}))
	defer server.Close()

	out, _, err := runCLI(t, []string{
		"job", "cancel", "job_01", "--endpoint", server.URL, "--idempotency-key", "cancel-k1", "--dry-run",
	}, "")
	if err != nil {
		t.Fatalf("job cancel: %v", err)
	}
	if !strings.Contains(out, `"state":"cancelled"`) {
		t.Fatalf("job cancel output = %q", out)
	}
	req := lastReq()
	if req.method != http.MethodPost || req.path != "/v1/control/jobs/job_01/cancel" || req.query != "dry_run=true" || req.key != "cancel-k1" {
		t.Fatalf("unexpected cancel request: %+v", req)
	}
	if !strings.HasPrefix(req.ua, "chefgroep-exec-cli/") {
		t.Fatalf("User-Agent = %q; want chefgroep-exec-cli/*", req.ua)
	}

	out, _, err = runCLI(t, []string{
		"job", "retry", "job_01", "--endpoint", server.URL, "--idempotency-key", "retry-k1", "--dry-run", "--expected-dispatch-mode", "live",
	}, "")
	if err != nil {
		t.Fatalf("job retry: %v", err)
	}
	if !strings.Contains(out, `"retry_of_job_id":"job_01"`) {
		t.Fatalf("job retry output = %q", out)
	}
	req = lastReq()
	if req.method != http.MethodPost || req.path != "/v1/control/jobs/job_01/retry" || req.key != "retry-k1" {
		t.Fatalf("unexpected retry request: %+v", req)
	}
	if req.query != "dry_run=true&expected_dispatch_mode=live" {
		t.Fatalf("retry query = %q; want dry_run=true&expected_dispatch_mode=live", req.query)
	}

	// Leading flags before cancel/retry still dispatch to the action subcommand.
	if _, _, err := runCLI(t, []string{"job", "--endpoint", server.URL, "cancel", "job_01"}, ""); err != nil {
		t.Fatalf("job cancel with leading --endpoint: %v", err)
	}
	req = lastReq()
	if req.method != http.MethodPost || req.path != "/v1/control/jobs/job_01/cancel" || !strings.HasPrefix(req.key, "cli-cancel-") {
		t.Fatalf("leading-flag cancel request = %+v", req)
	}
	firstDefaultCancelKey := req.key

	// Re-running job cancel without --idempotency-key derives the same key so
	// retries after a timeout/dropped connection are deduplicated server-side.
	if _, _, err := runCLI(t, []string{"job", "cancel", "job_01", "--endpoint", server.URL}, ""); err != nil {
		t.Fatalf("second default job cancel: %v", err)
	}
	if req = lastReq(); req.key != firstDefaultCancelKey {
		t.Fatalf("second default cancel key = %q; want deterministic %q", req.key, firstDefaultCancelKey)
	}

	// Distinct cancel parameters (--dry-run or different job id) derive distinct keys.
	if _, _, err := runCLI(t, []string{"job", "cancel", "job_01", "--dry-run", "--endpoint", server.URL}, ""); err != nil {
		t.Fatalf("dry-run default job cancel: %v", err)
	}
	if req = lastReq(); req.key == firstDefaultCancelKey || !strings.HasPrefix(req.key, "cli-cancel-") {
		t.Fatalf("dry-run cancel key = %q; want distinct cli-cancel-* key from %q", req.key, firstDefaultCancelKey)
	}
	if _, _, err := runCLI(t, []string{"job", "cancel", "job_02", "--endpoint", server.URL}, ""); err != nil {
		t.Fatalf("other-job default job cancel: %v", err)
	}
	if req = lastReq(); req.key == firstDefaultCancelKey || !strings.HasPrefix(req.key, "cli-cancel-") {
		t.Fatalf("other-job cancel key = %q; want distinct cli-cancel-* key from %q", req.key, firstDefaultCancelKey)
	}

	if _, _, err := runCLI(t, []string{"job", "--endpoint=" + server.URL, "--dry-run", "retry", "job_01"}, ""); err != nil {
		t.Fatalf("job retry with leading flags: %v", err)
	}
	req = lastReq()
	if req.method != http.MethodPost || req.path != "/v1/control/jobs/job_01/retry" || req.query != "dry_run=true" || !strings.HasPrefix(req.key, "cli-retry-") {
		t.Fatalf("leading-flag retry request = %+v", req)
	}
}

func TestJobActionValidationAndErrors(t *testing.T) {
	isolateEnv(t)
	t.Setenv(envAuthToken, "super-secret-bearer")
	noRequestServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Errorf("unexpected HTTP request during CLI validation: %s %s", r.Method, r.URL.Path)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer noRequestServer.Close()

	for _, tc := range []struct {
		args []string
		want string
	}{
		{[]string{"job", "cancel", "--endpoint", noRequestServer.URL}, "job cancel requires exactly one job id"},
		{[]string{"job", "--endpoint", noRequestServer.URL, "retry"}, "job retry requires exactly one job id"},
		{[]string{"job", "cancel", "job_01", "extra", "--endpoint", noRequestServer.URL}, "job cancel requires exactly one job id"},
		{[]string{"job", "retry", "job_01", "extra", "--endpoint", noRequestServer.URL}, "job retry requires exactly one job id"},
		{[]string{"job", "cancel", "job_01", "--idempotency-key", "", "--endpoint", noRequestServer.URL}, "invalid --idempotency-key"},
		{[]string{"job", "cancel", "job_01", "--idempotency-key", "   ", "--endpoint", noRequestServer.URL}, "invalid --idempotency-key"},
		{[]string{"job", "cancel", "job_01", "--idempotency-key", "bad\nkey", "--endpoint", noRequestServer.URL}, "invalid --idempotency-key"},
		{[]string{"job", "retry", "job_01", "--expected-dispatch-mode", "bogus", "--endpoint", noRequestServer.URL}, "invalid --expected-dispatch-mode"},
	} {
		_, _, err := runCLI(t, tc.args, "")
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%v err = %v; want error containing %q", tc.args, err, tc.want)
		}
	}

	// Transport failures with auto-generated keys report the generated key for safe replay.
	closed := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	closedURL := closed.URL
	closed.Close()
	if _, _, err := runCLI(t, []string{"job", "retry", "job_01", "--endpoint", closedURL}, ""); err == nil || !strings.Contains(err.Error(), "--idempotency-key cli-retry-") {
		t.Fatalf("transport error = %v; want generated --idempotency-key hint", err)
	}

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusConflict)
		_, _ = io.WriteString(w, `{"title":"Conflict","detail":"job is active super-secret-bearer"}`)
	}))
	defer server.Close()
	if _, _, err := runCLI(t, []string{"job", "retry", "job_01", "--endpoint", server.URL}, ""); err == nil || !strings.Contains(err.Error(), "409") {
		t.Fatalf("job retry conflict err = %v; want 409 error", err)
	}
	_, _, err := runCLI(t, []string{"job", "cancel", "job_01", "--endpoint", server.URL}, "")
	if err == nil || !strings.Contains(err.Error(), "409") {
		t.Fatalf("job cancel conflict err = %v; want 409 error", err)
	}
	if strings.Contains(err.Error(), "super-secret-bearer") || !strings.Contains(err.Error(), "[REDACTED]") {
		t.Fatalf("job cancel error did not redact bearer token: %v", err)
	}
}

func TestImportConfigCommand(t *testing.T) {
	isolateEnv(t)
	var got applyRequest
	server := applyServer(t, http.StatusAccepted, `{"id":"config","state":"accepted"}`, &got)
	defer server.Close()
	out, _, err := runCLI(t, []string{
		"import-config", "--endpoint", server.URL, "--file", "-", "--if-match", "rev-2", "--dry-run",
	}, `{"schema_version":1}`)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out, `"state":"accepted"`) {
		t.Errorf("import-config output = %q; want accepted body", out)
	}
	if got.method != http.MethodPut || got.path != "/v1/control/config/import" {
		t.Errorf("request = %s %s; want PUT config import", got.method, got.path)
	}
	if got.query != "dry_run=true" || got.ifMatch != `"rev-2"` || got.body != `{"schema_version":1}` {
		t.Errorf("unexpected import request: %+v", got)
	}
}

func TestImportConfigValidation(t *testing.T) {
	isolateEnv(t)
	for _, tc := range []struct {
		args  []string
		stdin string
	}{
		{[]string{"import-config", "--endpoint", "http://127.0.0.1:1", "--if-match", "1"}, `{}`},
		{[]string{"import-config", "--endpoint", "http://127.0.0.1:1", "--file", "-"}, `{}`},
		{[]string{"import-config", "--endpoint", "http://127.0.0.1:1", "--file", "-", "--if-match", "bad"}, `{}`},
		{[]string{"import-config", "--endpoint", "http://127.0.0.1:1", "--file", "-", "--if-match", "1"}, `{`},
	} {
		if _, _, err := runCLI(t, tc.args, tc.stdin); err == nil {
			t.Errorf("%v succeeded; want validation error", tc.args)
		}
	}
}

func copyBootstrapFiles(t *testing.T, dst string) {
	t.Helper()
	src := "../../configs/bootstrap"
	if err := os.MkdirAll(dst, 0o700); err != nil {
		t.Fatal(err)
	}
	entries, err := os.ReadDir(src)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if entry.IsDir() || filepath.Ext(entry.Name()) != ".json" {
			continue
		}
		raw, err := os.ReadFile(filepath.Join(src, entry.Name()))
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dst, entry.Name()), raw, 0o600); err != nil {
			t.Fatal(err)
		}
	}
}

func copyBootstrapDir(t *testing.T) string {
	t.Helper()
	dst := t.TempDir()
	copyBootstrapFiles(t, dst)
	return dst
}

func copySchemaFiles(t *testing.T, dst string) {
	t.Helper()
	src := "../../schemas"
	if err := os.MkdirAll(dst, 0o700); err != nil {
		t.Fatal(err)
	}
	entries, err := os.ReadDir(src)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".schema.json") {
			continue
		}
		raw, err := os.ReadFile(filepath.Join(src, entry.Name()))
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dst, entry.Name()), raw, 0o600); err != nil {
			t.Fatal(err)
		}
	}
}

func TestValidateBootstrapCommand(t *testing.T) {
	isolateEnv(t)
	out, _, err := runCLI(t, []string{"validate-bootstrap", "--schemas", "../../schemas", "../../configs/bootstrap"}, "")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out, "valid: ") || !strings.Contains(out, "../../configs/bootstrap") {
		t.Fatalf("validate-bootstrap output = %q", out)
	}
}

func TestValidateBootstrapTreatsBootstrapDirAsLiteral(t *testing.T) {
	isolateEnv(t)
	root := t.TempDir()
	literal := filepath.Join(root, "prod[1]")
	if err := os.Mkdir(literal, 0o700); err != nil {
		t.Fatal(err)
	}
	copyBootstrapFiles(t, filepath.Join(root, "prod1"))
	out, stderr, err := runCLI(t, []string{"validate-bootstrap", "--schemas", "../../schemas", literal}, "")
	if err == nil || !strings.Contains(err.Error(), "missing platform-policy.json") {
		t.Fatalf("validate-bootstrap err=%v; want literal empty directory rejection", err)
	}
	if out != "" {
		t.Fatalf("stdout=%q; want validation diagnostics only on stderr", out)
	}
	if !strings.Contains(stderr, "invalid: ") {
		t.Fatalf("stderr=%q; want invalid diagnostic", stderr)
	}
}

func TestValidateBootstrapTreatsSchemaDirAsLiteral(t *testing.T) {
	isolateEnv(t)
	root := t.TempDir()
	literal := filepath.Join(root, "schemas[1]")
	if err := os.Mkdir(literal, 0o700); err != nil {
		t.Fatal(err)
	}
	copySchemaFiles(t, filepath.Join(root, "schemas1"))
	_, _, err := runCLI(t, []string{"validate-bootstrap", "--schemas", literal, copyBootstrapDir(t)}, "")
	if err == nil || !strings.Contains(err.Error(), "expected 22 schemas") {
		t.Fatalf("validate-bootstrap err=%v; want literal empty schema directory rejection", err)
	}
}

func TestValidateBootstrapRejectsLeaseInvariantViolation(t *testing.T) {
	isolateEnv(t)
	dir := copyBootstrapDir(t)
	path := filepath.Join(dir, "platform-policy.json")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	broken := strings.Replace(string(raw), `"running_lease_ttl_ms": 45000`, `"running_lease_ttl_ms": 1`, 1)
	if broken == string(raw) {
		t.Fatal("platform-policy fixture running lease TTL not found")
	}
	if err := os.WriteFile(path, []byte(broken), 0o600); err != nil {
		t.Fatal(err)
	}
	_, _, err = runCLI(t, []string{"validate-bootstrap", "--schemas", "../../schemas", dir}, "")
	if err == nil || !strings.Contains(err.Error(), "running_lease_ttl_ms") {
		t.Fatalf("validate-bootstrap err = %v; want running_lease_ttl_ms rejection", err)
	}
}

func TestValidateBootstrapValidation(t *testing.T) {
	isolateEnv(t)
	for _, args := range [][]string{
		{"validate-bootstrap", "../../configs/bootstrap"},
		{"validate-bootstrap", "--schemas", "../../schemas"},
		{"validate-bootstrap", "--schemas", "../../schemas", "../../configs/bootstrap", "extra"},
	} {
		if _, _, err := runCLI(t, args, ""); err == nil {
			t.Errorf("%v succeeded; want validation error", args)
		}
	}
}

func TestValidateBootstrapRequiresDirectoryAndPlatformPolicy(t *testing.T) {
	isolateEnv(t)
	empty := t.TempDir()
	noPolicy := copyBootstrapDir(t)
	notDir := filepath.Join(noPolicy, "platform-policy.json")
	for _, tc := range []struct {
		name string
		dir  string
		want string
	}{
		{"missing", filepath.Join(empty, "missing"), "inspect bootstrap directory"},
		{"file", notDir, "is not a directory"},
		{"empty", empty, "missing platform-policy.json"},
		{"without policy", noPolicy, "missing platform-policy.json"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.dir == noPolicy {
				if err := os.Remove(notDir); err != nil {
					t.Fatal(err)
				}
			}
			out, _, err := runCLI(t, []string{"validate-bootstrap", "--json", "--schemas", "../../schemas", tc.dir}, "")
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error = %v; want %q", err, tc.want)
			}
			var report struct {
				Valid *bool  `json:"valid"`
				Error string `json:"error"`
			}
			if err := json.Unmarshal([]byte(out), &report); err != nil {
				t.Fatalf("invalid JSON report %q: %v", out, err)
			}
			if report.Valid == nil || *report.Valid || !strings.Contains(report.Error, tc.want) {
				t.Fatalf("unexpected validation report: %s", out)
			}
		})
	}
}

func TestJobHelpAndEmptyArgs(t *testing.T) {
	isolateEnv(t)

	for _, args := range [][]string{
		{"job", "help"},
		{"job", "-h"},
		{"job", "--help"},
		{"job", "--endpoint", "http://127.0.0.1:1", "--help"},
		{"job", "--endpoint=http://127.0.0.1:1", "-h"},
		{"job", "--endpoint", "http://127.0.0.1:1", "help"},
	} {
		out, errOut, err := runCLI(t, args, "")
		if err != nil {
			t.Errorf("%v = %v; want nil", args, err)
			continue
		}
		if errOut != "" {
			t.Errorf("%v stderr = %q; want empty", args, errOut)
		}
		for _, want := range []string{
			"chef-cli job <jobId>",
			"chef-cli job list",
			"chef-cli job cancel",
			"chef-cli job retry",
		} {
			if !strings.Contains(out, want) {
				t.Errorf("%v stdout missing %q:\n%s", args, want, out)
			}
		}
	}

	if out, errOut, err := runCLI(t, []string{"job"}, ""); err == nil || out != "" || !strings.Contains(errOut, "chef-cli job list") {
		t.Fatalf("job (no args) = out:%q stderr:%q err:%v; want usage on stderr and error", out, errOut, err)
	}

	for _, args := range [][]string{
		{"job", "list", "--help"},
		{"job", "cancel", "-h"},
		{"job", "retry", "-h"},
	} {
		if _, _, err := runCLI(t, args, ""); err != nil {
			t.Errorf("%v = %v; want nil", args, err)
		}
	}

	// "--" allows inspecting a job whose ID is "help" without triggering command help.
	var gotPath string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"id":"help"}`)
	}))
	defer server.Close()
	if _, _, err := runCLI(t, []string{"job", "--endpoint", server.URL, "--", "help"}, ""); err != nil {
		t.Fatalf("job -- help: %v", err)
	}
	if gotPath != "/v1/control/jobs/help" {
		t.Fatalf("job -- help path = %q; want /v1/control/jobs/help", gotPath)
	}
}
