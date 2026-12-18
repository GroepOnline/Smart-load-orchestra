package main

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/getkin/kin-openapi/openapi3"
)

func runCLI(t *testing.T, args []string, stdin string) (stdout, stderr string, err error) {
	t.Helper()
	var out, errb bytes.Buffer
	err = run(args, strings.NewReader(stdin), &out, &errb)
	return out.String(), errb.String(), err
}

func isolateEnv(t *testing.T) {
	t.Helper()
	t.Setenv(envControlEndpoint, "")
	t.Setenv(envAuthToken, "")
}

func setVersion(t *testing.T, v string) {
	t.Helper()
	old := version
	version = v
	t.Cleanup(func() { version = old })
}

func TestRunDispatch(t *testing.T) {
	isolateEnv(t)
	if _, _, err := runCLI(t, nil, ""); err == nil {
		t.Error("run() with no args succeeded; want error")
	}
	for _, help := range []string{"help", "-h", "--help"} {
		out, _, err := runCLI(t, []string{help}, "")
		if err != nil {
			t.Errorf("run(%q) = %v; want nil", help, err)
		}
		if !strings.Contains(out, "chef-cli") {
			t.Errorf("run(%q) output missing usage: %q", help, out)
		}
	}
	if _, stderr, err := runCLI(t, []string{"bogus"}, ""); err == nil || !strings.Contains(stderr, "Usage") {
		t.Errorf("run(bogus) = %v, stderr %q; want error + usage", err, stderr)
	}
}

func TestSubcommandHelp(t *testing.T) {
	isolateEnv(t)
	for _, cmd := range []string{"version", "whoami", "apply", "validate", "register-toolchains"} {
		if _, _, err := runCLI(t, []string{cmd, "-h"}, ""); err != nil {
			t.Errorf("run(%s -h) = %v; want nil", cmd, err)
		}
	}
}

func TestVersionText(t *testing.T) {
	isolateEnv(t)
	setVersion(t, "1.2.3")
	out, _, err := runCLI(t, []string{"version"}, "")
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"component: chef-cli", "version: 1.2.3", "go_version: go"} {
		if !strings.Contains(out, want) {
			t.Errorf("version output missing %q:\n%s", want, out)
		}
	}
}

func TestVersionJSON(t *testing.T) {
	isolateEnv(t)
	setVersion(t, "2.0.0-rc.1")
	out, _, err := runCLI(t, []string{"version", "--json"}, "")
	if err != nil {
		t.Fatal(err)
	}
	var info versionInfo
	if err := json.Unmarshal([]byte(out), &info); err != nil {
		t.Fatalf("version --json not parseable: %v\n%s", err, out)
	}
	if info.Component != "chef-cli" || info.Version != "2.0.0-rc.1" || info.GoVersion == "" {
		t.Errorf("unexpected versionInfo: %+v", info)
	}
}

func TestCliVersionFallbacks(t *testing.T) {
	setVersion(t, "not a version!")
	if got := cliVersion(); got != "dev" {
		t.Errorf("cliVersion() with invalid ldflags version = %q; want dev", got)
	}
	setVersion(t, "v9.9.9")
	if got := cliVersion(); got != "v9.9.9" {
		t.Errorf("cliVersion() = %q; want v9.9.9", got)
	}
}

func TestVersionRejectsArgs(t *testing.T) {
	isolateEnv(t)
	if _, _, err := runCLI(t, []string{"version", "extra"}, ""); err == nil {
		t.Error("version with positional arg succeeded; want error")
	}
}

func TestMainSmoke(t *testing.T) {
	args := os.Args
	t.Cleanup(func() { os.Args = args })
	os.Args = []string{"chef-cli", "version"}
	main()
}

func whoamiServer(t *testing.T, status int, body string, check func(*http.Request)) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != whoamiPath {
			t.Errorf("path = %q; want %q", r.URL.Path, whoamiPath)
		}
		if check != nil {
			check(r)
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_, _ = io.WriteString(w, body)
	}))
}

func TestWhoamiSuccess(t *testing.T) {
	isolateEnv(t)
	setVersion(t, "1.0.0")
	const token = "test-token-abc"
	t.Setenv(envAuthToken, token)
	server := whoamiServer(t, http.StatusOK, `{"subject":"sys_01","scopes":["control:read"]}`, func(r *http.Request) {
		if got := r.Header.Get("User-Agent"); got != "chefgroep-exec-cli/1.0.0" {
			t.Errorf("User-Agent = %q; want chefgroep-exec-cli/1.0.0", got)
		}
		if got := r.Header.Get("Authorization"); got != "Bearer "+token {
			t.Errorf("Authorization = %q; want Bearer token", got)
		}
	})
	defer server.Close()
	out, _, err := runCLI(t, []string{"whoami", "--endpoint", server.URL + "/"}, "")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out, `"subject":"sys_01"`) {
		t.Errorf("whoami output = %q; want identity JSON", out)
	}
}

func TestWhoamiNoTokenNoAuthHeader(t *testing.T) {
	isolateEnv(t)
	server := whoamiServer(t, http.StatusOK, `{"subject":"sys_02","scopes":[]}`, func(r *http.Request) {
		if got := r.Header.Get("Authorization"); got != "" {
			t.Errorf("Authorization = %q; want empty", got)
		}
		if got := r.Header.Get("User-Agent"); !strings.HasPrefix(got, "chefgroep-exec-cli/") {
			t.Errorf("User-Agent = %q; want chefgroep-exec-cli/ prefix", got)
		}
	})
	defer server.Close()
	if _, _, err := runCLI(t, []string{"whoami", "--endpoint", server.URL}, ""); err != nil {
		t.Fatal(err)
	}
}

func TestWhoamiFromEnvEndpoint(t *testing.T) {
	isolateEnv(t)
	server := whoamiServer(t, http.StatusOK, `{"subject":"sys_03","scopes":[]}`, nil)
	defer server.Close()
	t.Setenv(envControlEndpoint, server.URL)
	if _, _, err := runCLI(t, []string{"whoami"}, ""); err != nil {
		t.Fatal(err)
	}
}

func TestWhoamiHTTPError(t *testing.T) {
	isolateEnv(t)
	for _, status := range []int{http.StatusUnauthorized, http.StatusInternalServerError} {
		server := whoamiServer(t, status, `{"title":"nope"}`, nil)
		out, _, err := runCLI(t, []string{"whoami", "--endpoint", server.URL}, "")
		server.Close()
		if err == nil {
			t.Errorf("whoami status %d succeeded; want error", status)
			continue
		}
		if !strings.Contains(err.Error(), "failed") {
			t.Errorf("whoami status %d error = %q; want status diagnostic", status, err)
		}
		if out != "" {
			t.Errorf("whoami status %d wrote %q to stdout; want empty", status, out)
		}
	}
}

func TestWhoamiTokenNeverPrinted(t *testing.T) {
	isolateEnv(t)
	const token = "s3cr3t-bearer-token-xyz"
	t.Setenv(envAuthToken, token)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = io.WriteString(w, `{"title":"unauthorized"}`)
	}))
	defer server.Close()
	out, stderr, err := runCLI(t, []string{"whoami", "--endpoint", server.URL}, "")
	if err == nil {
		t.Fatal("whoami with 401 succeeded; want error")
	}
	for name, text := range map[string]string{"stdout": out, "stderr": stderr, "error": err.Error()} {
		if strings.Contains(text, token) {
			t.Errorf("%s leaked auth token: %q", name, text)
		}
	}
}

func TestResolveEndpointErrors(t *testing.T) {
	isolateEnv(t)
	if _, _, err := runCLI(t, []string{"whoami"}, ""); err == nil || !strings.Contains(err.Error(), envControlEndpoint) {
		t.Errorf("whoami without endpoint = %v; want CHEF_CONTROL_ENDPOINT hint", err)
	}
	for _, bad := range []string{"notaurl", "ftp://example.com", "http://user:pass@host", "://broken"} {
		if _, _, err := runCLI(t, []string{"whoami", "--endpoint", bad}, ""); err == nil {
			t.Errorf("whoami --endpoint %q succeeded; want error", bad)
		}
	}
}

func TestWhoamiRejectsArgs(t *testing.T) {
	isolateEnv(t)
	if _, _, err := runCLI(t, []string{"whoami", "extra"}, ""); err == nil {
		t.Error("whoami with positional arg succeeded; want error")
	}
}

type applyRequest struct {
	method        string
	path          string
	query         string
	ifNoneMatch   string
	ifMatch       string
	contentType   string
	userAgent     string
	authorization string
	body          string
}

func applyServer(t *testing.T, status int, responseBody string, got *applyRequest) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		*got = applyRequest{
			method:        r.Method,
			path:          r.URL.Path,
			query:         r.URL.RawQuery,
			ifNoneMatch:   r.Header.Get("If-None-Match"),
			ifMatch:       r.Header.Get("If-Match"),
			contentType:   r.Header.Get("Content-Type"),
			userAgent:     r.Header.Get("User-Agent"),
			authorization: r.Header.Get("Authorization"),
			body:          string(b),
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("ETag", `"rev-9"`)
		w.WriteHeader(status)
		_, _ = io.WriteString(w, responseBody)
	}))
}

func writeTempJSON(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "doc.json")
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestApplyCreateOnly(t *testing.T) {
	isolateEnv(t)
	setVersion(t, "3.1.4")
	t.Setenv(envAuthToken, "apply-token")
	var got applyRequest
	server := applyServer(t, http.StatusCreated, `{"id":"sch_x","revision":1}`, &got)
	defer server.Close()
	doc := writeTempJSON(t, `{"kind":"test"}`)
	out, _, err := runCLI(t, []string{
		"apply", "/v1/control/schemas/test", "--file", doc,
		"--endpoint", server.URL, "--create-only",
	}, "")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out, `"id":"sch_x"`) {
		t.Errorf("apply output = %q; want response body", out)
	}
	if got.method != http.MethodPut || got.path != "/v1/control/schemas/test" {
		t.Errorf("request = %s %s; want PUT /v1/control/schemas/test", got.method, got.path)
	}
	if got.ifNoneMatch != "*" {
		t.Errorf("If-None-Match = %q; want *", got.ifNoneMatch)
	}
	if got.ifMatch != "" {
		t.Errorf("If-Match = %q; want empty", got.ifMatch)
	}
	if got.contentType != "application/json" {
		t.Errorf("Content-Type = %q; want application/json", got.contentType)
	}
	if got.userAgent != "chefgroep-exec-cli/3.1.4" {
		t.Errorf("User-Agent = %q; want chefgroep-exec-cli/3.1.4", got.userAgent)
	}
	if got.authorization != "Bearer apply-token" {
		t.Errorf("Authorization = %q; want bearer token", got.authorization)
	}
	if got.body != `{"kind":"test"}` {
		t.Errorf("body = %q; want document", got.body)
	}
}

func TestApplyIfMatchForms(t *testing.T) {
	isolateEnv(t)
	for _, tt := range []struct{ in, want string }{
		{"rev-3", `"rev-3"`},
		{`"rev-4"`, `"rev-4"`},
		{"7", `"rev-7"`},
		{"rev-007", `"rev-007"`},
	} {
		var got applyRequest
		server := applyServer(t, http.StatusOK, `{}`, &got)
		doc := writeTempJSON(t, `{}`)
		_, _, err := runCLI(t, []string{
			"apply", "/v1/control/policy", "--file", doc,
			"--endpoint", server.URL, "--if-match", tt.in,
		}, "")
		server.Close()
		if err != nil {
			t.Errorf("--if-match %q: %v", tt.in, err)
			continue
		}
		if got.ifMatch != tt.want {
			t.Errorf("--if-match %q produced If-Match %q; want %q", tt.in, got.ifMatch, tt.want)
		}
	}
}

func TestApplyDryRun(t *testing.T) {
	isolateEnv(t)
	var got applyRequest
	server := applyServer(t, http.StatusOK, `{"dry":true}`, &got)
	defer server.Close()
	doc := writeTempJSON(t, `{"a":1}`)
	if _, _, err := runCLI(t, []string{
		"apply", "/v1/control/policy", "--file", doc,
		"--endpoint", server.URL, "--if-match", "rev-1", "--dry-run",
	}, ""); err != nil {
		t.Fatal(err)
	}
	if got.ifMatch != `"rev-1"` || got.ifNoneMatch != "" {
		t.Error("dry-run PUT did not send only the revision precondition")
	}
	if got.query != "dry_run=true" {
		t.Errorf("query = %q; want dry_run=true", got.query)
	}
}

func TestDryRunPUTMatchesOpenAPI(t *testing.T) {
	for _, plane := range []string{"control", "node", "telemetry"} {
		loader := openapi3.NewLoader()
		doc, err := loader.LoadFromFile(filepath.Join("..", "..", "api", "openapi", plane+"-v1.yaml"))
		if err != nil {
			t.Fatal(err)
		}
		for template, item := range doc.Paths.Map() {
			path := strings.ReplaceAll(template, "{id}", "example_01")
			want := false
			if item.Put != nil {
				for _, param := range item.Put.Parameters {
					if param.Value != nil && param.Value.In == "query" && param.Value.Name == "dry_run" {
						want = true
					}
				}
			}
			if got := supportsDryRunPUT(path); got != want {
				t.Errorf("dry-run PUT support for %s = %t; OpenAPI declares %t", template, got, want)
			}
		}
	}
}

func TestApplyDryRunRefusesUnsupportedRequests(t *testing.T) {
	isolateEnv(t)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("refused dry-run unexpectedly reached transport")
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()
	for _, tc := range []struct{ path, endpoint, flag, want string }{
		{"/v1/control/pools", server.URL, "--if-match=1", "not supported"},
		{"/v1/control/rules/evaluate", server.URL, "--if-match=1", "not supported"},
		{"/v1/control/policy", server.URL, "--create-only", "requires --if-match"},
		{"/v1/control/policy", server.URL + "?mode=test", "--if-match=1", "without a path"},
	} {
		_, _, err := runCLI(t, []string{"apply", tc.path, "--file=-", "--endpoint", tc.endpoint, tc.flag, "--dry-run"}, "{}")
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: got %v; want %q", tc.path, err, tc.want)
		}
	}
}

func TestResponseRedactsCredential(t *testing.T) {
	isolateEnv(t)
	const token = "synthetic-contract-token"
	t.Setenv(envAuthToken, token)
	for _, status := range []int{http.StatusOK, http.StatusBadRequest} {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(status)
			_, _ = io.WriteString(w, `{"detail":"request context: `+token+`"}`)
		}))
		for _, args := range [][]string{
			{"whoami", "--endpoint", server.URL},
			{"apply", "/v1/control/policy", "--endpoint", server.URL, "--file=-", "--if-match=1"},
		} {
			out, stderr, err := runCLI(t, args, "{}")
			if (err != nil) != (status != http.StatusOK) {
				t.Errorf("%s: unexpected error presence for HTTP %d", args[0], status)
			}
			diagnostic := out + stderr
			if err != nil {
				diagnostic += err.Error()
			}
			if strings.Contains(diagnostic, token) || !strings.Contains(diagnostic, "request context: [REDACTED]") {
				t.Errorf("%s: HTTP %d did not safely preserve response context", args[0], status)
			}
		}
		server.Close()
	}
}

func TestApplyPreconditionErrors(t *testing.T) {
	isolateEnv(t)
	doc := writeTempJSON(t, `{}`)
	base := []string{"apply", "/v1/control/policy", "--file", doc, "--endpoint", "http://127.0.0.1:1"}
	if _, _, err := runCLI(t, base, ""); err == nil {
		t.Error("apply without precondition succeeded; want error")
	}
	both := append(append([]string{}, base...), "--create-only", "--if-match", "rev-1")
	if _, _, err := runCLI(t, both, ""); err == nil {
		t.Error("apply with both preconditions succeeded; want error")
	}
	bad := append(append([]string{}, base...), "--if-match", "abc")
	if _, _, err := runCLI(t, bad, ""); err == nil {
		t.Error("apply with invalid --if-match succeeded; want error")
	}
}

func TestApplyPathAndFileErrors(t *testing.T) {
	isolateEnv(t)
	doc := writeTempJSON(t, `{}`)
	for _, path := range []string{"policy", "/v1/../etc", "/v1/x?y=1", "/v1/x#frag", "/v2/control/policy"} {
		_, _, err := runCLI(t, []string{
			"apply", path, "--file", doc, "--endpoint", "http://127.0.0.1:1", "--create-only",
		}, "")
		if err == nil {
			t.Errorf("apply path %q succeeded; want error", path)
		}
	}
	if _, _, err := runCLI(t, []string{
		"apply", "/v1/control/policy", "--endpoint", "http://127.0.0.1:1", "--create-only",
	}, ""); err == nil {
		t.Error("apply without --file succeeded; want error")
	}
	if _, _, err := runCLI(t, []string{
		"apply", "/v1/control/policy", "--file", filepath.Join(t.TempDir(), "missing.json"),
		"--endpoint", "http://127.0.0.1:1", "--create-only",
	}, ""); err == nil {
		t.Error("apply with missing file succeeded; want error")
	}
	bad := writeTempJSON(t, `{not json`)
	if _, _, err := runCLI(t, []string{
		"apply", "/v1/control/policy", "--file", bad,
		"--endpoint", "http://127.0.0.1:1", "--create-only",
	}, ""); err == nil {
		t.Error("apply with invalid JSON succeeded; want error")
	}
	if _, _, err := runCLI(t, []string{
		"apply", "/v1/control/policy", "/v1/extra", "--file", doc, "--endpoint", "http://127.0.0.1:1", "--create-only",
	}, ""); err == nil {
		t.Error("apply with two paths succeeded; want error")
	}
}

func TestApplyValidatesInputBeforeResolvingEndpoint(t *testing.T) {
	isolateEnv(t)
	_, _, err := runCLI(t, []string{"apply", "/v1/control/policy", "--file", "-", "--create-only"}, "{")
	if err == nil || !strings.Contains(err.Error(), "is not valid JSON") {
		t.Fatalf("apply error = %v; want invalid JSON before missing endpoint", err)
	}
}

func TestApplyReadsStdin(t *testing.T) {
	isolateEnv(t)
	var got applyRequest
	server := applyServer(t, http.StatusOK, `{"ok":true}`, &got)
	defer server.Close()
	out, _, err := runCLI(t, []string{
		"apply", "/v1/control/policy", "--file", "-",
		"--endpoint", server.URL, "--if-match", "rev-2",
	}, `{"from":"stdin"}`)
	if err != nil {
		t.Fatal(err)
	}
	if got.body != `{"from":"stdin"}` {
		t.Errorf("body = %q; want stdin document", got.body)
	}
	if got.ifMatch != `"rev-2"` {
		t.Errorf("If-Match = %q; want \"rev-2\"", got.ifMatch)
	}
	if !strings.Contains(out, `"ok":true`) {
		t.Errorf("apply output = %q; want response body", out)
	}
}

func TestApplyHTTPError(t *testing.T) {
	isolateEnv(t)
	var got applyRequest
	server := applyServer(t, http.StatusPreconditionFailed, `{"title":"stale revision"}`, &got)
	defer server.Close()
	doc := writeTempJSON(t, `{}`)
	_, _, err := runCLI(t, []string{
		"apply", "/v1/control/policy", "--file", doc,
		"--endpoint", server.URL, "--if-match", "rev-1",
	}, "")
	if err == nil || !strings.Contains(err.Error(), "412") {
		t.Errorf("apply 412 error = %v; want status diagnostic", err)
	}
}

func TestApplyEmptySuccessBody(t *testing.T) {
	isolateEnv(t)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()
	doc := writeTempJSON(t, `{}`)
	out, _, err := runCLI(t, []string{
		"apply", "/v1/control/policy", "--file", doc,
		"--endpoint", server.URL, "--create-only",
	}, "")
	if err != nil {
		t.Fatal(err)
	}
	if out != "" {
		t.Errorf("apply empty-body output = %q; want empty", out)
	}
}

func TestResponseBodyCap(t *testing.T) {
	isolateEnv(t)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, strings.Repeat("x", maxResponseBytes+2))
	}))
	defer server.Close()
	if _, _, err := runCLI(t, []string{"whoami", "--endpoint", server.URL}, ""); err == nil {
		t.Error("oversized response succeeded; want error")
	}
}

func TestResponseErrorTruncatesSnippet(t *testing.T) {
	isolateEnv(t)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
		_, _ = io.WriteString(w, strings.Repeat("e", 1024))
	}))
	defer server.Close()
	_, _, err := runCLI(t, []string{"whoami", "--endpoint", server.URL}, "")
	if err == nil {
		t.Fatal("502 succeeded; want error")
	}
	if len(err.Error()) > 700 {
		t.Errorf("error not truncated: %d bytes", len(err.Error()))
	}
}

func TestResponseErrorRFC9457AndFallback(t *testing.T) {
	isolateEnv(t)
	const token = "rfc9457-secret-token"
	t.Setenv(envAuthToken, token)

	t.Run("formats full RFC 9457 problem cleanly", func(t *testing.T) {
		res := &http.Response{
			StatusCode: http.StatusConflict,
			Status:     "409 Conflict",
			Header:     http.Header{"Content-Type": {"application/problem+json; charset=utf-8"}},
		}
		body := []byte(`{"type":"about:blank","title":"Conflict","status":409,"code":"ERR_JOB_ACTIVE","detail":"job is already running","instance":"/v1/control/jobs/job_01/retry"}`)
		err := responseError(http.MethodPost, "/v1/control/jobs/job_01/retry", res, body)
		msg := err.Error()
		for _, want := range []string{
			"POST /v1/control/jobs/job_01/retry failed: 409 Conflict",
			"[ERR_JOB_ACTIVE] Conflict: job is already running (instance: /v1/control/jobs/job_01/retry)",
		} {
			if !strings.Contains(msg, want) {
				t.Errorf("got %q; want substring %q", msg, want)
			}
		}
		if strings.Contains(msg, `"title":`) || strings.Contains(msg, `about:blank`) {
			t.Errorf("expected formatted summary instead of raw JSON: %q", msg)
		}
	})

	t.Run("redacts auth token across all RFC 9457 fields", func(t *testing.T) {
		res := &http.Response{
			StatusCode: http.StatusUnprocessableEntity,
			Header:     http.Header{"Content-Type": {"application/problem+json"}},
		}
		body := []byte(`{"title":"bad ` + token + `","status":422,"code":"ERR_` + token + `","detail":"detail ` + token + `","instance":"/v1/` + token + `"}`)
		err := responseError(http.MethodPut, "/v1/control/policy", res, body)
		msg := err.Error()
		if strings.Contains(msg, token) {
			t.Fatalf("error leaked auth token: %q", msg)
		}
		for _, want := range []string{
			"422 Unprocessable Entity",
			"[ERR_[REDACTED]] bad [REDACTED]: detail [REDACTED] (instance: /v1/[REDACTED])",
		} {
			if !strings.Contains(msg, want) {
				t.Errorf("got %q; want substring %q", msg, want)
			}
		}
	})

	t.Run("handles code-only and instance-only problem payloads", func(t *testing.T) {
		res := &http.Response{
			StatusCode: http.StatusBadRequest,
			Status:     "400 Bad Request",
			Header:     http.Header{"Content-Type": {"application/problem+json"}},
		}
		err := responseError(http.MethodPost, "/v1/control/jobs/job_01/retry", res, []byte(`{"code":"ERR_INVALID","detail":"bad input"}`))
		if !strings.Contains(err.Error(), "[ERR_INVALID]: bad input") {
			t.Errorf("code-only error = %q; want [ERR_INVALID]: bad input", err.Error())
		}
		err = responseError(http.MethodPost, "/v1/control/jobs/job_01/retry", res, []byte(`{"instance":"/v1/control/jobs/job_01/retry"}`))
		if !strings.Contains(err.Error(), "(instance: /v1/control/jobs/job_01/retry)") {
			t.Errorf("instance-only error = %q; want instance summary", err.Error())
		}
	})

	t.Run("falls back to bounded redacted raw snippet for non-RFC-9457 responses", func(t *testing.T) {
		res := &http.Response{
			StatusCode: http.StatusBadGateway,
			Status:     "502 Bad Gateway",
			Header:     http.Header{"Content-Type": {"text/plain"}},
		}
		plain := []byte("upstream error " + token + " " + strings.Repeat("x", 600))
		err := responseError(http.MethodGet, "/v1/control/whoami", res, plain)
		msg := err.Error()
		if strings.Contains(msg, token) || !strings.Contains(msg, "[REDACTED]") {
			t.Errorf("plain fallback did not redact token: %q", msg)
		}
		if !strings.HasSuffix(msg, "...") || len(msg) > 700 {
			t.Errorf("plain fallback not bounded: len=%d msg=%q", len(msg), msg)
		}

		jsonRes := &http.Response{
			StatusCode: http.StatusBadRequest,
			Status:     "400 Bad Request",
			Header:     http.Header{"Content-Type": {"application/json"}},
		}
		err = responseError(http.MethodGet, "/v1/control/whoami", jsonRes, []byte(`{"error":"unexpected"}`))
		if !strings.Contains(err.Error(), `{"error":"unexpected"}`) {
			t.Errorf("non-problem JSON fallback = %q; want raw snippet", err.Error())
		}

		badProblemRes := &http.Response{
			StatusCode: http.StatusInternalServerError,
			Status:     "500 Internal Server Error",
			Header:     http.Header{"Content-Type": {"application/problem+json"}},
		}
		err = responseError(http.MethodGet, "/v1/control/whoami", badProblemRes, []byte(`{not valid json`))
		if !strings.Contains(err.Error(), `{not valid json`) {
			t.Errorf("malformed problem JSON fallback = %q; want raw snippet", err.Error())
		}
	})
}

func TestValidatePass(t *testing.T) {
	isolateEnv(t)
	instance := filepath.Join("..", "..", "configs", "bootstrap", "platform-policy.json")
	schema := filepath.Join("..", "..", "schemas", "platform-policy.schema.json")
	out, _, err := runCLI(t, []string{"validate", instance, "--schema", schema}, "")
	if err != nil {
		t.Fatalf("bootstrap platform-policy failed validation: %v\n%s", err, out)
	}
	if !strings.Contains(out, "valid:") {
		t.Errorf("validate output = %q; want valid marker", out)
	}
}

func TestValidateFail(t *testing.T) {
	isolateEnv(t)
	schema := filepath.Join("..", "..", "schemas", "platform-policy.schema.json")
	instance := writeTempJSON(t, `{"revision":"not-an-integer"}`)
	out, _, err := runCLI(t, []string{"validate", instance, "--schema", schema}, "")
	if err == nil {
		t.Fatal("invalid instance validated successfully; want error")
	}
	if !strings.Contains(out, "invalid:") || !strings.Contains(out, "revision") {
		t.Errorf("validate fail output = %q; want diagnostics", out)
	}
	if !strings.Contains(err.Error(), "validation failed") {
		t.Errorf("validate fail error = %v; want validation failed", err)
	}
}

func TestValidateJSONReport(t *testing.T) {
	isolateEnv(t)
	schema := filepath.Join("..", "..", "schemas", "platform-policy.schema.json")
	instance := writeTempJSON(t, `{"revision":"not-an-integer"}`)
	out, _, err := runCLI(t, []string{"validate", instance, "--schema", schema, "--json"}, "")
	if err == nil {
		t.Fatal("invalid instance validated successfully; want error")
	}
	var report struct {
		Valid    bool             `json:"valid"`
		Instance string           `json:"instance"`
		Schema   string           `json:"schema"`
		Errors   []map[string]any `json:"errors"`
	}
	if jerr := json.Unmarshal([]byte(out), &report); jerr != nil {
		t.Fatalf("validate --json not parseable: %v\n%s", jerr, out)
	}
	if report.Valid || len(report.Errors) == 0 {
		t.Errorf("report = %+v; want valid=false with errors", report)
	}
}

func TestValidateJSONPassReport(t *testing.T) {
	isolateEnv(t)
	instance := filepath.Join("..", "..", "configs", "bootstrap", "platform-policy.json")
	schema := filepath.Join("..", "..", "schemas", "platform-policy.schema.json")
	out, _, err := runCLI(t, []string{"validate", instance, "--schema", schema, "--json"}, "")
	if err != nil {
		t.Fatal(err)
	}
	var report map[string]any
	if jerr := json.Unmarshal([]byte(out), &report); jerr != nil {
		t.Fatalf("validate --json not parseable: %v\n%s", jerr, out)
	}
	if report["valid"] != true {
		t.Errorf("report valid = %v; want true", report["valid"])
	}
}

func TestValidateStdinInstance(t *testing.T) {
	isolateEnv(t)
	schema := filepath.Join("..", "..", "schemas", "platform-policy.schema.json")
	out, _, err := runCLI(t, []string{"validate", "-", "--schema", schema}, `{"revision":"x"}`)
	if err == nil {
		t.Fatal("stdin invalid instance validated; want error")
	}
	if !strings.Contains(out, "invalid:") {
		t.Errorf("validate stdin output = %q; want diagnostics", out)
	}
}

func TestValidateInputErrors(t *testing.T) {
	isolateEnv(t)
	schema := filepath.Join("..", "..", "schemas", "platform-policy.schema.json")
	if _, _, err := runCLI(t, []string{"validate"}, ""); err == nil {
		t.Error("validate without args succeeded; want error")
	}
	if _, _, err := runCLI(t, []string{"validate", "x.json"}, ""); err == nil {
		t.Error("validate without --schema succeeded; want error")
	}
	if _, _, err := runCLI(t, []string{"validate", "x.json", "--schema", schema, "extra"}, ""); err == nil {
		t.Error("validate with extra args succeeded; want error")
	}
	if _, _, err := runCLI(t, []string{"validate", filepath.Join(t.TempDir(), "missing.json"), "--schema", schema}, ""); err == nil {
		t.Error("validate with missing instance succeeded; want error")
	}
	if _, _, err := runCLI(t, []string{"validate", "x.json", "--schema", filepath.Join(t.TempDir(), "missing.schema.json")}, ""); err == nil {
		t.Error("validate with missing schema succeeded; want error")
	}
	badJSON := writeTempJSON(t, `{oops`)
	if _, _, err := runCLI(t, []string{"validate", badJSON, "--schema", schema}, ""); err == nil {
		t.Error("validate with invalid instance JSON succeeded; want error")
	}
	badSchema := writeTempJSON(t, `{"type": 42}`)
	validInstance := writeTempJSON(t, `{}`)
	if _, _, err := runCLI(t, []string{"validate", validInstance, "--schema", badSchema}, ""); err == nil {
		t.Error("validate with invalid schema succeeded; want error")
	}
}
