package main

import (
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/getkin/kin-openapi/openapi3"
)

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
