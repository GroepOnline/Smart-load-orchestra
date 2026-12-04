package main

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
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
		{[]string{"system", "sys_01"}, "/v1/control/systems/sys_01"},
		{[]string{"enrollment", "reg_01"}, "/v1/node/enroll/reg_01/status"},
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
		{"system", "sys/01"},
		{"enrollment", ""},
		{"logs", "att?x"},
	} {
		if _, _, err := runCLI(t, append(args, "--endpoint", "http://127.0.0.1:1"), ""); err == nil {
			t.Errorf("%v succeeded; want unsafe id rejection", args)
		}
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
