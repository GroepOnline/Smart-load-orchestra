package execcmd

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func isolateEnv(t *testing.T) {
	t.Helper()
	t.Setenv("CHEF_CONFIG_FILE", filepath.Join(t.TempDir(), "contexts.json"))
	t.Setenv("CHEF_CONTEXT", "")
	t.Setenv("CHEF_CONTROL_ENDPOINT", "")
	t.Setenv("CHEF_TELEMETRY_ENDPOINT", "")
	t.Setenv("CHEF_AUTH_TOKEN", "")
	t.Setenv("CHEF_AUTH_TOKEN_URL", "")
	t.Setenv("CHEF_AUTH_CREDENTIAL_HELPER", "")
	t.Setenv("CHEF_AUTH_CREDENTIAL_STORE", "file")
	t.Setenv("CHEF_AUTH_CREDENTIAL_FILE", filepath.Join(t.TempDir(), "credentials.json"))
}

func TestProfileCommand(t *testing.T) {
	isolateEnv(t)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/v1/control/profiles":
			if r.URL.Query().Get("cursor") == "empty" {
				_, _ = io.WriteString(w, `{"items":[]}`)
				return
			}
			_, _ = io.WriteString(w, `{"items":[{"id":"prf_01","revision":2,"cache_policy":"read_write","cache_store_id":"csh_01","timeout_sec":900,"service_templates":{"postgres":{"image":"postgres@sha256:0000000000000000000000000000000000000000000000000000000000000001","ports":[5432],"resources":{"cpu_millis":500,"memory_bytes":536870912}}}}],"next_cursor":"prf_01"}`)
		case "/v1/control/profiles/prf_01":
			_, _ = io.WriteString(w, `{"id":"prf_01","revision":2,"preferred_isolation_order":["oci","microvm"],"cache_policy":"read_write","cache_store_id":"csh_01","timeout_sec":900,"service_templates":{"postgres":{"image":"postgres@sha256:0000000000000000000000000000000000000000000000000000000000000001","ports":[5432],"resources":{"cpu_millis":500,"memory_bytes":536870912}}}}`)
		case "/v1/control/profiles/prf_empty":
			_, _ = io.WriteString(w, `{"id":"prf_empty","revision":1,"timeout_sec":60}`)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	cmd := ProfileCommand()
	run := func(args ...string) (string, error) {
		var stdout, stderr bytes.Buffer
		err := cmd(context.Background(), args, strings.NewReader(""), &stdout, &stderr)
		return stdout.String(), err
	}

	out, err := run("list", "--endpoint", srv.URL, "--cursor", "prf_00")
	if err != nil || !strings.Contains(out, "prf_01") || !strings.Contains(out, "Next cursor: prf_01") {
		t.Fatalf("profile list = (%q, %v)", out, err)
	}
	if out, err := run("list", "--endpoint", srv.URL, "--cursor", "empty"); err != nil || !strings.Contains(out, "(no profiles)") {
		t.Fatalf("profile list empty = (%q, %v)", out, err)
	}
	if out, err := run("list", "--endpoint", srv.URL, "--json"); err != nil || !strings.Contains(out, `"cache_store_id":"csh_01"`) {
		t.Fatalf("profile list --json = (%q, %v)", out, err)
	}
	if out, err := run("get", "prf_01", "--endpoint", srv.URL); err != nil || !strings.Contains(out, "Isolation: oci,microvm") {
		t.Fatalf("profile get = (%q, %v)", out, err)
	}
	if out, err := run("prf_empty", "--endpoint", srv.URL); err != nil || !strings.Contains(out, "Service templates: (none)") {
		t.Fatalf("profile shorthand empty = (%q, %v)", out, err)
	}
	if out, err := run("prf_01", "--endpoint", srv.URL, "--json"); err != nil || !strings.Contains(out, `"id":"prf_01"`) {
		t.Fatalf("profile shorthand --json = (%q, %v)", out, err)
	}
	if out, err := run("--help"); err != nil || !strings.Contains(out, "chef-cli profile list") {
		t.Fatalf("profile --help = (%q, %v)", out, err)
	}
	if _, err := run(); err == nil {
		t.Fatal("expected error for bare profile")
	}
	if _, err := run("list", "extra", "--endpoint", srv.URL); err == nil {
		t.Fatal("expected error for extra positional arg")
	}
	if _, err := run("get", "--endpoint", srv.URL); err == nil {
		t.Fatal("expected error for missing id")
	}
}

func TestCacheStoreCommand(t *testing.T) {
	isolateEnv(t)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/v1/control/cache-stores":
			if r.URL.Query().Get("cursor") == "empty" {
				_, _ = io.WriteString(w, `{"items":[]}`)
				return
			}
			_, _ = io.WriteString(w, `{"items":[{"id":"csh_01","revision":3,"endpoint":"https://cas.example.com","bucket":"slo-cache","secret_ref":"sec_01","presign_ttl_sec":300,"part_size_bytes":16777216,"namespace_policy":{"trusted":"trusted/","untrusted":"pr/"}}],"next_cursor":"csh_01"}`)
		case "/v1/control/cache-stores/csh_01":
			_, _ = io.WriteString(w, `{"id":"csh_01","revision":3,"endpoint":"https://cas.example.com","bucket":"slo-cache","secret_ref":"sec_01","presign_ttl_sec":300,"part_size_bytes":16777216,"namespace_policy":{"trusted":"trusted/","untrusted":"pr/"}}`)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	cmd := CacheStoreCommand()
	run := func(args ...string) (string, error) {
		var stdout, stderr bytes.Buffer
		err := cmd(context.Background(), args, strings.NewReader(""), &stdout, &stderr)
		return stdout.String(), err
	}

	if out, err := run("list", "--endpoint", srv.URL, "--cursor", "csh_00"); err != nil || !strings.Contains(out, "slo-cache") {
		t.Fatalf("cache-store list = (%q, %v)", out, err)
	}
	if out, err := run("list", "--endpoint", srv.URL, "--cursor", "empty"); err != nil || !strings.Contains(out, "(no cache stores)") {
		t.Fatalf("cache-store list empty = (%q, %v)", out, err)
	}
	if out, err := run("list", "--endpoint", srv.URL, "--json"); err != nil || !strings.Contains(out, `"bucket":"slo-cache"`) {
		t.Fatalf("cache-store list --json = (%q, %v)", out, err)
	}
	if out, err := run("get", "csh_01", "--endpoint", srv.URL); err != nil || !strings.Contains(out, "Part size: 16777216 bytes") {
		t.Fatalf("cache-store get = (%q, %v)", out, err)
	}
	if out, err := run("csh_01", "--endpoint", srv.URL, "--json"); err != nil || !strings.Contains(out, `"id":"csh_01"`) {
		t.Fatalf("cache-store shorthand --json = (%q, %v)", out, err)
	}
	if out, err := run("--help"); err != nil || !strings.Contains(out, "chef-cli cache-store list") {
		t.Fatalf("cache-store --help = (%q, %v)", out, err)
	}
	if _, err := run(); err == nil {
		t.Fatal("expected error for bare cache-store")
	}
}

func TestParseAndMergeExecFlags(t *testing.T) {
	img := "redis@sha256:0000000000000000000000000000000000000000000000000000000000000001"
	svc, err := ParseServiceFlag("redis=" + img + ",port=6379,tcp_port=6379,cpu=250,memory=134217728")
	if err != nil || svc.Name != "redis" || svc.Readiness == nil || svc.Resources == nil {
		t.Fatalf("ParseServiceFlag = (%+v, %v)", svc, err)
	}
	if _, err := ParseServiceFlag(`{"name":"pg","image":"` + img + `","ports":[5432]}`); err != nil {
		t.Fatalf("ParseServiceFlag JSON: %v", err)
	}
	for _, bad := range []string{"", "noeq", "a=", "=img", "a=img,badopt", "a=img,unknown=1", "a=img,port=0", "a=img,tcp_port=99999", "a=img,cpu=0", "a=img,memory=-5", "{bad", `{"name":"only"}`} {
		if _, err := ParseServiceFlag(bad); err == nil {
			t.Fatalf("ParseServiceFlag(%q) succeeded, want error", bad)
		}
	}

	up1 := "job_01J00000000000000000000001"
	up2 := "job_01J00000000000000000000002"
	binding, err := ParseOutputInputFlag(up1 + ":sha=BUILD_SHA@build:required")
	if err != nil || binding.JobID != up1 || !binding.Input.Required {
		t.Fatalf("ParseOutputInputFlag = (%+v, %v)", binding, err)
	}
	if opt, err := ParseOutputInputFlag(up1 + ":sha:optional"); err != nil || opt.Input.Required {
		t.Fatalf("ParseOutputInputFlag optional = (%+v, %v)", opt, err)
	}
	for _, bad := range []string{"", "bad-id:k", up1 + ":", up1 + ":k=:required", up1 + ":k@:required", up1 + ":k:bogus", up1 + ":=ENV"} {
		if _, err := ParseOutputInputFlag(bad); err == nil {
			t.Fatalf("ParseOutputInputFlag(%q) succeeded, want error", bad)
		}
	}

	doc := map[string]any{
		"depends_on":   []domain.JobDependency{{JobID: up1}},
		"service_refs": []string{"existing"},
		"services":     []domain.ServiceContainer{{Name: "db", Image: img}},
	}
	passthrough := func(existing []domain.JobDependency, _ []string) ([]domain.JobDependency, error) {
		return existing, nil
	}
	err = MergeJobExecFlags(doc, passthrough, nil, []string{"postgres"}, []string{"redis=" + img + ",port=6379"}, []string{up1 + ":sha=BUILD_SHA:required", up2 + ":ver@rel"})
	if err != nil {
		t.Fatalf("MergeJobExecFlags: %v", err)
	}
	if err := MergeJobExecFlags(doc, passthrough, nil, []string{"postgres"}, nil, nil); err == nil {
		t.Fatal("expected duplicate --service-ref error")
	}
	if err := MergeJobExecFlags(doc, passthrough, nil, nil, []string{"redis=" + img}, nil); err == nil {
		t.Fatal("expected duplicate --service error")
	}
	if err := MergeJobExecFlags(map[string]any{}, passthrough, nil, []string{"bad name"}, nil, nil); err == nil {
		t.Fatal("expected invalid --service-ref error")
	}
}

func TestWriteJobAttemptsTable(t *testing.T) {
	var buf bytes.Buffer
	if err := WriteJobAttemptsTable(&buf, AttemptsPage{}); err != nil || !strings.Contains(buf.String(), "(no attempts)") {
		t.Fatalf("empty attempts = (%q, %v)", buf.String(), err)
	}

	buf.Reset()
	outcome := "success"
	err := WriteJobAttemptsTable(&buf, AttemptsPage{
		Items: []AttemptSummary{{
			ID:           "att_01",
			State:        "succeeded",
			OutcomeClass: &outcome,
			SystemID:     "sys_01",
			CacheTelemetry: &domain.AttemptCacheTelemetry{
				Hits: 12, Misses: 3, RemoteHits: 8, RemoteMisses: 1,
				RemoteDownloadBytes: 2048, RemoteUploadBytes: 512, RemoteLatencyMS: 42,
			},
			Outputs: map[string]string{
				"long": strings.Repeat("x", 40),
				"sha":  "abc",
			},
		}, {
			ID: "att_02",
		}},
		NextCursor: "att_02",
	})
	if err != nil {
		t.Fatalf("WriteJobAttemptsTable: %v", err)
	}
	out := buf.String()
	for _, want := range []string{"att_01", "hit=12 miss=3 rhit=8", "sha=abc", "...", "Next cursor: att_02"} {
		if !strings.Contains(out, want) {
			t.Fatalf("missing %q in:\n%s", want, out)
		}
	}

	buf.Reset()
	line := 42
	col := 7
	err = WriteJobAttemptsTable(&buf, AttemptsPage{
		Items: []AttemptSummary{{
			ID:      "att_03",
			State:   "failed",
			Summary: "## Failure Summary\n- TestFoo failed",
			Annotations: []domain.AttemptAnnotation{{
				Level:   domain.AnnotationLevelError,
				File:    "pkg/foo.go",
				Line:    &line,
				Col:     &col,
				Title:   "Assertion",
				Message: "expected 1 got 2",
			}},
		}},
	})
	if err != nil {
		t.Fatalf("WriteJobAttemptsTable with summary/annotations: %v", err)
	}
	detailsOut := buf.String()
	for _, want := range []string{
		"Attempt att_03:",
		"Summary:",
		"## Failure Summary",
		"Annotations (1):",
		"[ERROR] pkg/foo.go:42:7 Assertion: expected 1 got 2",
	} {
		if !strings.Contains(detailsOut, want) {
			t.Fatalf("missing %q in:\n%s", want, detailsOut)
		}
	}
}
