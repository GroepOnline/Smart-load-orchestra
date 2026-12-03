package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/insight"
)

const alertPayload = `{"version":"4","status":"firing","alerts":[{"status":"firing","labels":{"alertname":"ChefServerHighErrorRate","severity":"warning","component":"chef-server"},"annotations":{"summary":"5xx ratio above 5%"},"startsAt":"2026-11-29T10:00:00Z","generatorURL":"https://prometheus.example/graph","fingerprint":"fp1"}]}`

func writeTemp(t *testing.T, name, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func decodeSummary(t *testing.T, output []byte) summary {
	t.Helper()
	var result summary
	if err := json.Unmarshal(output, &result); err != nil {
		t.Fatalf("decode summary: %v\n%s", err, output)
	}
	return result
}

func TestRunDryRunFromStdin(t *testing.T) {
	var stdout, stderr bytes.Buffer
	err := insightCmd(context.Background(), []string{"--repo", "owner/repo"}, strings.NewReader(alertPayload), &stdout, &stderr)
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	result := decodeSummary(t, stdout.Bytes())
	if !result.DryRun || result.Events != 1 || result.Insights != 1 || result.Created != 1 {
		t.Fatalf("result = %+v", result)
	}
	if len(result.Plans) != 1 || result.Plans[0].Action != insight.ActionCreate {
		t.Fatalf("plans = %+v", result.Plans)
	}
	if !strings.Contains(stderr.String(), "dry-run") {
		t.Fatalf("stderr = %q", stderr.String())
	}
}

func TestRunDryRunWithExistingIssue(t *testing.T) {
	events, err := insight.Parse(insight.SourceAuto, []byte(alertPayload))
	if err != nil {
		t.Fatal(err)
	}
	built, err := insight.Build(events)
	if err != nil || len(built) != 1 {
		t.Fatalf("Build = %+v, %v", built, err)
	}
	payloadPath := writeTemp(t, "alert.json", alertPayload)
	existingPath := writeTemp(t, "existing.json", `[{"number":4,"title":"x","body":"<!-- insight:fingerprint `+built[0].Fingerprint+` -->"}]`)
	var stdout, stderr bytes.Buffer
	err = insightCmd(context.Background(), []string{"--input", "alertmanager=" + payloadPath, "--existing", existingPath, "--repo", "owner/repo"}, strings.NewReader(""), &stdout, &stderr)
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	result := decodeSummary(t, stdout.Bytes())
	if result.Commented != 1 || result.Created != 0 || result.Plans[0].IssueNumber != 4 {
		t.Fatalf("result = %+v", result)
	}
}

func TestRunApplyCreatesIssue(t *testing.T) {
	payloadPath := writeTemp(t, "alert.json", alertPayload)
	requests := 0
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		requests++
		switch {
		case request.Method == http.MethodGet && strings.HasPrefix(request.URL.Path, "/repos/owner/repo/issues"):
			_, _ = io.WriteString(writer, `[]`)
		case request.Method == http.MethodPost && request.URL.Path == "/repos/owner/repo/issues":
			var payload struct {
				Title  string   `json:"title"`
				Body   string   `json:"body"`
				Labels []string `json:"labels"`
			}
			if err := json.NewDecoder(request.Body).Decode(&payload); err != nil {
				t.Errorf("decode create: %v", err)
			}
			if !strings.Contains(payload.Title, "[auto-insight ") || !strings.Contains(payload.Body, "insight:fingerprint") {
				t.Errorf("payload = %+v", payload)
			}
			if len(payload.Labels) == 0 || payload.Labels[0] != "insight:auto" {
				t.Errorf("labels = %v", payload.Labels)
			}
			writer.WriteHeader(http.StatusCreated)
			_, _ = io.WriteString(writer, `{"number":11}`)
		default:
			t.Errorf("unexpected request %s %s", request.Method, request.URL.Path)
			writer.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	t.Setenv("GITHUB_TOKEN", "test-token")
	var stdout, stderr bytes.Buffer
	err := insightCmd(context.Background(), []string{"--apply", "--api-base", server.URL, "--repo", "owner/repo", "--input", "alertmanager=" + payloadPath}, strings.NewReader(""), &stdout, &stderr)
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	result := decodeSummary(t, stdout.Bytes())
	if result.DryRun || result.Created != 1 || result.Items[0].IssueNumber != 11 {
		t.Fatalf("result = %+v", result)
	}
	if requests != 2 {
		t.Fatalf("requests = %d, want list + create", requests)
	}
}

func TestRunApplyCommentsOnExistingIssue(t *testing.T) {
	events, err := insight.Parse(insight.SourceAuto, []byte(alertPayload))
	if err != nil {
		t.Fatal(err)
	}
	built, err := insight.Build(events)
	if err != nil || len(built) != 1 {
		t.Fatalf("Build: %v", err)
	}
	payloadPath := writeTemp(t, "alert.json", alertPayload)
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		switch {
		case request.Method == http.MethodGet && request.URL.Query().Get("labels") == "insight:auto":
			_, _ = io.WriteString(writer, `[{"number":6,"title":"x","body":"<!-- insight:fingerprint `+built[0].Fingerprint+` -->"}]`)
		case request.Method == http.MethodGet && strings.HasSuffix(request.URL.Path, "/comments"):
			_, _ = io.WriteString(writer, `[]`)
		case request.Method == http.MethodPost && strings.HasSuffix(request.URL.Path, "/comments"):
			writer.WriteHeader(http.StatusCreated)
			_, _ = io.WriteString(writer, `{"id":5}`)
		default:
			t.Errorf("unexpected request %s %s", request.Method, request.URL.Path)
			writer.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	t.Setenv("GITHUB_TOKEN", "test-token")
	var stdout, stderr bytes.Buffer
	err = insightCmd(context.Background(), []string{"--apply", "--api-base", server.URL, "--repo", "owner/repo", "--input", "alertmanager=" + payloadPath}, strings.NewReader(""), &stdout, &stderr)
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	result := decodeSummary(t, stdout.Bytes())
	if result.Commented != 1 || result.Created != 0 || result.Items[0].IssueNumber != 6 {
		t.Fatalf("result = %+v", result)
	}
}

func TestRunApplyListFailureFailsClosed(t *testing.T) {
	payloadPath := writeTemp(t, "alert.json", alertPayload)
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		writer.WriteHeader(http.StatusInternalServerError)
		_, _ = io.WriteString(writer, `{"message":"boom"}`)
	}))
	defer server.Close()
	t.Setenv("GITHUB_TOKEN", "test-token")
	var stdout, stderr bytes.Buffer
	err := insightCmd(context.Background(), []string{"--apply", "--api-base", server.URL, "--repo", "owner/repo", "--input", "alertmanager=" + payloadPath}, strings.NewReader(""), &stdout, &stderr)
	if err == nil || !strings.Contains(err.Error(), "refusing to create duplicates") {
		t.Fatalf("error = %v", err)
	}
}

func TestRunApplyWithoutEventsDoesNotNeedToken(t *testing.T) {
	t.Setenv("GITHUB_TOKEN", "")
	var stdout, stderr bytes.Buffer
	err := insightCmd(context.Background(), []string{"--apply", "--repo", "owner/repo"}, strings.NewReader(`{"workflow_run":{"id":1,"name":"ok","conclusion":"success"}}`), &stdout, &stderr)
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	result := decodeSummary(t, stdout.Bytes())
	if result.Events != 0 || result.Created != 0 {
		t.Fatalf("result = %+v", result)
	}
}

func TestRunErrors(t *testing.T) {
	tests := []struct {
		name  string
		args  []string
		stdin string
		want  string
	}{
		{"unexpected args", []string{"extra"}, "", "unexpected positional"},
		{"bad max bytes", []string{"--max-bytes=0"}, "", "must be positive"},
		{"missing file", []string{"--input", "auto=/does/not/exist"}, "", "read /does/not/exist"},
		{"bad input spec", []string{"--input", "nope"}, "", "expected <source>=<path>"},
		{"unknown source", []string{"--input", "pager=-"}, `{}`, "unsupported input source"},
		{"unrecognised payload", nil, `{"foo":"bar"}`, "unrecognised error payload"},
		{"oversized payload", []string{"--max-bytes=3"}, "abcdef", "payload exceeds"},
		{"bad existing", []string{"--existing", "/does/not/exist"}, alertPayload, "read existing issues"},
	}
	for _, test := range tests {
		test := test
		t.Run(test.name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			err := insightCmd(context.Background(), test.args, strings.NewReader(test.stdin), &stdout, &stderr)
			if err == nil || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("error = %v, want %q", err, test.want)
			}
		})
	}
}

func TestRunApplyConfigurationErrors(t *testing.T) {
	payloadPath := writeTemp(t, "alert.json", alertPayload)
	tests := []struct {
		name  string
		args  []string
		token string
		want  string
	}{
		{"missing token", []string{"--apply", "--repo", "owner/repo", "--input", "alertmanager=" + payloadPath}, "", "requires a token"},
		{"bad repo", []string{"--apply", "--repo", "bad", "--input", "alertmanager=" + payloadPath}, "token", "must be owner/name"},
	}
	for _, test := range tests {
		test := test
		t.Run(test.name, func(t *testing.T) {
			t.Setenv("GITHUB_TOKEN", test.token)
			var stdout, stderr bytes.Buffer
			err := insightCmd(context.Background(), test.args, strings.NewReader(""), &stdout, &stderr)
			if err == nil || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("error = %v, want %q", err, test.want)
			}
		})
	}
}

func TestRunHelp(t *testing.T) {
	var stdout, stderr bytes.Buffer
	err := insightCmd(context.Background(), []string{"--help"}, strings.NewReader(""), &stdout, &stderr)
	if err == nil || !strings.Contains(err.Error(), flag.ErrHelp.Error()) {
		t.Fatalf("error = %v", err)
	}
	if !strings.Contains(stderr.String(), "chef-cli insight") {
		t.Fatalf("usage missing: %q", stderr.String())
	}
}

func TestHelpers(t *testing.T) {
	t.Parallel()
	if owner, name, err := splitRepo(" owner/repo "); err != nil || owner != "owner" || name != "repo" {
		t.Fatalf("splitRepo = %q, %q, %v", owner, name, err)
	}
	if _, _, err := splitRepo("owner/repo/extra"); err == nil {
		t.Fatal("extra path segment accepted")
	}
	if got := repoURL("owner/repo"); got != "https://github.com/owner/repo" {
		t.Fatalf("repoURL = %q", got)
	}
	if got := repoURL(" "); got != "" {
		t.Fatalf("empty repoURL = %q", got)
	}
	if got := splitLabels(" a, ,b "); len(got) != 2 || got[0] != "a" || got[1] != "b" {
		t.Fatalf("splitLabels = %v", got)
	}
	if got := splitLabels(""); got != nil {
		t.Fatalf("empty splitLabels = %v", got)
	}
	if _, err := readLimited(strings.NewReader("abcdef"), 5); err == nil {
		t.Fatal("oversized read accepted")
	}
	if data, err := readLimited(strings.NewReader("abc"), 3); err != nil || string(data) != "abc" {
		t.Fatalf("readLimited = %q, %v", data, err)
	}
}
