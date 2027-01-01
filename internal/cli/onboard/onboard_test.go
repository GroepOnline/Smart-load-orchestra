package onboard

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"path/filepath"
	"strings"
	"testing"

	bridgepolicy "github.com/GroepOnline/Smart-load-orchestra/internal/bridge/policy"
)

func TestOnboardFirstJobDryRunAndNonInteractive(t *testing.T) {
	t.Parallel()
	var seenMethods []string
	var seenJobBody map[string]any
	apiDo := func(_ context.Context, method, rawurl string, body []byte, headers http.Header, dryRun bool) (*http.Response, error) {
		seenMethods = append(seenMethods, method+" "+rawurl)
		switch {
		case method == http.MethodGet && strings.HasSuffix(rawurl, StatusPath):
			payload := `{"bootstrapped":true,"config_revision":1,"etag":"\"rev-1\"","dispatch_mode":"shadow","default_pool_id":"polp_01KE5Q86002G7PT7N53C4F5A0S","default_profile_id":"prf_01KE5Q8600YP1F1M7WM20HANKA","pools":[{"id":"polp_01KE5Q86002G7PT7N53C4F5A0S","name":"oci_arc_generic"}],"profiles":[{"id":"prf_01KE5Q8600YP1F1M7WM20HANKA","timeout_sec":3600,"cache_policy":"none"}],"source_count":0,"system_count":1,"online_system_count":1,"rule_count":1,"readiness_hints":["Cluster dispatch_mode is shadow"]}`
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{"ETag": {`"rev-1"`}},
				Body:       io.NopCloser(strings.NewReader(payload)),
			}, nil
		case method == http.MethodPost && strings.Contains(rawurl, JobsPath):
			if !dryRun || !strings.Contains(rawurl, "dry_run=true") {
				t.Fatalf("expected dry_run=true on %s", rawurl)
			}
			if headers.Get("Idempotency-Key") == "" {
				t.Fatal("expected Idempotency-Key header")
			}
			if err := json.Unmarshal(body, &seenJobBody); err != nil {
				t.Fatalf("decode job body: %v", err)
			}
			return &http.Response{
				StatusCode: http.StatusAccepted,
				Header:     http.Header{},
				Body:       io.NopCloser(strings.NewReader(`{"id":"job_01KE5Q86002G7PT7N53C4F5A0S","state":"queued"}`)),
			}, nil
		default:
			t.Fatalf("unexpected request: %s %s", method, rawurl)
			return nil, nil
		}
	}
	cmd := Command(func(string) (string, error) { return "http://127.0.0.1:8080", nil }, apiDo)

	var stdout, stderr bytes.Buffer
	if err := cmd(context.Background(), []string{"first-job", "--dry-run", "--non-interactive"}, nil, &stdout, &stderr); err != nil {
		t.Fatalf("first-job --dry-run --non-interactive: %v (stderr=%s)", err, stderr.String())
	}
	if len(seenMethods) != 2 {
		t.Fatalf("expected 2 requests, got %v", seenMethods)
	}
	if seenJobBody["pool_id"] != "polp_01KE5Q86002G7PT7N53C4F5A0S" || seenJobBody["profile_id"] != "prf_01KE5Q8600YP1F1M7WM20HANKA" {
		t.Fatalf("unexpected job payload: %+v", seenJobBody)
	}
	if src, _ := seenJobBody["source_id"].(string); !strings.HasPrefix(src, "src_") {
		t.Fatalf("expected generated src_ id, got %q", src)
	}
	var out map[string]any
	if err := json.Unmarshal(stdout.Bytes(), &out); err != nil {
		t.Fatalf("decode non-interactive output: %v", err)
	}
	if out["job_id"] != "job_01KE5Q86002G7PT7N53C4F5A0S" || out["dry_run"] != true {
		t.Fatalf("unexpected json output: %+v", out)
	}

	// Interactive text output works too.
	stdout.Reset()
	if err := cmd(context.Background(), []string{"first-job", "--dry-run"}, nil, &stdout, &stderr); err != nil {
		t.Fatalf("first-job --dry-run: %v", err)
	}
	if !strings.Contains(stdout.String(), "job_01KE5Q86002G7PT7N53C4F5A0S") {
		t.Fatalf("expected job ID in output, got %q", stdout.String())
	}
}

func TestOnboardGithubCIWritesValidClassCFiles(t *testing.T) {
	t.Parallel()
	outDir := t.TempDir()
	var gotIfMatch, gotIdem string
	apiDo := func(_ context.Context, method, rawurl string, _ []byte, headers http.Header, _ bool) (*http.Response, error) {
		switch {
		case method == http.MethodGet && strings.HasSuffix(rawurl, StatusPath):
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{"ETag": {`"rev-1"`}},
				Body:       io.NopCloser(strings.NewReader(`{"bootstrapped":true,"config_revision":1,"etag":"\"rev-1\"","dispatch_mode":"shadow","pools":[],"profiles":[],"readiness_hints":[]}`)),
			}, nil
		case method == http.MethodPost && strings.HasSuffix(rawurl, CIRepositoryPath):
			gotIfMatch = headers.Get("If-Match")
			gotIdem = headers.Get("Idempotency-Key")
			resp := `{"repository":"GroepOnline/app","tenant_id":"GroepOnline","labels":["self-hosted","linux"],"source_id":"src_01KE5Q86002G7PT7N53C4F5A0S","secret_ref_id":"sec_01KE5Q86002G7PT7N53C4F5A0S","rule_id":"rul_01KE5Q86002G7PT7N53C4F5A0S","pool_id":"polp_01KE5Q86002G7PT7N53C4F5A0S","pool_name":"oci_arc_generic","profile_id":"prf_01KE5Q8600YP1F1M7WM20HANKA","trust_tier":"standard","dispatch_mode":"shadow","canary_percent":0,"config_revision":2,"etag":"\"rev-2\"","dry_run":false}`
			return &http.Response{
				StatusCode: http.StatusCreated,
				Header:     http.Header{"ETag": {`"rev-2"`}},
				Body:       io.NopCloser(strings.NewReader(resp)),
			}, nil
		default:
			t.Fatalf("unexpected request: %s %s", method, rawurl)
			return nil, nil
		}
	}
	cmd := Command(func(string) (string, error) { return "http://127.0.0.1:8080", nil }, apiDo)

	var stdout, stderr bytes.Buffer
	err := cmd(context.Background(), []string{
		"github-ci",
		"--repo", "GroepOnline/app",
		"--labels", "self-hosted,linux",
		"--output-dir", outDir,
		"--non-interactive",
	}, nil, &stdout, &stderr)
	if err != nil {
		t.Fatalf("github-ci: %v (stderr=%s)", err, stderr.String())
	}
	if gotIfMatch != `"rev-1"` || gotIdem == "" {
		t.Fatalf("expected If-Match=\"rev-1\" and Idempotency-Key, got %q / %q", gotIfMatch, gotIdem)
	}
	policyPath := filepath.Join(outDir, "canary-policy.json")
	pol, err := bridgepolicy.LoadCanaryPolicy(policyPath)
	if err != nil {
		t.Fatalf("emitted canary-policy.json failed bridge validation: %v", err)
	}
	if len(pol.Selectors) != 1 || pol.Selectors[0].Admission == nil || pol.Selectors[0].Admission.SourceID != "src_01KE5Q86002G7PT7N53C4F5A0S" {
		t.Fatalf("unexpected canary policy: %+v", pol)
	}
	var out map[string]any
	if err := json.Unmarshal(stdout.Bytes(), &out); err != nil {
		t.Fatalf("decode non-interactive json: %v", err)
	}
	if out["files_written"] != true {
		t.Fatalf("expected files_written=true, got %+v", out)
	}
}

func TestOnboardUsageAndErrors(t *testing.T) {
	t.Parallel()
	cmd := Command(func(string) (string, error) { return "http://127.0.0.1:8080", nil }, nil)
	var stdout, stderr bytes.Buffer
	if err := cmd(context.Background(), []string{"--help"}, nil, &stdout, &stderr); err != nil {
		t.Fatalf("--help: %v", err)
	}
	if !strings.Contains(stdout.String(), "first-job") || !strings.Contains(stdout.String(), "github-ci") {
		t.Fatalf("usage missing subcommands: %s", stdout.String())
	}
	if err := cmd(context.Background(), nil, nil, &stdout, &stderr); err == nil {
		t.Fatal("expected error for missing subcommand")
	}
	if err := cmd(context.Background(), []string{"bogus"}, nil, &stdout, &stderr); err == nil {
		t.Fatal("expected error for unknown subcommand")
	}
	if err := cmd(context.Background(), []string{"github-ci"}, nil, &stdout, &stderr); err == nil {
		t.Fatal("expected error for missing --repo")
	}
	if err := cmd(context.Background(), []string{"github-ci", "--repo", "org/app"}, nil, &stdout, &stderr); err == nil {
		t.Fatal("expected error for missing --labels")
	}
	if err := cmd(context.Background(), []string{"first-job", "extra"}, nil, &stdout, &stderr); err == nil {
		t.Fatal("expected error for unexpected positional args")
	}
	if err := cmd(context.Background(), []string{"first-job", "--help"}, nil, &stdout, &stderr); err != nil {
		t.Fatalf("first-job --help: %v", err)
	}
	if err := cmd(context.Background(), []string{"github-ci", "--help"}, nil, &stdout, &stderr); err != nil {
		t.Fatalf("github-ci --help: %v", err)
	}
}

func TestOnboardGithubCIDryRunAndInteractive(t *testing.T) {
	t.Parallel()
	outDir := t.TempDir()
	apiDo := func(_ context.Context, method, rawurl string, _ []byte, _ http.Header, dryRun bool) (*http.Response, error) {
		if method == http.MethodPost && strings.Contains(rawurl, CIRepositoryPath) {
			if !dryRun || !strings.Contains(rawurl, "dry_run=true") {
				t.Fatalf("expected dry_run=true on %s", rawurl)
			}
			resp := `{"repository":"GroepOnline/app","tenant_id":"GroepOnline","labels":["self-hosted"],"source_id":"src_01KE5Q86002G7PT7N53C4F5A0S","secret_ref_id":"sec_01KE5Q86002G7PT7N53C4F5A0S","rule_id":"rul_01KE5Q86002G7PT7N53C4F5A0S","pool_id":"polp_01KE5Q86002G7PT7N53C4F5A0S","pool_name":"oci_arc_generic","profile_id":"prf_01KE5Q8600YP1F1M7WM20HANKA","trust_tier":"standard","dispatch_mode":"canary","canary_percent":25,"config_revision":2,"etag":"\"rev-2\"","dry_run":true}`
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{"ETag": {`"rev-2"`}},
				Body:       io.NopCloser(strings.NewReader(resp)),
			}, nil
		}
		return &http.Response{
			StatusCode: http.StatusInternalServerError,
			Header:     http.Header{},
			Body:       io.NopCloser(strings.NewReader(`{"error":"boom"}`)),
		}, nil
	}
	cmd := Command(func(string) (string, error) { return "http://127.0.0.1:8080", nil }, apiDo)

	var stdout, stderr bytes.Buffer
	err := cmd(context.Background(), []string{
		"github-ci",
		"--repo", "GroepOnline/app",
		"--labels", "self-hosted",
		"--pool", "oci_arc_generic",
		"--profile", "prf_01KE5Q8600YP1F1M7WM20HANKA",
		"--tenant-id", "GroepOnline",
		"--trust-tier", "standard",
		"--webhook-secret-file", "/etc/chef-bridge/webhook.secret",
		"--dispatch-mode", "canary",
		"--canary-percent", "25",
		"--if-match", `"rev-1"`,
		"--idempotency-key", "fixed-key",
		"--output-dir", outDir,
		"--dry-run",
	}, nil, &stdout, &stderr)
	if err != nil {
		t.Fatalf("github-ci --dry-run: %v", err)
	}
	if !strings.Contains(stdout.String(), "Dry-run only; no files written") {
		t.Fatalf("expected dry-run message, got %q", stdout.String())
	}

	// Unbootstrapped cluster error path on first-job.
	unbootCmd := Command(func(string) (string, error) { return "http://127.0.0.1:8080", nil }, func(_ context.Context, _, _ string, _ []byte, _ http.Header, _ bool) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{"ETag": {`"rev-0"`}},
			Body:       io.NopCloser(strings.NewReader(`{"bootstrapped":false,"config_revision":0,"etag":"\"rev-0\"","pools":[],"profiles":[],"readiness_hints":[]}`)),
		}, nil
	})
	if err := unbootCmd(context.Background(), []string{"first-job"}, nil, &stdout, &stderr); err == nil {
		t.Fatal("expected error when cluster is not bootstrapped")
	}
}
