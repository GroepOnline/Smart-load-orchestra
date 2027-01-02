package onboard

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	bridgecontrol "github.com/GroepOnline/Smart-load-orchestra/internal/bridge/control"
	"github.com/GroepOnline/Smart-load-orchestra/internal/bridge/direct"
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
	if !strings.Contains(stdout.String(), "status") || !strings.Contains(stdout.String(), "first-job") || !strings.Contains(stdout.String(), "github-ci") {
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

func fakeGithubCIAPI(t *testing.T, postCount *int) APIDoFunc {
	t.Helper()
	return func(_ context.Context, method, rawurl string, _ []byte, _ http.Header, _ bool) (*http.Response, error) {
		switch {
		case method == http.MethodGet && strings.HasSuffix(rawurl, StatusPath):
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{"ETag": {`"rev-1"`}},
				Body:       io.NopCloser(strings.NewReader(`{"bootstrapped":true,"config_revision":1,"etag":"\"rev-1\"","dispatch_mode":"shadow","pools":[],"profiles":[],"readiness_hints":[]}`)),
			}, nil
		case method == http.MethodPost && strings.HasSuffix(rawurl, CIRepositoryPath):
			if postCount != nil {
				*postCount++
			}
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
}

func TestOnboardGithubCIRelativeOutputDirRoundTrip(t *testing.T) {
	t.Chdir(t.TempDir())
	cmd := Command(func(string) (string, error) { return "http://127.0.0.1:8080", nil }, fakeGithubCIAPI(t, nil))

	var stdout, stderr bytes.Buffer
	err := cmd(context.Background(), []string{
		"github-ci",
		"--repo", "GroepOnline/app",
		"--labels", "self-hosted,linux",
		"--output-dir", "./onboard-out",
		"--webhook-secret-file", "./secrets/github.secret",
		"--generate-webhook-secret",
	}, nil, &stdout, &stderr)
	if err != nil {
		t.Fatalf("github-ci relative output-dir failed: %v (stderr=%s)", err, stderr.String())
	}

	rawCfg, err := os.ReadFile("./onboard-out/bridge-webhook.json")
	if err != nil {
		t.Fatalf("read bridge-webhook.json: %v", err)
	}
	var rawMap map[string]any
	if err := json.Unmarshal(rawCfg, &rawMap); err != nil {
		t.Fatalf("decode raw bridge-webhook.json: %v", err)
	}
	if rawMap["policy_path"] != "canary-policy.json" {
		t.Fatalf("expected policy_path=canary-policy.json, got %v", rawMap["policy_path"])
	}

	loaded, err := direct.LoadWebhookFileConfig("./onboard-out/bridge-webhook.json")
	if err != nil {
		t.Fatalf("direct.LoadWebhookFileConfig failed: %v", err)
	}
	if _, err := bridgepolicy.LoadCanaryPolicy(loaded.PolicyPath); err != nil {
		t.Fatalf("LoadCanaryPolicy(%q) failed: %v", loaded.PolicyPath, err)
	}

	wantSecretAbs, err := filepath.Abs("./secrets/github.secret")
	if err != nil {
		t.Fatalf("abs secret path: %v", err)
	}
	gotSecretAbs, err := filepath.Abs(loaded.WebhookSecretFile)
	if err != nil {
		t.Fatalf("abs loaded secret path: %v", err)
	}
	if gotSecretAbs != wantSecretAbs {
		t.Fatalf("resolved webhook_secret_file=%q, want %q", gotSecretAbs, wantSecretAbs)
	}

	secretBytes, err := bridgecontrol.ReadSecretFile(loaded.WebhookSecretFile)
	if err != nil {
		t.Fatalf("ReadSecretFile failed: %v", err)
	}
	info, err := os.Stat(loaded.WebhookSecretFile)
	if err != nil {
		t.Fatalf("stat generated secret: %v", err)
	}
	if perm := info.Mode().Perm(); perm != 0o600 {
		t.Fatalf("generated secret mode=%o, want 0600", perm)
	}
	secretStr := string(secretBytes)
	if strings.Contains(stdout.String(), secretStr) || strings.Contains(stderr.String(), secretStr) || strings.Contains(string(rawCfg), secretStr) {
		t.Fatal("generated webhook secret leaked into output or config")
	}
	out := stdout.String()
	for _, want := range []string{"CHEF_AUTH_TOKEN", "CHEF_AUTH_TOKEN_URL", "chef-bridge serve-webhook --config", "Generated webhook secret (0600)"} {
		if !strings.Contains(out, want) {
			t.Fatalf("human output missing %q:\n%s", want, out)
		}
	}
}

func TestOnboardGithubCISecretChecksAndOverwriteRefusal(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	existingSecret := filepath.Join(dir, "existing.secret")
	if err := os.WriteFile(existingSecret, []byte("original-secret\n"), 0o600); err != nil {
		t.Fatalf("seed existing secret: %v", err)
	}

	postCalls := 0
	cmd := Command(func(string) (string, error) { return "http://127.0.0.1:8080", nil }, fakeGithubCIAPI(t, &postCalls))

	var stdout, stderr bytes.Buffer
	err := cmd(context.Background(), []string{
		"github-ci",
		"--repo", "GroepOnline/app",
		"--labels", "self-hosted",
		"--output-dir", filepath.Join(dir, "out1"),
		"--webhook-secret-file", existingSecret,
		"--generate-webhook-secret",
	}, nil, &stdout, &stderr)
	if err == nil || !strings.Contains(err.Error(), "refusing to overwrite") {
		t.Fatalf("expected overwrite refusal error, got %v", err)
	}
	if postCalls != 0 {
		t.Fatalf("expected 0 control-plane POST calls on overwrite refusal, got %d", postCalls)
	}
	stillOriginal, err := os.ReadFile(existingSecret)
	if err != nil || string(stillOriginal) != "original-secret\n" {
		t.Fatalf("existing secret file was modified: %q (%v)", string(stillOriginal), err)
	}

	// Empty secret file triggers warning and ready_to_start=false in JSON output.
	emptySecret := filepath.Join(dir, "empty.secret")
	if err := os.WriteFile(emptySecret, []byte("\n"), 0o600); err != nil {
		t.Fatalf("seed empty secret: %v", err)
	}
	stdout.Reset()
	err = cmd(context.Background(), []string{
		"github-ci",
		"--repo", "GroepOnline/app",
		"--labels", "self-hosted",
		"--output-dir", filepath.Join(dir, "out2"),
		"--webhook-secret-file", emptySecret,
		"--non-interactive",
	}, nil, &stdout, &stderr)
	if err != nil {
		t.Fatalf("github-ci with empty secret failed: %v", err)
	}
	var payload map[string]any
	if err := json.Unmarshal(stdout.Bytes(), &payload); err != nil {
		t.Fatalf("decode json: %v", err)
	}
	ws, _ := payload["webhook_secret"].(map[string]any)
	handoff, _ := payload["bridge_handoff"].(map[string]any)
	if ws["exists"] != true || ws["non_empty"] != false || handoff["ready_to_start"] != false {
		t.Fatalf("unexpected secret/handoff json: ws=%+v handoff=%+v", ws, handoff)
	}

	// Invalid ingress path fails round-trip validation immediately.
	err = cmd(context.Background(), []string{
		"github-ci",
		"--repo", "GroepOnline/app",
		"--labels", "self-hosted",
		"--output-dir", filepath.Join(dir, "out3"),
		"--path", "/healthz",
		"--webhook-secret-file", existingSecret,
	}, nil, &stdout, &stderr)
	if err == nil || !strings.Contains(err.Error(), "validate bridge config") {
		t.Fatalf("expected post-write validation error for /healthz path, got %v", err)
	}
}

func TestOnboardStatusReadOnlyAndFormats(t *testing.T) {
	t.Parallel()
	var seen []string
	apiDo := func(_ context.Context, method, rawurl string, _ []byte, _ http.Header, _ bool) (*http.Response, error) {
		seen = append(seen, method+" "+rawurl)
		if method != http.MethodGet || !strings.HasSuffix(rawurl, StatusPath) {
			t.Fatalf("unexpected request: %s %s", method, rawurl)
		}
		payload := `{"bootstrapped":true,"config_revision":3,"etag":"\"rev-3\"","dispatch_mode":"canary","default_pool_id":"polp_01KE5Q86002G7PT7N53C4F5A0S","default_profile_id":"prf_01KE5Q8600YP1F1M7WM20HANKA","pools":[{"id":"polp_01KE5Q86002G7PT7N53C4F5A0S","name":"oci_arc_generic"}],"profiles":[{"id":"prf_01KE5Q8600YP1F1M7WM20HANKA","timeout_sec":3600,"cache_policy":"none"}],"source_count":2,"system_count":3,"online_system_count":2,"rule_count":1,"readiness_hints":["Cluster dispatch_mode is canary","1 system offline"]}`
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{"ETag": {`"rev-3"`}},
			Body:       io.NopCloser(strings.NewReader(payload)),
		}, nil
	}
	cmd := Command(func(string) (string, error) { return "http://127.0.0.1:8080", nil }, apiDo)

	var stdout, stderr bytes.Buffer
	if err := cmd(context.Background(), []string{"status"}, nil, &stdout, &stderr); err != nil {
		t.Fatalf("onboard status failed: %v", err)
	}
	human := stdout.String()
	for _, want := range []string{"Bootstrapped: true", `"rev-3"`, "dispatch_mode=canary", "online=2", "oci_arc_generic", "Hint: Cluster dispatch_mode is canary"} {
		if !strings.Contains(human, want) {
			t.Fatalf("status output missing %q:\n%s", want, human)
		}
	}

	stdout.Reset()
	if err := cmd(context.Background(), []string{"status", "--non-interactive"}, nil, &stdout, &stderr); err != nil {
		t.Fatalf("onboard status --non-interactive failed: %v", err)
	}
	var st Status
	if err := json.Unmarshal(stdout.Bytes(), &st); err != nil {
		t.Fatalf("decode status json: %v", err)
	}
	if !st.Bootstrapped || st.ConfigRevision != 3 || len(st.ReadinessHints) != 2 {
		t.Fatalf("unexpected status json: %+v", st)
	}
	if len(seen) != 2 {
		t.Fatalf("expected exactly 2 read-only GET calls, got %v", seen)
	}
	if err := cmd(context.Background(), []string{"status", "--help"}, nil, &stdout, &stderr); err != nil {
		t.Fatalf("status --help: %v", err)
	}
	if err := cmd(context.Background(), []string{"status", "extra"}, nil, &stdout, &stderr); err == nil {
		t.Fatal("expected error for unexpected positional args on status")
	}
}

func TestOnboardInteractivePromptsAndNonInteractiveStrictness(t *testing.T) {
	t.Parallel()
	outDir := t.TempDir()
	secretPath := filepath.Join(outDir, "prompted.secret")
	if err := os.WriteFile(secretPath, []byte("hmac-secret\n"), 0o600); err != nil {
		t.Fatalf("seed secret: %v", err)
	}
	var postedRepo string
	var postedLabels []string
	apiDo := func(_ context.Context, method, rawurl string, body []byte, _ http.Header, _ bool) (*http.Response, error) {
		switch {
		case method == http.MethodGet && strings.HasSuffix(rawurl, StatusPath):
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{"ETag": {`"rev-1"`}},
				Body:       io.NopCloser(strings.NewReader(`{"bootstrapped":false,"config_revision":1,"etag":"\"rev-1\"","dispatch_mode":"shadow","pools":[],"profiles":[],"readiness_hints":[]}`)),
			}, nil
		case method == http.MethodPost && strings.HasSuffix(rawurl, CIRepositoryPath):
			var req struct {
				Repository string   `json:"repository"`
				Labels     []string `json:"labels"`
			}
			_ = json.Unmarshal(body, &req)
			postedRepo = req.Repository
			postedLabels = req.Labels
			resp := `{"repository":"GroepOnline/wizard","tenant_id":"GroepOnline","labels":["self-hosted","arm64"],"source_id":"src_01KE5Q86002G7PT7N53C4F5A0S","secret_ref_id":"sec_01KE5Q86002G7PT7N53C4F5A0S","rule_id":"rul_01KE5Q86002G7PT7N53C4F5A0S","pool_id":"polp_01KE5Q86002G7PT7N53C4F5A0S","pool_name":"oci_arc_generic","profile_id":"prf_01KE5Q8600YP1F1M7WM20HANKA","trust_tier":"standard","dispatch_mode":"shadow","canary_percent":0,"config_revision":2,"etag":"\"rev-2\"","dry_run":false}`
			return &http.Response{
				StatusCode: http.StatusCreated,
				Header:     http.Header{"ETag": {`"rev-2"`}},
				Body:       io.NopCloser(strings.NewReader(resp)),
			}, nil
		case method == http.MethodPost && strings.Contains(rawurl, JobsPath):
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

	// Interactive github-ci reads missing repo, labels, and secret file from stdin.
	var stdout, stderr bytes.Buffer
	stdin := strings.NewReader("GroepOnline/wizard\nself-hosted,arm64\n" + secretPath + "\n")
	if err := cmd(context.Background(), []string{"github-ci", "--output-dir", outDir}, stdin, &stdout, &stderr); err != nil {
		t.Fatalf("interactive github-ci failed: %v (stderr=%s)", err, stderr.String())
	}
	if postedRepo != "GroepOnline/wizard" || len(postedLabels) != 2 || postedLabels[1] != "arm64" {
		t.Fatalf("unexpected prompted inputs: repo=%q labels=%v", postedRepo, postedLabels)
	}
	if !strings.Contains(stdout.String(), "present, non-empty") {
		t.Fatalf("expected present secret summary, got:\n%s", stdout.String())
	}

	// Non-interactive github-ci fails fast even when stdin has input.
	stdinNonInteractive := strings.NewReader("GroepOnline/wizard\nself-hosted\n")
	if err := cmd(context.Background(), []string{"github-ci", "--non-interactive", "--output-dir", outDir}, stdinNonInteractive, &stdout, &stderr); err == nil {
		t.Fatal("expected --non-interactive github-ci to fail without --repo")
	}

	// Interactive first-job prompts for missing pool/profile when defaults are absent.
	stdout.Reset()
	firstJobIn := strings.NewReader("polp_01KE5Q86002G7PT7N53C4F5A0S\nprf_01KE5Q8600YP1F1M7WM20HANKA\n")
	if err := cmd(context.Background(), []string{"first-job", "--dry-run"}, firstJobIn, &stdout, &stderr); err != nil {
		t.Fatalf("interactive first-job failed: %v (stderr=%s)", err, stderr.String())
	}
	if !strings.Contains(stdout.String(), "job_01KE5Q86002G7PT7N53C4F5A0S") {
		t.Fatalf("expected job id in output, got:\n%s", stdout.String())
	}
}
