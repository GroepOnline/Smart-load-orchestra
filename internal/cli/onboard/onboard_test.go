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
	bridgedirect "github.com/GroepOnline/Smart-load-orchestra/internal/bridge/direct"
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

func mockGithubCIAPI(t *testing.T, onPost func(body map[string]any)) APIDoFunc {
	t.Helper()
	return func(_ context.Context, method, rawurl string, body []byte, _ http.Header, _ bool) (*http.Response, error) {
		switch {
		case method == http.MethodGet && strings.HasSuffix(rawurl, StatusPath):
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{"ETag": {`"rev-1"`}},
				Body:       io.NopCloser(strings.NewReader(`{"bootstrapped":true,"config_revision":1,"etag":"\"rev-1\"","dispatch_mode":"shadow","pools":[],"profiles":[],"readiness_hints":[]}`)),
			}, nil
		case method == http.MethodPost && strings.Contains(rawurl, CIRepositoryPath):
			if onPost != nil {
				var req map[string]any
				if err := json.Unmarshal(body, &req); err != nil {
					t.Fatalf("decode ci-repository request: %v", err)
				}
				onPost(req)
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
	cmd := Command(func(string) (string, error) { return "http://127.0.0.1:8080", nil }, mockGithubCIAPI(t, nil))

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
		t.Fatalf("decode bridge-webhook.json: %v", err)
	}
	if rawMap["policy_path"] != "canary-policy.json" {
		t.Fatalf("expected relativized policy_path \"canary-policy.json\", got %v", rawMap["policy_path"])
	}
	if rawMap["webhook_secret_file"] != filepath.Join("..", "secrets", "github.secret") {
		t.Fatalf("expected relativized webhook_secret_file ../secrets/github.secret, got %v", rawMap["webhook_secret_file"])
	}

	loadedCfg, err := bridgedirect.LoadWebhookFileConfig("./onboard-out/bridge-webhook.json")
	if err != nil {
		t.Fatalf("direct.LoadWebhookFileConfig failed: %v", err)
	}
	if _, err := bridgepolicy.LoadCanaryPolicy(loadedCfg.PolicyPath); err != nil {
		t.Fatalf("LoadCanaryPolicy(%s) failed: %v", loadedCfg.PolicyPath, err)
	}
	if filepath.Clean(loadedCfg.WebhookSecretFile) != filepath.Clean("./secrets/github.secret") {
		t.Fatalf("resolved webhook_secret_file = %q, want %q", loadedCfg.WebhookSecretFile, filepath.Clean("./secrets/github.secret"))
	}

	secretBytes, err := bridgecontrol.ReadSecretFile(loadedCfg.WebhookSecretFile)
	if err != nil {
		t.Fatalf("bridgecontrol.ReadSecretFile failed: %v", err)
	}
	info, err := os.Stat(loadedCfg.WebhookSecretFile)
	if err != nil {
		t.Fatalf("stat secret file: %v", err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Fatalf("secret file perm = %#o, want 0600", info.Mode().Perm())
	}
	secretStr := string(secretBytes)
	if strings.Contains(stdout.String(), secretStr) || strings.Contains(stderr.String(), secretStr) || strings.Contains(string(rawCfg), secretStr) {
		t.Fatal("generated webhook secret leaked to stdout, stderr, or bridge-webhook.json")
	}
	outText := stdout.String()
	for _, want := range []string{
		"Generated webhook secret (mode 0600)",
		"CHEF_AUTH_TOKEN",
		"CHEF_AUTH_TOKEN_URL",
		"chef-bridge serve-webhook --config",
	} {
		if !strings.Contains(outText, want) {
			t.Fatalf("stdout missing %q:\n%s", want, outText)
		}
	}
}

func TestOnboardGithubCIGenerateSecretRefusesOverwrite(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	secretPath := filepath.Join(dir, "existing.secret")
	if err := os.WriteFile(secretPath, []byte("keep-me\n"), 0o600); err != nil {
		t.Fatalf("write existing secret: %v", err)
	}
	apiCalled := false
	cmd := Command(func(string) (string, error) { return "http://127.0.0.1:8080", nil }, func(_ context.Context, _, _ string, _ []byte, _ http.Header, _ bool) (*http.Response, error) {
		apiCalled = true
		return nil, nil
	})

	var stdout, stderr bytes.Buffer
	err := cmd(context.Background(), []string{
		"github-ci",
		"--repo", "GroepOnline/app",
		"--labels", "self-hosted",
		"--output-dir", dir,
		"--webhook-secret-file", secretPath,
		"--generate-webhook-secret",
	}, nil, &stdout, &stderr)
	if err == nil || !strings.Contains(err.Error(), "already exists") {
		t.Fatalf("expected already exists error, got %v", err)
	}
	if apiCalled {
		t.Fatal("expected precondition failure before calling control-plane API")
	}
	got, err := os.ReadFile(secretPath)
	if err != nil || string(got) != "keep-me\n" {
		t.Fatalf("existing secret file was modified: %q (err=%v)", string(got), err)
	}
}

func TestOnboardGithubCISecretChecksAndJSONHandoff(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	missingSecret := filepath.Join(dir, "missing.secret")
	emptySecret := filepath.Join(dir, "empty.secret")
	if err := os.WriteFile(emptySecret, []byte("\n"), 0o600); err != nil {
		t.Fatalf("write empty secret: %v", err)
	}
	cmd := Command(func(string) (string, error) { return "http://127.0.0.1:8080", nil }, mockGithubCIAPI(t, nil))

	var stdout, stderr bytes.Buffer
	if err := cmd(context.Background(), []string{
		"github-ci",
		"--repo", "GroepOnline/app",
		"--labels", "self-hosted,linux",
		"--output-dir", filepath.Join(dir, "out1"),
		"--webhook-secret-file", missingSecret,
		"--non-interactive",
	}, nil, &stdout, &stderr); err != nil {
		t.Fatalf("github-ci missing secret: %v", err)
	}
	var payload map[string]any
	if err := json.Unmarshal(stdout.Bytes(), &payload); err != nil {
		t.Fatalf("decode json: %v", err)
	}
	ws, _ := payload["webhook_secret"].(map[string]any)
	if ws["exists"] != false || ws["status"] != "missing" {
		t.Fatalf("unexpected webhook_secret payload: %+v", ws)
	}
	handoff, _ := payload["bridge_handoff"].(map[string]any)
	if cmdStr, _ := handoff["serve_command"].(string); !strings.Contains(cmdStr, "chef-bridge serve-webhook --config") {
		t.Fatalf("unexpected bridge_handoff: %+v", handoff)
	}

	stdout.Reset()
	if err := cmd(context.Background(), []string{
		"github-ci",
		"--repo", "GroepOnline/app",
		"--labels", "self-hosted,linux",
		"--output-dir", filepath.Join(dir, "out2"),
		"--webhook-secret-file", emptySecret,
	}, nil, &stdout, &stderr); err != nil {
		t.Fatalf("github-ci empty secret: %v", err)
	}
	if !strings.Contains(stdout.String(), "Warning:") || !strings.Contains(stdout.String(), "is empty") {
		t.Fatalf("expected empty secret warning, got:\n%s", stdout.String())
	}

	// Post-write validation fails on invalid bridge ingress path.
	stdout.Reset()
	err := cmd(context.Background(), []string{
		"github-ci",
		"--repo", "GroepOnline/app",
		"--labels", "self-hosted,linux",
		"--output-dir", filepath.Join(dir, "out3"),
		"--path", "/healthz",
	}, nil, &stdout, &stderr)
	if err == nil || !strings.Contains(err.Error(), "validate generated bridge config") {
		t.Fatalf("expected post-write validation failure, got %v", err)
	}
}

func TestOnboardStatusReadOnly(t *testing.T) {
	t.Parallel()
	var methods []string
	apiDo := func(_ context.Context, method, rawurl string, _ []byte, _ http.Header, _ bool) (*http.Response, error) {
		methods = append(methods, method+" "+rawurl)
		if method != http.MethodGet || !strings.HasSuffix(rawurl, StatusPath) {
			t.Fatalf("unexpected request: %s %s", method, rawurl)
		}
		payload := `{"bootstrapped":true,"config_revision":3,"etag":"\"rev-3\"","dispatch_mode":"canary","default_pool_id":"polp_01KE5Q86002G7PT7N53C4F5A0S","default_profile_id":"prf_01KE5Q8600YP1F1M7WM20HANKA","pools":[{"id":"polp_01KE5Q86002G7PT7N53C4F5A0S","name":"oci_arc_generic"}],"profiles":[{"id":"prf_01KE5Q8600YP1F1M7WM20HANKA","timeout_sec":3600,"cache_policy":"none"}],"source_count":2,"system_count":3,"online_system_count":2,"rule_count":4,"readiness_hints":["1 system offline"]}`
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
	text := stdout.String()
	for _, want := range []string{"Bootstrapped: true", `"rev-3"`, "dispatch_mode=canary", "polp_01KE5Q86002G7PT7N53C4F5A0S", "2/3 online", "Hint: 1 system offline"} {
		if !strings.Contains(text, want) {
			t.Fatalf("status output missing %q:\n%s", want, text)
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
	if !st.Bootstrapped || st.ConfigRevision != 3 || st.OnlineSystemCount != 2 || len(st.ReadinessHints) != 1 {
		t.Fatalf("unexpected status json: %+v", st)
	}
	if len(methods) != 2 {
		t.Fatalf("expected 2 GET requests, got %v", methods)
	}
	if err := cmd(context.Background(), []string{"status", "--help"}, nil, &stdout, &stderr); err != nil {
		t.Fatalf("status --help failed: %v", err)
	}
	if err := cmd(context.Background(), []string{"status", "extra"}, nil, &stdout, &stderr); err == nil {
		t.Fatal("expected error for positional args on onboard status")
	}
}

func TestOnboardInteractivePromptsAndNonInteractiveFailFast(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	secretPath := filepath.Join(dir, "prompted.secret")
	if err := os.WriteFile(secretPath, []byte("secret-value\n"), 0o600); err != nil {
		t.Fatalf("write secret: %v", err)
	}

	var gotReq map[string]any
	cmd := Command(func(string) (string, error) { return "http://127.0.0.1:8080", nil }, mockGithubCIAPI(t, func(req map[string]any) {
		gotReq = req
	}))

	var stdout, stderr bytes.Buffer
	in := strings.NewReader("GroepOnline/app\nself-hosted,linux\n" + secretPath + "\n")
	if err := cmd(context.Background(), []string{"github-ci", "--output-dir", dir}, in, &stdout, &stderr); err != nil {
		t.Fatalf("interactive github-ci failed: %v (stderr=%s)", err, stderr.String())
	}
	if gotReq["repository"] != "GroepOnline/app" {
		t.Fatalf("expected prompted repository, got %+v", gotReq)
	}
	if gotReq["webhook_secret_uri"] != "file://"+secretPath {
		t.Fatalf("expected prompted webhook_secret_uri, got %+v", gotReq)
	}
	if !strings.Contains(stderr.String(), "GitHub repository (owner/repo):") {
		t.Fatalf("expected prompt on stderr, got %q", stderr.String())
	}

	// --non-interactive must fail fast even when stdin has data.
	stdout.Reset()
	stderr.Reset()
	err := cmd(context.Background(), []string{"github-ci", "--non-interactive"}, strings.NewReader("GroepOnline/app\nself-hosted\n"), &stdout, &stderr)
	if err == nil || !strings.Contains(err.Error(), "--repo") {
		t.Fatalf("expected --repo error under --non-interactive, got %v", err)
	}

	// Non-TTY regular *os.File stdin must also fail fast.
	f, err := os.CreateTemp(dir, "stdin-*")
	if err != nil {
		t.Fatalf("create temp stdin: %v", err)
	}
	defer func() { _ = f.Close() }()
	err = cmd(context.Background(), []string{"github-ci"}, f, &stdout, &stderr)
	if err == nil || !strings.Contains(err.Error(), "--repo") {
		t.Fatalf("expected --repo error on non-TTY file stdin, got %v", err)
	}
}

func TestOnboardFirstJobInteractiveFallbackPrompts(t *testing.T) {
	t.Parallel()
	var seenJob map[string]any
	apiDo := func(_ context.Context, method, rawurl string, body []byte, _ http.Header, _ bool) (*http.Response, error) {
		switch {
		case method == http.MethodGet && strings.HasSuffix(rawurl, StatusPath):
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{"ETag": {`"rev-1"`}},
				Body:       io.NopCloser(strings.NewReader(`{"bootstrapped":false,"config_revision":1,"etag":"\"rev-1\"","pools":[{"id":"polp_01KE5Q86002G7PT7N53C4F5A0S","name":"p1"}],"profiles":[{"id":"prf_01KE5Q8600YP1F1M7WM20HANKA","timeout_sec":60,"cache_policy":"none"}],"readiness_hints":[]}`)),
			}, nil
		case method == http.MethodPost && strings.Contains(rawurl, JobsPath):
			if err := json.Unmarshal(body, &seenJob); err != nil {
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
	// Pressing Enter twice accepts the first pool and profile from status.
	if err := cmd(context.Background(), []string{"first-job", "--dry-run"}, strings.NewReader("\n\n"), &stdout, &stderr); err != nil {
		t.Fatalf("interactive first-job failed: %v", err)
	}
	if seenJob["pool_id"] != "polp_01KE5Q86002G7PT7N53C4F5A0S" || seenJob["profile_id"] != "prf_01KE5Q8600YP1F1M7WM20HANKA" {
		t.Fatalf("unexpected prompted job payload: %+v", seenJob)
	}

	// --non-interactive must still fail fast when defaults are missing.
	if err := cmd(context.Background(), []string{"first-job", "--non-interactive"}, strings.NewReader("\n\n"), &stdout, &stderr); err == nil {
		t.Fatal("expected error in --non-interactive when defaults are missing")
	}
}
