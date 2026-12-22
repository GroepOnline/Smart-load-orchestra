package learnlog

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"unicode/utf8"
)

func setupLearnEnv(t *testing.T) (string, string) {
	t.Helper()
	tmp := t.TempDir()
	repo := filepath.Join(tmp, "my-repo")
	runtimeDir := filepath.Join(tmp, "runtime")
	_ = os.MkdirAll(filepath.Join(repo, ".agents", "learn"), 0o755)
	_ = os.MkdirAll(runtimeDir, 0o755)
	t.Setenv("CHEF_LEARN_REPO_ROOT", repo)
	t.Setenv("CHEF_LEARN_RUNTIME_ROOT", runtimeDir)
	t.Setenv("CHEF_LEARN_ORG_ROOT", "")
	t.Setenv("CHEF_LEARN_ORG_TRACKED", "")
	t.Setenv("CHEF_LEARN_WEBHOOK_URL", "")
	t.Setenv("CHEF_HOOK_WEBHOOK_URL", "")
	t.Setenv("CHEF_LEARN_WEBHOOK_TOKEN", "")
	t.Setenv("CHEF_LEARN_WEBHOOK_HMAC_KEY", "")
	return repo, runtimeDir
}

func TestSecretScanningAndSHA256Exemption(t *testing.T) {
	t.Parallel()
	sha256Hex := strings.Repeat("a1b2c3d4", 8)  // 64 hex chars
	sha512Hex := strings.Repeat("a1b2c3d4", 16) // 128 hex chars
	for _, allowed := range []string{
		"commit " + sha256Hex,
		"sha256:" + sha256Hex,
		"sha512:" + sha512Hex,
		"digest=" + sha512Hex,
		"packages/frontend/src/components/dashboard",
		"see https://example.invalid/packages/frontend/src/components/dashboard/overview",
	} {
		if f := ScanSecrets(allowed); len(f) != 0 {
			t.Fatalf("expected %q to be allowed, got %v", allowed, f)
		}
	}
	for _, sample := range []string{
		"tskey-auth-123456",
		"ghp_" + strings.Repeat("a", 24),
		"cgat_" + strings.Repeat("b", 20),
		"sk-" + strings.Repeat("c", 20),
		"AKIA" + "IOSFODNN7EXAMPLE",
		"postgres://user:pass@db.internal/app",
		strings.Repeat("Q", 45),
		sha256Hex,
		"signing_key=" + sha256Hex,
		"https://example.invalid/callback?key=" + strings.Repeat("Z", 50),
		"https://example.invalid/callback?key=" + sha256Hex,
	} {
		if f := ScanSecrets(sample); len(f) == 0 {
			t.Errorf("expected secret detection for %q", sample)
		}
	}
}

func TestInitPathsAddChangeAddLearningPruneAndLint(t *testing.T) {
	repo, _ := setupLearnEnv(t)
	var stdout, stderr bytes.Buffer

	if rc := RunInit("all", &stdout, &stderr); rc != 0 {
		t.Fatalf("RunInit rc=%d stderr=%s", rc, stderr.String())
	}
	stdout.Reset()
	if rc := RunPaths(true, &stdout, &stderr); rc != 0 {
		t.Fatalf("RunPaths json rc=%d", rc)
	}
	var pathsPayload map[string]any
	if err := json.Unmarshal(stdout.Bytes(), &pathsPayload); err != nil {
		t.Fatalf("RunPaths json invalid: %v", err)
	}
	stdout.Reset()
	if rc := RunPaths(false, &stdout, &stderr); rc != 0 || !strings.Contains(stdout.String(), "repoRoot="+repo) {
		t.Fatalf("RunPaths text rc=%d stdout=%q", rc, stdout.String())
	}

	// Weak evidence & secrets refused
	if rc := RunAddChange("repo", "sum", "why", "todo", &stdout, &stderr); rc != 1 {
		t.Fatalf("expected rc=1 for weak evidence, got %d", rc)
	}
	if rc := RunAddChange("repo", "sum", "tskey-auth-abcdef", "commit 1234567", &stdout, &stderr); rc != 1 {
		t.Fatalf("expected rc=1 for secret in why, got %d", rc)
	}

	// Valid change + idempotency
	if rc := RunAddChange("repo", "Migrate tooling", "Retire Python", "commit deadbeef", &stdout, &stderr); rc != 0 {
		t.Fatalf("RunAddChange rc=%d stderr=%s", rc, stderr.String())
	}
	stdout.Reset()
	if rc := RunAddChange("repo", "Migrate tooling", "Retire Python", "commit deadbeef", &stdout, &stderr); rc != 0 || !strings.Contains(stdout.String(), "already recorded") {
		t.Fatalf("expected duplicate change message, rc=%d out=%q", rc, stdout.String())
	}

	// Add 16 learnings + 1 superseded -> lint fails, prune fixes it, lint passes!
	for i := 1; i <= 16; i++ {
		if rc := RunAddLearning("repo", fmt.Sprintf("Lesson number %d", i), "high", fmt.Sprintf("PR #%04d", i), &stdout, &stderr); rc != 0 {
			t.Fatalf("RunAddLearning %d rc=%d stderr=%s", i, rc, stderr.String())
		}
	}
	if rc := RunAddLearning("repo", "[superseded] Old lesson", "low", "PR #0000", &stdout, &stderr); rc != 0 {
		t.Fatalf("RunAddLearning superseded rc=%d", rc)
	}

	stdout.Reset()
	if rc := RunLint("repo", &stdout, &stderr); rc != 2 {
		t.Fatalf("expected lint rc=2 for >15 active + superseded, got %d out=%q", rc, stdout.String())
	}
	stdout.Reset()
	if rc := RunPrune("repo", &stdout, &stderr); rc != 0 || !strings.Contains(stdout.String(), "15 active") {
		t.Fatalf("RunPrune rc=%d out=%q stderr=%q", rc, stdout.String(), stderr.String())
	}
	stdout.Reset()
	if rc := RunLint("all", &stdout, &stderr); rc != 0 || !strings.Contains(stdout.String(), "clean") {
		t.Fatalf("expected clean lint after prune, rc=%d out=%q", rc, stdout.String())
	}

	// Legacy .cursor/learn fallback when .agents/learn absent
	legacyRepo := filepath.Join(t.TempDir(), "legacy")
	_ = os.MkdirAll(filepath.Join(legacyRepo, ".cursor", "learn"), 0o755)
	t.Setenv("CHEF_LEARN_REPO_ROOT", legacyRepo)
	dir, err := LayerMDDir("repo")
	if err != nil || !strings.HasSuffix(dir, filepath.Join(".cursor", "learn")) {
		t.Fatalf("expected .cursor/learn fallback, got %q (err=%v)", dir, err)
	}
}

func TestOpsAndExternalWebhookQueueAndDeadLetter(t *testing.T) {
	setupLearnEnv(t)
	var receivedBody []byte
	var receivedSig, receivedAuth string
	statusCode := http.StatusOK

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		receivedBody, _ = io.ReadAll(r.Body)
		receivedSig = r.Header.Get("X-Chef-Learn-Signature")
		receivedAuth = r.Header.Get("Authorization")
		w.WriteHeader(statusCode)
	}))
	defer srv.Close()

	// Reject non-localhost plain http
	t.Setenv("CHEF_LEARN_WEBHOOK_URL", "http://example.invalid/hook")
	if _, err := SafeWebhookURL(); err == nil {
		t.Fatal("expected non-localhost http webhook to be rejected")
	}

	t.Setenv("CHEF_LEARN_WEBHOOK_URL", srv.URL+"/hook")
	t.Setenv("CHEF_LEARN_WEBHOOK_TOKEN", "my-tok")
	t.Setenv("CHEF_LEARN_WEBHOOK_HMAC_KEY", "my-hmac-key")
	t.Setenv("CHEF_LEARN_WEBHOOK_INCLUDE_SUMMARY", "1")

	var stdout, stderr bytes.Buffer
	rc := RunOps(context.Background(), OpsOptions{
		Layer:   "repo",
		Event:   "session-end",
		Summary: "completed wave C",
		Session: "sess-123",
		Reason:  "ok",
	}, &stdout, &stderr)
	if rc != 0 || !strings.Contains(stdout.String(), "external: sent=1 pending=0") {
		t.Fatalf("RunOps rc=%d out=%q stderr=%q", rc, stdout.String(), stderr.String())
	}
	if receivedAuth != "Bearer my-tok" {
		t.Fatalf("Authorization=%q, want Bearer my-tok", receivedAuth)
	}
	mac := hmac.New(sha256.New, []byte("my-hmac-key"))
	_, _ = mac.Write(receivedBody)
	wantSig := "sha256=" + hex.EncodeToString(mac.Sum(nil))
	if receivedSig != wantSig {
		t.Fatalf("signature=%q, want %q", receivedSig, wantSig)
	}

	// Deferred enqueue + 400 dead-letter on external-flush
	statusCode = http.StatusBadRequest
	stdout.Reset()
	rc = RunOps(context.Background(), OpsOptions{
		Layer:         "repo",
		Event:         "bad-event",
		DeferExternal: true,
	}, &stdout, &stderr)
	if rc != 0 {
		t.Fatalf("deferred RunOps rc=%d", rc)
	}
	stdout.Reset()
	rc = RunExternalFlush(context.Background(), 10, true, &stdout, &stderr)
	if rc != 0 || !strings.Contains(stdout.String(), `"sent":0`) {
		t.Fatalf("RunExternalFlush 400 rc=%d out=%q", rc, stdout.String())
	}
	stdout.Reset()
	rc = RunExternalStatus(true, &stdout)
	if rc != 0 || !strings.Contains(stdout.String(), `"deadLetter":1`) {
		t.Fatalf("expected deadLetter=1, rc=%d out=%q", rc, stdout.String())
	}

	stdout.Reset()
	if rc := RunOpsShow("repo", 5, &stdout, &stderr); rc != 0 || !strings.Contains(stdout.String(), "session-end") {
		t.Fatalf("RunOpsShow rc=%d out=%q", rc, stdout.String())
	}
}

func TestLearnlogValidationRotationAndEdgeCases(t *testing.T) {
	repo, runtimeDir := setupLearnEnv(t)
	var stdout, stderr bytes.Buffer

	// Test org layer with CHEF_LEARN_ORG_ROOT and CHEF_LEARN_ORG_TRACKED
	orgDir := filepath.Join(t.TempDir(), "org-learn")
	_ = os.MkdirAll(orgDir, 0o755)
	t.Setenv("CHEF_LEARN_ORG_ROOT", orgDir)
	t.Setenv("CHEF_LEARN_ORG_TRACKED", orgDir)
	if got := TrackedOrgDir(); got != orgDir {
		t.Fatalf("TrackedOrgDir=%q, want %q", got, orgDir)
	}
	if rc := RunInit("org", &stdout, &stderr); rc != 0 {
		t.Fatalf("RunInit org rc=%d stderr=%s", rc, stderr.String())
	}

	// HookPlatform detection across platforms
	t.Setenv("CHEF_LEARN_AGENT_PLATFORM", strings.Repeat("p", 50))
	if got := HookPlatform(); len(got) != 40 {
		t.Errorf("HookPlatform truncation len=%d, want 40", len(got))
	}
	t.Setenv("CHEF_LEARN_AGENT_PLATFORM", "")
	t.Setenv("CURSOR_PROJECT_DIR", "/tmp/proj")
	if got := HookPlatform(); got != "cursor" {
		t.Errorf("HookPlatform=%q, want cursor", got)
	}
	t.Setenv("CURSOR_PROJECT_DIR", "")
	t.Setenv("CLAUDE_CODE", "1")
	if got := HookPlatform(); got != "claude-code" {
		t.Errorf("HookPlatform=%q, want claude-code", got)
	}
	t.Setenv("CLAUDE_CODE", "")

	// SafeWebhookURL & webhookTimeout edge cases
	t.Setenv("CHEF_LEARN_WEBHOOK_URL", "https://hooks.example.com/ingest")
	if u, err := SafeWebhookURL(); err != nil || u != "https://hooks.example.com/ingest" {
		t.Fatalf("SafeWebhookURL https failed: u=%q err=%v", u, err)
	}
	t.Setenv("CHEF_LEARN_WEBHOOK_URL", "ftp://hooks.example.com/ingest")
	if _, err := SafeWebhookURL(); err == nil || !strings.Contains(err.Error(), "unsupported scheme") {
		t.Fatalf("expected distinct unsupported scheme error for ftp, got %v", err)
	}
	if h, err := WebhookHeaders([]byte(`{"event":"test"}`)); err != nil {
		t.Fatalf("WebhookHeaders without eventId: %v", err)
	} else if _, exists := h["Idempotency-Key"]; exists {
		t.Fatalf("expected Idempotency-Key to be omitted when eventId is missing, got %q", h.Get("Idempotency-Key"))
	}
	if h, err := WebhookHeaders([]byte(`{"eventId":""}`)); err != nil {
		t.Fatalf("WebhookHeaders empty eventId: %v", err)
	} else if _, exists := h["Idempotency-Key"]; exists {
		t.Fatalf("expected Idempotency-Key to be omitted when eventId is empty, got %q", h.Get("Idempotency-Key"))
	}
	if h, err := WebhookHeaders([]byte(`{"eventId":"evt-123"}`)); err != nil || h.Get("Idempotency-Key") != "evt-123" {
		t.Fatalf("expected Idempotency-Key=evt-123, got %q (err=%v)", h.Get("Idempotency-Key"), err)
	}
	t.Setenv("CHEF_LEARN_WEBHOOK_URL", "")
	t.Setenv("CHEF_LEARN_WEBHOOK_TIMEOUT", "0.05")
	if d := webhookTimeout(); d.Milliseconds() != 200 {
		t.Errorf("webhookTimeout min=%v, want 200ms", d)
	}
	t.Setenv("CHEF_LEARN_WEBHOOK_TIMEOUT", "25")
	if d := webhookTimeout(); d.Seconds() != 10 {
		t.Errorf("webhookTimeout max=%v, want 10s", d)
	}
	t.Setenv("CHEF_LEARN_WEBHOOK_TIMEOUT", "bad")
	if d := webhookTimeout(); d.Milliseconds() != 1500 {
		t.Errorf("webhookTimeout default=%v, want 1.5s", d)
	}
	t.Setenv("CHEF_LEARN_WEBHOOK_TIMEOUT", "")

	// Helper & invalid-layer checks
	if got := truncateStr("abcdef", 3); got != "abc" {
		t.Errorf("truncateStr=%q, want abc", got)
	}
	if got := truncateStr(strings.Repeat("a", 239)+"é", 240); !utf8.ValidString(got) || got != strings.Repeat("a", 239) {
		t.Errorf("truncateStr multibyte 2-byte=%q (valid=%v)", got, utf8.ValidString(got))
	}
	if got := truncateStr("a🎉b", 3); !utf8.ValidString(got) || got != "a" {
		t.Errorf("truncateStr multibyte 4-byte=%q (valid=%v), want a", got, utf8.ValidString(got))
	}
	if got := truncateStr("abc", 0); got != "" {
		t.Errorf("truncateStr(0)=%q, want empty", got)
	}
	if got := expandHome("~/sub"); !strings.HasSuffix(got, "/sub") {
		t.Errorf("expandHome=%q", got)
	}
	if rc := RunAddChange("badlayer", "s", "w", "PR #1234", &stdout, &stderr); rc != 1 {
		t.Errorf("RunAddChange badlayer rc=%d, want 1", rc)
	}
	if rc := RunAddChange("repo", "", "w", "PR #1234", &stdout, &stderr); rc != 1 {
		t.Errorf("RunAddChange empty summary rc=%d, want 1", rc)
	}
	if rc := RunAddLearning("badlayer", "lesson", "high", "PR #1234", &stdout, &stderr); rc != 1 {
		t.Errorf("RunAddLearning badlayer rc=%d, want 1", rc)
	}
	if rc := RunPrune("badlayer", &stdout, &stderr); rc != 1 {
		t.Errorf("RunPrune badlayer rc=%d, want 1", rc)
	}
	if rc := RunLint("badlayer", &stdout, &stderr); rc != 1 {
		t.Errorf("RunLint badlayer rc=%d, want 1", rc)
	}
	if rc := RunOps(context.Background(), OpsOptions{Layer: "badlayer", Event: "ev"}, &stdout, &stderr); rc != 1 {
		t.Errorf("RunOps badlayer rc=%d, want 1", rc)
	}
	if rc := RunOps(context.Background(), OpsOptions{Layer: "repo", Event: "ev", Summary: "tskey-auth-123456"}, &stdout, &stderr); rc != 1 {
		t.Errorf("RunOps secret summary rc=%d, want 1", rc)
	}
	if rc := RunOpsShow("badlayer", 5, &stdout, &stderr); rc != 1 {
		t.Errorf("RunOpsShow badlayer rc=%d, want 1", rc)
	}

	// NoRedirectClient refuses redirects
	redirSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "https://example.invalid/redirected", http.StatusFound)
	}))
	defer redirSrv.Close()
	client := NewNoRedirectClient(webhookTimeout())
	if _, err := client.Get(redirSrv.URL); err == nil {
		t.Fatal("expected redirect to be refused")
	}

	// AddLearning validation errors & duplicate
	if rc := RunAddLearning("repo", "lesson", "invalid", "PR #1234", &stdout, &stderr); rc != 1 {
		t.Errorf("expected rc=1 for invalid confidence, got %d", rc)
	}
	if rc := RunAddLearning("repo", "lesson", "high", "todo", &stdout, &stderr); rc != 1 {
		t.Errorf("expected rc=1 for weak evidence, got %d", rc)
	}
	if rc := RunAddLearning("repo", "tskey-auth-secret", "high", "PR #1234", &stdout, &stderr); rc != 1 {
		t.Errorf("expected rc=1 for secret in lesson, got %d", rc)
	}
	if rc := RunAddLearning("repo", "Unique lesson", "medium", "PR #9999", &stdout, &stderr); rc != 0 {
		t.Fatalf("RunAddLearning valid rc=%d", rc)
	}
	stdout.Reset()
	if rc := RunAddLearning("repo", "Unique lesson", "medium", "PR #9999", &stdout, &stderr); rc != 0 || !strings.Contains(stdout.String(), "already recorded") {
		t.Fatalf("expected duplicate lesson message, rc=%d out=%q", rc, stdout.String())
	}

	// Lint catches malformed changelog and learned entries + secrets
	clPath := filepath.Join(repo, ".agents", "learn", "CHANGELOG.md")
	_ = os.WriteFile(clPath, []byte("# Changelog\n\n- bad bullet without date\n- 2026-01-01 — tskey-auth-abc — why — PR #1234\n"), 0o644)
	lnPath := filepath.Join(repo, ".agents", "learn", "LEARNED.md")
	_ = os.WriteFile(lnPath, []byte("# Learned\n\n- bad learned bullet\n- [low] secret tskey-auth-xyz — PR #1234\n"), 0o644)
	stdout.Reset()
	if rc := RunLint("repo", &stdout, &stderr); rc != 2 {
		t.Fatalf("expected lint rc=2 for malformed files, got %d out=%q", rc, stdout.String())
	}

	// RotateOps trims file to OpsKeepLines when it exceeds OpsMaxBytes
	opsFile := filepath.Join(runtimeDir, "test-ops.jsonl")
	line := strings.Repeat("a", 1500) + "\n"
	_ = os.WriteFile(opsFile, bytes.Repeat([]byte(line), OpsKeepLines+100), 0o600)
	if err := RotateOps(opsFile); err != nil {
		t.Fatalf("RotateOps: %v", err)
	}
	trimmed, err := os.ReadFile(opsFile)
	if err != nil {
		t.Fatalf("read rotated ops: %v", err)
	}
	if gotLines := len(strings.Split(strings.TrimRight(string(trimmed), "\n"), "\n")); gotLines != OpsKeepLines {
		t.Fatalf("RotateOps kept %d lines, want %d", gotLines, OpsKeepLines)
	}

	// External status & flush text mode + 5xx retry
	srv500 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer srv500.Close()
	t.Setenv("CHEF_LEARN_WEBHOOK_URL", srv500.URL+"/hook")
	if rc := RunOps(context.Background(), OpsOptions{Layer: "repo", Event: "ev500", DeferExternal: true}, &stdout, &stderr); rc != 0 {
		t.Fatalf("RunOps defer rc=%d", rc)
	}
	stdout.Reset()
	if rc := RunExternalFlush(context.Background(), 5, false, &stdout, &stderr); rc != 0 {
		t.Fatalf("RunExternalFlush text rc=%d stderr=%s", rc, stderr.String())
	}
	stdout.Reset()
	if rc := RunExternalStatus(false, &stdout); rc != 0 || !strings.Contains(stdout.String(), "pending=") {
		t.Fatalf("RunExternalStatus text rc=%d out=%q", rc, stdout.String())
	}
	// RunOpsShow on layer with no ops file yet
	stdout.Reset()
	if rc := RunOpsShow("org", 5, &stdout, &stderr); rc != 0 {
		t.Fatalf("RunOpsShow empty rc=%d stderr=%s", rc, stderr.String())
	}
}
