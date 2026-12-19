package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

const emptyHistory = "## History\n\n<details><summary>superseded / pruned entries</summary>\n\n</details>\n"

func learnedText(entries ...string) string {
	var body strings.Builder
	for _, e := range entries {
		body.WriteString(e + "\n")
	}
	return fmt.Sprintf("%s\n# Learned — test\n\n## Active\n\n%s\n%s", formatMarker, body.String(), emptyHistory)
}

func learningEntry(index int, superseded bool) string {
	marker := ""
	if superseded {
		marker = " [superseded]"
	}
	return fmt.Sprintf("- [2026-01-%02d] (high) lesson %d%s — source: transcript:seed-%d", index, index, marker, index)
}

func setupTempRepo(t *testing.T) (string, string) {
	t.Helper()
	tmp := t.TempDir()
	repo := filepath.Join(tmp, "repo")
	if err := os.MkdirAll(repo, 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("CHEF_LEARN_REPO_ROOT", repo)
	t.Setenv("CHEF_LEARN_RUNTIME_ROOT", filepath.Join(tmp, "runtime"))
	t.Setenv("CHEF_LEARN_ORG_ROOT", filepath.Join(tmp, "org"))
	t.Setenv("CHEF_LEARN_ORG_TRACKED", "")
	t.Setenv("CHEF_LEARN_WEBHOOK_URL", "")
	t.Setenv("CHEF_HOOK_WEBHOOK_URL", "")
	t.Setenv("CHEF_LEARN_WEBHOOK_TOKEN", "")
	t.Setenv("CHEF_LEARN_WEBHOOK_HMAC_KEY", "")
	t.Setenv("CHEF_LEARN_AGENT_PLATFORM", "")
	t.Setenv("HOME", filepath.Join(tmp, "home"))
	return tmp, repo
}

func runCLI(args ...string) (int, string, string) {
	var stdout, stderr bytes.Buffer
	code := run(args, &stdout, &stderr)
	return code, stdout.String(), stderr.String()
}

func TestSecretScanning(t *testing.T) {
	for _, v := range []string{"4fa9c1d", strings.Repeat("a", 40), strings.Repeat("b", 64), "sha256:" + strings.Repeat("c", 64)} {
		if got := scanSecrets(v); len(got) != 0 {
			t.Errorf("expected no findings for %q, got %v", v, got)
		}
	}
	if got := scanSecrets(strings.Repeat("d", 65)); len(got) == 0 {
		t.Error("expected over-long hex to be flagged")
	}
	if got := scanSecrets("Zm9vYmFyMTIzNDU2Nzg5MGFiY2RlZmdoaWprbG1ub3A="); len(got) == 0 {
		t.Error("expected base64 blob to be flagged")
	}
	payloads := []string{
		"cgat" + "_" + strings.Repeat("9f3ab2", 5),
		"ghp" + "_" + strings.Repeat("A", 36),
		"AKIA" + strings.Repeat("0", 16),
		"postgres://user:password@db.internal:5432/app",
	}
	for _, p := range payloads {
		if got := scanSecrets(p); len(got) == 0 {
			t.Errorf("expected secret finding for %q", p)
		}
	}
	if got := scanSecrets("https://github.com/GroepOnline/Smart-load-orchestra/pull/53"); len(got) != 0 {
		t.Errorf("URL without creds should pass, got %v", got)
	}
}

func TestWebhookPolicy(t *testing.T) {
	setupTempRepo(t)
	t.Setenv("CHEF_LEARN_WEBHOOK_URL", "http://hooks.example.com/learn")
	if _, err := safeWebhookURL(); err == nil {
		t.Fatal("plain http to remote host must fail")
	}
	t.Setenv("CHEF_LEARN_WEBHOOK_URL", "http://127.0.0.1:9/learn")
	if u, err := safeWebhookURL(); err != nil || u != "http://127.0.0.1:9/learn" {
		t.Fatalf("localhost http should pass, got %q %v", u, err)
	}
	t.Setenv("CHEF_LEARN_WEBHOOK_URL", "https://hooks.example.com/learn")
	if u, err := safeWebhookURL(); err != nil || u != "https://hooks.example.com/learn" {
		t.Fatalf("https should pass, got %q %v", u, err)
	}
	t.Setenv("CHEF_LEARN_WEBHOOK_URL", "https://user:secret@hooks.example.com/learn")
	if _, err := safeWebhookURL(); err == nil {
		t.Fatal("embedded creds must fail")
	}
	t.Setenv("CHEF_LEARN_WEBHOOK_URL", "https://hooks.example.com/learn?token=abc")
	if _, err := safeWebhookURL(); err == nil {
		t.Fatal("query string must fail")
	}
}

func TestLayerResolutionAndInit(t *testing.T) {
	_, repo := setupTempRepo(t)
	code, out, stderr := runCLI("paths", "--json")
	if code != 0 {
		t.Fatalf("paths --json failed: %s", stderr)
	}
	var payload map[string]any
	if err := json.Unmarshal([]byte(out), &payload); err != nil {
		t.Fatal(err)
	}
	repoLayer := payload["layers"].(map[string]any)["repo"].(map[string]any)
	if !strings.HasPrefix(repoLayer["learned"].(string), filepath.Join(repo, ".agents", "learn")) {
		t.Fatalf("fresh repo should use .agents/learn, got %v", repoLayer["learned"])
	}

	// Legacy .cursor/learn wins when .agents/learn does not exist.
	legacy := filepath.Join(repo, ".cursor", "learn")
	_ = os.MkdirAll(legacy, 0o755)
	_ = os.WriteFile(filepath.Join(legacy, "LEARNED.md"), []byte(learnedText(learningEntry(1, false))), 0o600)
	code, out, _ = runCLI("paths", "--json")
	if code != 0 || !strings.Contains(out, legacy) {
		t.Fatalf("expected legacy .cursor/learn, got %s", out)
	}

	// Plain text paths and init.
	code, out, _ = runCLI("paths")
	if code != 0 || !strings.Contains(out, "repoRoot=") {
		t.Fatalf("plain paths failed: %s", out)
	}
	code, out, stderr = runCLI("init", "--layer", "all")
	if code != 0 || !strings.Contains(out, "init org:") {
		t.Fatalf("init failed: %d %s %s", code, out, stderr)
	}
}

func TestAddLearningChangePruneAndLint(t *testing.T) {
	_, repo := setupTempRepo(t)
	learnDir := filepath.Join(repo, ".agents", "learn")
	_ = os.MkdirAll(learnDir, 0o755)
	learnedPath := filepath.Join(learnDir, "LEARNED.md")

	// Markerless file refused and preserved.
	original := "# LEARNED\n\n- [2026-01-01] (high) legacy — source: transcript:old\n"
	_ = os.WriteFile(learnedPath, []byte(original), 0o600)
	code, _, stderr := runCLI("add-learning", "--layer", "repo", "--insight", "x", "--confidence", "high", "--source", "transcript:run-1")
	if code == 0 || !strings.Contains(stderr, "## Active") {
		t.Fatalf("expected refusal, got %d %s", code, stderr)
	}
	raw, _ := os.ReadFile(learnedPath)
	if string(raw) != original {
		t.Fatal("original bytes were modified")
	}

	// Valid seed + sha256 source + parallel additions.
	_ = os.WriteFile(learnedPath, []byte(learnedText(learningEntry(1, false))), 0o600)
	shaSrc := "sha256:" + strings.Repeat("a", 64)
	code, _, stderr = runCLI("add-learning", "--layer", "repo", "--insight", "sha lesson", "--confidence", "high", "--source", shaSrc)
	if code != 0 {
		t.Fatalf("sha256 source failed: %s", stderr)
	}
	var wg sync.WaitGroup
	for i := 0; i < 6; i++ {
		for rep := 0; rep < 2; rep++ {
			wg.Add(1)
			idx := i
			go func() {
				defer wg.Done()
				c, _, se := runCLI("add-learning", "--layer", "repo", "--insight", fmt.Sprintf("parallel %d", idx), "--confidence", "high", "--source", "transcript:run-1")
				if c != 0 {
					t.Errorf("parallel add %d failed: %s", idx, se)
				}
			}()
		}
	}
	wg.Wait()
	raw, _ = os.ReadFile(learnedPath)
	for i := 0; i < 6; i++ {
		if strings.Count(string(raw), fmt.Sprintf("parallel %d —", i)) != 1 {
			t.Fatalf("expected exactly 1 occurrence of parallel %d", i)
		}
	}

	// Secret refused.
	code, _, stderr = runCLI("add-learning", "--layer", "repo", "--insight", "tok cgat"+"_"+strings.Repeat("9f3ab2", 5), "--confidence", "high", "--source", "transcript:run-1")
	if code == 0 || !strings.Contains(stderr, "secrets") {
		t.Fatalf("expected secret refusal, got %d %s", code, stderr)
	}

	// Change retry is idempotent.
	for i := 0; i < 2; i++ {
		code, _, stderr = runCLI("add-change", "--layer", "repo", "--summary", "Replay", "--why", "Retry", "--evidence", "commit abc1234")
		if code != 0 {
			t.Fatalf("add-change failed: %s", stderr)
		}
	}
	chBytes, _ := os.ReadFile(filepath.Join(learnDir, "CHANGELOG.md"))
	if strings.Count(string(chBytes), "Evidence: commit abc1234") != 1 {
		t.Fatal("change retry duplicated evidence")
	}

	// Lint clean.
	code, out, _ := runCLI("lint", "--layer", "repo")
	if code != 0 || !strings.Contains(out, "clean") {
		t.Fatalf("expected lint clean, got %d %s", code, out)
	}

	// Prune superseded + overflow.
	entries := make([]string, 0, 17)
	for i := 1; i <= 17; i++ {
		entries = append(entries, learningEntry(i, i == 3))
	}
	_ = os.WriteFile(learnedPath, []byte(learnedText(entries...)), 0o600)
	code, out, _ = runCLI("lint", "--layer", "repo")
	if code != 2 || !strings.Contains(out, "cap") {
		t.Fatalf("expected lint cap error, got %d %s", code, out)
	}
	code, _, stderr = runCLI("prune", "--layer", "repo")
	if code != 0 {
		t.Fatalf("prune failed: %s", stderr)
	}
	once, _ := os.ReadFile(learnedPath)
	code, _, stderr = runCLI("prune", "--layer", "repo")
	if code != 0 {
		t.Fatalf("second prune failed: %s", stderr)
	}
	twice, _ := os.ReadFile(learnedPath)
	if !bytes.Equal(once, twice) {
		t.Fatal("prune is not idempotent")
	}
	code, out, _ = runCLI("lint", "--layer", "repo")
	if code != 0 {
		t.Fatalf("expected lint clean after prune, got %d %s", code, out)
	}

	// Weak evidence in changelog flagged.
	_ = os.WriteFile(filepath.Join(learnDir, "CHANGELOG.md"), []byte("# Changelog\n\n"+formatMarker+"\n\n## [2026-01-01] x\nWhy: y\nEvidence: todo\n"), 0o600)
	code, out, _ = runCLI("lint", "--layer", "repo")
	if code != 2 || !strings.Contains(out, "weak evidence") {
		t.Fatalf("expected weak evidence lint error, got %d %s", code, out)
	}
}

func TestAtomicWriteFailurePreservesOriginal(t *testing.T) {
	_, repo := setupTempRepo(t)
	p := filepath.Join(repo, ".agents", "learn", "LEARNED.md")
	_ = os.MkdirAll(filepath.Dir(p), 0o755)
	orig := learnedText(learningEntry(1, false))
	_ = os.WriteFile(p, []byte(orig), 0o600)

	prev := renameFileFn
	renameFileFn = func(_, _ string) error { return errors.New("disk full") }
	t.Cleanup(func() { renameFileFn = prev })

	if err := atomicWrite(p, "replacement"); err == nil {
		t.Fatal("expected error from atomicWrite")
	}
	got, _ := os.ReadFile(p)
	if string(got) != orig {
		t.Fatal("original file was corrupted")
	}
	entries, _ := os.ReadDir(filepath.Dir(p))
	if len(entries) != 1 {
		t.Fatalf("temp file left behind: %v", entries)
	}
}

func TestOpsAndExternalWebhook(t *testing.T) {
	setupTempRepo(t)
	var received int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		received++
		if r.Header.Get("Authorization") != "Bearer tok123" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if !strings.HasPrefix(r.Header.Get("X-Chef-Learn-Signature"), "sha256=") {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	t.Setenv("CHEF_LEARN_WEBHOOK_URL", srv.URL)
	t.Setenv("CHEF_LEARN_WEBHOOK_TOKEN", "tok123")
	t.Setenv("CHEF_LEARN_WEBHOOK_HMAC_KEY", "hmac-secret")
	t.Setenv("CHEF_LEARN_WEBHOOK_INCLUDE_SUMMARY", "1")

	code, _, stderr := runCLI("ops", "--layer", "repo", "--event", "turn-complete", "--defer-external", "--quiet")
	if code != 0 {
		t.Fatalf("ops failed: %s", stderr)
	}
	code, out, stderr := runCLI("ops-show", "--layer", "repo", "--tail", "1")
	if code != 0 {
		t.Fatalf("ops-show failed: %s", stderr)
	}
	var row map[string]any
	if err := json.Unmarshal([]byte(strings.TrimSpace(out)), &row); err != nil {
		t.Fatal(err)
	}
	if row["event"] != "turn-complete" || row["layer"] != "repo" {
		t.Fatalf("unexpected ops row: %v", row)
	}

	code, out, _ = runCLI("external-status", "--json")
	if code != 0 || !strings.Contains(out, `"pending":1`) {
		t.Fatalf("expected 1 pending event, got %d %s", code, out)
	}
	code, out, stderr = runCLI("external-flush", "--json")
	if code != 0 || !strings.Contains(out, `"sent":1`) || received != 1 {
		t.Fatalf("expected 1 sent event, got %d %s %s (received=%d)", code, out, stderr, received)
	}

	// Secret in ops summary refused.
	code, _, stderr = runCLI("ops", "--layer", "repo", "--event", "leak", "--summary", "ghp"+"_"+strings.Repeat("A", 36), "--defer-external")
	if code == 0 || !strings.Contains(stderr, "secrets") {
		t.Fatalf("expected secret refusal, got %d %s", code, stderr)
	}
}

func TestCommittedLearnedFilePassesLint(t *testing.T) {
	wd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	root := filepath.Clean(filepath.Join(wd, "..", ".."))
	t.Setenv("CHEF_LEARN_REPO_ROOT", root)
	t.Setenv("CHEF_LEARN_RUNTIME_ROOT", t.TempDir())
	t.Setenv("CHEF_LEARN_WEBHOOK_URL", "")

	learned, err := os.ReadFile(filepath.Join(root, ".agents", "learn", "LEARNED.md"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(learned), "## Active\n") || !strings.Contains(string(learned), "## History\n") {
		t.Fatal("committed LEARNED.md missing required sections")
	}
	code, out, stderr := runCLI("lint", "--layer", "repo")
	if code != 0 {
		t.Fatalf("committed repo lint failed: %d %s %s", code, out, stderr)
	}
}

func TestEdgeCasesAndDeadLetter(t *testing.T) {
	setupTempRepo(t)
	// Subcommand / flag errors.
	if c, _, _ := runCLI(); c != 2 {
		t.Fatalf("expected 2 on no args, got %d", c)
	}
	if c, _, _ := runCLI("nope"); c != 2 {
		t.Fatalf("expected 2 on unknown cmd, got %d", c)
	}
	if c, _, _ := runCLI("add-learning", "--confidence", "invalid", "--insight", "a", "--source", "abcdef"); c != 2 {
		t.Fatalf("expected 2 on bad confidence, got %d", c)
	}
	if c, _, _ := runCLI("add-learning", "--confidence", "high", "--insight", "", "--source", "abcdef"); c != 1 {
		t.Fatalf("expected 1 on empty insight, got %d", c)
	}
	if c, _, _ := runCLI("add-learning", "--confidence", "high", "--insight", "ok", "--source", "todo"); c != 1 {
		t.Fatalf("expected 1 on weak source, got %d", c)
	}
	if c, _, _ := runCLI("add-change", "--summary", "", "--why", "w", "--evidence", "abcdef"); c != 1 {
		t.Fatalf("expected 1 on empty summary, got %d", c)
	}
	if c, _, _ := runCLI("add-change", "--summary", "s", "--why", "", "--evidence", "abcdef"); c != 1 {
		t.Fatalf("expected 1 on empty why, got %d", c)
	}
	if c, _, _ := runCLI("add-change", "--summary", "s", "--why", "w", "--evidence", "na"); c != 1 {
		t.Fatalf("expected 1 on weak evidence, got %d", c)
	}
	if c, _, _ := runCLI("ops", "--event", ""); c != 1 {
		t.Fatalf("expected 1 on empty event, got %d", c)
	}
	if c, out, _ := runCLI("prune", "--layer", "repo"); c != 0 || !strings.Contains(out, "nothing to prune") {
		t.Fatalf("expected nothing to prune, got %d %s", c, out)
	}
	if c, out, _ := runCLI("ops-show", "--layer", "repo"); c != 0 || !strings.Contains(out, "no operations log") {
		t.Fatalf("expected no ops log, got %d %s", c, out)
	}
	if c, out, _ := runCLI("external-status"); c != 0 || !strings.Contains(out, "configured=false") {
		t.Fatalf("expected plain external-status, got %d %s", c, out)
	}
	if c, _, _ := runCLI("external-flush"); c != 1 {
		t.Fatalf("expected 1 when webhook unset, got %d", c)
	}

	// hookPlatform variants.
	t.Setenv("CURSOR_AGENT_ID", "1")
	if hookPlatform() != "cursor" {
		t.Fatalf("expected cursor, got %s", hookPlatform())
	}
	t.Setenv("CURSOR_AGENT_ID", "")
	t.Setenv("CLAUDE_CODE", "1")
	if hookPlatform() != "claude-code" {
		t.Fatalf("expected claude-code, got %s", hookPlatform())
	}
	t.Setenv("CHEF_LEARN_AGENT_PLATFORM", "custom-agent")
	if hookPlatform() != "custom-agent" {
		t.Fatalf("expected custom-agent, got %s", hookPlatform())
	}

	// Dead-letter on 400 response.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
	}))
	defer srv.Close()
	t.Setenv("CHEF_LEARN_WEBHOOK_URL", srv.URL)
	t.Setenv("CHEF_LEARN_WEBHOOK_TIMEOUT", "0.5")
	if c, _, _ := runCLI("ops", "--layer", "repo", "--event", "test-400"); c != 0 {
		t.Fatalf("ops should succeed even if webhook returns 400, got %d", c)
	}
	if c, out, _ := runCLI("external-status", "--json"); c != 0 || !strings.Contains(out, `"deadLetter":1`) {
		t.Fatalf("expected 1 deadLetter, got %d %s", c, out)
	}

	// Plain external-flush and trackedOrgDir + expandHome + unknown layer.
	t.Setenv("CHEF_LEARN_WEBHOOK_URL", srv.URL)
	if c, out, _ := runCLI("external-flush"); c != 0 || !strings.Contains(out, "external: sent=") {
		t.Fatalf("expected plain external-flush, got %d %s", c, out)
	}
	if _, err := layerMDDir("bogus"); err == nil {
		t.Fatal("expected unknown layer error")
	}
	if _, err := opsPath("bogus"); err == nil {
		t.Fatal("expected unknown layer error for opsPath")
	}
	orgTracked := t.TempDir()
	t.Setenv("CHEF_LEARN_ORG_TRACKED", orgTracked)
	if trackedOrgDir() != orgTracked {
		t.Fatalf("expected %s, got %s", orgTracked, trackedOrgDir())
	}
	if got := expandHome("~/sub"); !strings.HasSuffix(got, "/sub") {
		t.Fatalf("expandHome failed: %s", got)
	}
}

func TestReviewFixesForLearnLogsAndExternalOps(t *testing.T) {
	_, repo := setupTempRepo(t)

	// 1. cmdExternalStatus must reject unsafe webhook URLs.
	t.Setenv("CHEF_LEARN_WEBHOOK_URL", "http://example.com/hook")
	if c, out, _ := runCLI("external-status", "--json"); c != 0 || !strings.Contains(out, `"configured":false`) {
		t.Fatalf("expected configured=false for plain http non-localhost webhook, got %d %s", c, out)
	}

	// 2. lintLayer must fail when CHANGELOG.md or LEARNED.md cannot be read (e.g. directory).
	mdDir := filepath.Join(repo, ".agents", "learn")
	if err := os.MkdirAll(filepath.Join(mdDir, "CHANGELOG.md"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(mdDir, "LEARNED.md"), 0o755); err != nil {
		t.Fatal(err)
	}
	c, out, _ := runCLI("lint", "--layer", "repo")
	if c != 2 || !strings.Contains(out, "CHANGELOG.md: cannot read") || !strings.Contains(out, "LEARNED.md: cannot read") {
		t.Fatalf("expected lint exit 2 with read errors, got %d: %s", c, out)
	}

	// 3. cmdOps must still dispatch webhook even when writeOpsLayers fails.
	var received int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		received++
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()
	t.Setenv("CHEF_LEARN_WEBHOOK_URL", srv.URL)
	opPath, err := opsPath("repo")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(opPath, 0o755); err != nil {
		t.Fatal(err)
	}
	if c, _, _ := runCLI("ops", "--layer", "repo", "--event", "write-fail-webhook"); c != 1 {
		t.Fatalf("expected exit 1 when ops log path is a directory, got %d", c)
	}
	if received != 1 {
		t.Fatalf("expected webhook to be dispatched despite writeOpsLayers failure, got %d calls", received)
	}

	// 4. rotateOps must use atomicWrite and return error on rename failure without truncating the live log.
	logFile := filepath.Join(t.TempDir(), "operations.log")
	big := strings.Repeat("{\"line\":1}\n", opsMaxBytes/10+5)
	if err := os.WriteFile(logFile, []byte(big), 0o600); err != nil {
		t.Fatal(err)
	}
	origRename := renameFileFn
	renameFileFn = func(_, _ string) error { return os.ErrPermission }
	err = rotateOps(logFile)
	renameFileFn = origRename
	if err == nil {
		t.Fatal("expected rotateOps error when rename fails")
	}
	after, readErr := os.ReadFile(logFile)
	if readErr != nil || len(after) != len(big) {
		t.Fatalf("expected original log preserved on failed rotation, got len=%d want=%d err=%v", len(after), len(big), readErr)
	}
}
