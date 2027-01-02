package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestWaveBSentinelAndSyncCommands(t *testing.T) {
	dir := t.TempDir()
	outFile := filepath.Join(dir, "gh_out")
	sumFile := filepath.Join(dir, "gh_sum")

	t.Setenv("EVENT_NAME", "schedule")
	t.Setenv("GITHUB_OUTPUT", outFile)
	t.Setenv("GITHUB_STEP_SUMMARY", sumFile)
	t.Setenv("RUNNER_TEMP", dir)

	var stdout, stderr bytes.Buffer
	if rc := run([]string{"sentinel-classify"}, strings.NewReader(""), &stdout, &stderr); rc != 0 {
		t.Fatalf("sentinel-classify rc=%d stderr=%s", rc, stderr.String())
	}

	evFile := filepath.Join(dir, "dispatch.json")
	_ = os.WriteFile(evFile, []byte(`{"client_payload":{"ok":true}}`), 0o644)
	t.Setenv("EVENT_NAME", "repository_dispatch")
	t.Setenv("EVENT_PATH", evFile)
	if rc := run([]string{"sentinel-collect", "--out-dir", filepath.Join(dir, "insight")}, strings.NewReader(""), &stdout, &stderr); rc != 0 {
		t.Fatalf("sentinel-collect rc=%d stderr=%s", rc, stderr.String())
	}

	if rc := run([]string{"sentinel-summary", "--summary-file", filepath.Join(dir, "missing.json"), "--step-summary", sumFile}, strings.NewReader(""), &stdout, &stderr); rc != 0 {
		t.Fatalf("sentinel-summary rc=%d stderr=%s", rc, stderr.String())
	}

	prFile := filepath.Join(dir, "pr.json")
	_ = os.WriteFile(prFile, []byte(`{"action":"opened","pull_request":{"number":7,"title":"Test 1GR-7","html_url":"https://example.invalid/7","head":{"ref":"main"}}}`), 0o644)
	t.Setenv("GITHUB_EVENT_NAME", "pull_request")
	t.Setenv("GITHUB_EVENT_PATH", prFile)
	t.Setenv("GITHUB_SHA", "abcdef1234567")
	if rc := run([]string{"sync-meta"}, strings.NewReader(""), &stdout, &stderr); rc != 0 {
		t.Fatalf("sync-meta rc=%d stderr=%s", rc, stderr.String())
	}

	t.Setenv("ISSUE_IDS", "")
	if rc := run([]string{"sync-linear"}, strings.NewReader(""), &stdout, &stderr); rc != 0 {
		t.Fatalf("sync-linear empty ids rc=%d stderr=%s", rc, stderr.String())
	}

	if rc := run([]string{"sync-notion", "--help"}, strings.NewReader(""), &stdout, &stderr); rc != 0 {
		t.Fatalf("sync-notion --help rc=%d", rc)
	}

	t.Setenv("META_OUTCOME", "success")
	t.Setenv("META_CONCLUSION", "success")
	t.Setenv("LINEAR_CONCLUSION", "skipped")
	t.Setenv("NOTION_CONCLUSION", "skipped")
	t.Setenv("RUN_ATTEMPT", "1")
	if rc := run([]string{"sync-report"}, strings.NewReader(""), &stdout, &stderr); rc != 0 {
		t.Fatalf("sync-report rc=%d stderr=%s", rc, stderr.String())
	}

	t.Setenv("LINEAR_OUTCOME", "success")
	t.Setenv("LINEAR_CONCLUSION", "success")
	t.Setenv("NOTION_OUTCOME", "success")
	t.Setenv("NOTION_CONCLUSION", "success")
	t.Setenv("RUN_ATTEMPT", "2")
	if rc := run([]string{"sync-report"}, strings.NewReader(""), &stdout, &stderr); rc != 0 {
		t.Fatalf("sync-report RUN_ATTEMPT=2 rc=%d stderr=%s", rc, stderr.String())
	}

	relOut := filepath.Join(dir, "rel_out")
	t.Setenv("GITHUB_OUTPUT", relOut)
	if rc := run([]string{
		"sync-meta",
		"--release-tag", "v2.0.0",
		"--commit-sha", "0123456789abcdef",
		"--release-url", "https://github.com/org/repo/releases/tag/v2.0.0",
		"--oci-digest", "sha256:cafe",
		"--commits-stdin",
	}, strings.NewReader("feat: ship 1GR-900\n"), &stdout, &stderr); rc != 0 {
		t.Fatalf("sync-meta release rc=%d stderr=%s", rc, stderr.String())
	}
	relRaw, err := os.ReadFile(relOut)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"event_type=release", "release_tag=v2.0.0", "issue_ids=1GR-900", "idempotency_key=slo-sync:release:v2.0.0"} {
		if !strings.Contains(string(relRaw), want) {
			t.Errorf("sync-meta release output missing %q:\n%s", want, string(relRaw))
		}
	}
}
