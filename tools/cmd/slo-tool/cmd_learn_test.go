package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestWaveCLearnCommands(t *testing.T) {
	tmp := t.TempDir()
	repo := filepath.Join(tmp, "repo")
	runtimeDir := filepath.Join(tmp, "runtime")
	_ = os.MkdirAll(filepath.Join(repo, ".agents", "learn"), 0o755)
	t.Setenv("CHEF_LEARN_REPO_ROOT", repo)
	t.Setenv("CHEF_LEARN_RUNTIME_ROOT", runtimeDir)
	t.Setenv("CHEF_LEARN_WEBHOOK_URL", "")
	t.Setenv("CHEF_HOOK_WEBHOOK_URL", "")

	var stdout, stderr bytes.Buffer
	for _, argv := range [][]string{
		{"learn", "--help"},
		{"learn", "init", "--layer", "all"},
		{"learn", "paths", "--json"},
		{"learn", "add-change", "--layer", "repo", "--summary", "Ship Go CLI", "--why", "Retire Python", "--evidence", "commit abcdef1"},
		{"learn", "add-learning", "--layer", "repo", "--insight", "Use Go stdlib", "--confidence", "high", "--source", "PR #1234"},
		{"learn", "prune", "--layer", "repo"},
		{"learn", "lint", "--layer", "all"},
		{"learn", "ops", "--layer", "repo", "--event", "test-event", "--summary", "ok"},
		{"learn", "ops-show", "--layer", "repo", "--tail", "5"},
		{"learn", "external-status", "--json"},
	} {
		stdout.Reset()
		stderr.Reset()
		if rc := run(argv, strings.NewReader(""), &stdout, &stderr); rc != 0 {
			t.Fatalf("argv=%v failed rc=%d stdout=%q stderr=%q", argv, rc, stdout.String(), stderr.String())
		}
	}
	if rc := run([]string{"learn"}, strings.NewReader(""), &stdout, &stderr); rc != 2 {
		t.Fatalf("expected rc=2 for bare learn, got %d", rc)
	}
	if rc := run([]string{"learn", "unknown"}, strings.NewReader(""), &stdout, &stderr); rc != 2 {
		t.Fatalf("expected rc=2 for unknown learn subcommand, got %d", rc)
	}
	if rc := run([]string{"learn", "external-flush"}, strings.NewReader(""), &stdout, &stderr); rc != 1 {
		t.Fatalf("expected rc=1 for unset webhook URL, got %d", rc)
	}
}
