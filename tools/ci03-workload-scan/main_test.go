package main

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestRunMissingFlags(t *testing.T) {
	var stdout, stderr bytes.Buffer
	if code := run(nil, &stdout, &stderr); code != 2 {
		t.Fatalf("expected exit 2, got %d", code)
	}
}

func TestRunEmptyReposRootFailClosed(t *testing.T) {
	tmp := t.TempDir()
	out := filepath.Join(tmp, "catalog.json")
	var stdout, stderr bytes.Buffer
	code := run([]string{"--repos-root", tmp, "--output", out}, &stdout, &stderr)
	if code != 1 {
		t.Fatalf("expected exit 1 on missing checkouts, got %d (stderr=%s)", code, stderr.String())
	}
	if !strings.Contains(stdout.String(), "workloads=0") {
		t.Fatalf("unexpected stdout: %s", stdout.String())
	}

	var out2, err2 bytes.Buffer
	if c := run([]string{"--bad-flag"}, &out2, &err2); c != 2 {
		t.Fatalf("expected exit 2 on bad flag, got %d", c)
	}
	if c := run([]string{"--repos-root", tmp, "--output", tmp}, &out2, &err2); c != 2 {
		t.Fatalf("expected exit 2 when output is a directory, got %d", c)
	}
}

func TestRunCountsPopulatedRows(t *testing.T) {
	tmp := t.TempDir()
	chef := filepath.Join(tmp, "ChefFactory")
	if err := os.MkdirAll(filepath.Join(chef, ".github", "workflows"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(chef, ".github", "workflows", "ci.yml"), []byte("name: CI\njobs:\n  test:\n    runs-on: ubuntu-latest\n    steps:\n      - run: echo hi\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, args := range [][]string{
		{"init", "-q", "-b", "main"},
		{"config", "user.email", "ci@example.invalid"},
		{"config", "user.name", "CI"},
		{"remote", "add", "origin", "https://github.com/GroepOnline/ChefFactory.git"},
		{"add", "."},
		{"commit", "-qm", "init"},
		{"update-ref", "refs/remotes/origin/main", "HEAD"},
	} {
		cmd := exec.Command("git", args...)
		cmd.Dir = chef
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, out)
		}
	}
	out := filepath.Join(tmp, "catalog.json")
	var stdout, stderr bytes.Buffer
	_ = run([]string{"--repos-root", tmp, "--output", out}, &stdout, &stderr)
	if !strings.Contains(stdout.String(), "workloads=1") {
		t.Fatalf("expected workloads=1, got %s", stdout.String())
	}
}
