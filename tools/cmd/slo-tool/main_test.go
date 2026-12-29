package main

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestCLIDispatchAndHelp(t *testing.T) {
	t.Parallel()
	var stdout, stderr bytes.Buffer
	if rc := run(nil, strings.NewReader(""), &stdout, &stderr); rc != 2 {
		t.Errorf("no args rc=%d, want 2", rc)
	}
	stdout.Reset()
	stderr.Reset()
	if rc := run([]string{"--help"}, strings.NewReader(""), &stdout, &stderr); rc != 0 {
		t.Errorf("--help rc=%d, want 0", rc)
	}
	if !strings.Contains(stdout.String(), "next-semver") {
		t.Errorf("help missing next-semver: %s", stdout.String())
	}
	stdout.Reset()
	stderr.Reset()
	if rc := run([]string{"unknown-cmd"}, strings.NewReader(""), &stdout, &stderr); rc != 2 {
		t.Errorf("unknown rc=%d, want 2", rc)
	}
	for _, sub := range []string{
		"next-semver",
		"release-evidence",
		"write-milestone-evidence",
		"sort-workflow-runs",
		"ghcr-check-tags",
		"check-attestations",
		"check-release-workflow-eligibility",
		"write-target-source-receipt",
		"highest-stable",
		"extract-image-digest",
		"check-workflow-perms",
		"check-curl-hygiene",
		"test-perf-report",
	} {
		stdout.Reset()
		stderr.Reset()
		if rc := run([]string{sub, "--help"}, strings.NewReader(""), &stdout, &stderr); rc != 0 {
			t.Errorf("%s --help rc=%d, want 0 (stderr=%s)", sub, rc, stderr.String())
		}
	}
}

func TestCLINextSemVer(t *testing.T) {
	t.Parallel()
	var stdout, stderr bytes.Buffer
	rc := run([]string{"next-semver", "--latest-tag", "v0.3.0-m4", "--prerelease", "m5"}, strings.NewReader("feat: add capability\n"), &stdout, &stderr)
	if rc != 0 || strings.TrimSpace(stdout.String()) != "v0.4.0-m5" {
		t.Fatalf("rc=%d out=%q err=%q", rc, stdout.String(), stderr.String())
	}

	stdout.Reset()
	stderr.Reset()
	rc = run([]string{"next-semver", "--latest-tag", "v1.2.3-rc.1"}, strings.NewReader("fix: repair\n"), &stdout, &stderr)
	if rc != 0 || strings.TrimSpace(stdout.String()) != "v1.2.4" {
		t.Fatalf("stripped rc=%d out=%q err=%q", rc, stdout.String(), stderr.String())
	}

	stdout.Reset()
	stderr.Reset()
	rc = run(
		[]string{"next-semver", "--latest-tag", "v0.3.0-m4", "--prerelease", "m4", "--full-messages"},
		strings.NewReader("fix: repair\n\nBREAKING CHANGE: drop old endpoint\x00"),
		&stdout,
		&stderr,
	)
	if rc != 0 || strings.TrimSpace(stdout.String()) != "v0.4.0-m4" {
		t.Fatalf("full-messages rc=%d out=%q err=%q", rc, stdout.String(), stderr.String())
	}

	stdout.Reset()
	stderr.Reset()
	if rc := run([]string{"next-semver"}, strings.NewReader(""), &stdout, &stderr); rc != 2 {
		t.Errorf("missing latest-tag rc=%d, want 2", rc)
	}
	if rc := run([]string{"next-semver", "--latest-tag", "bad"}, strings.NewReader("fix: x\n"), &stdout, &stderr); rc != 2 {
		t.Errorf("invalid latest-tag rc=%d, want 2", rc)
	}
}

func TestCLIReleaseEvidenceAndMilestoneWrite(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	evidenceFile := filepath.Join(dir, "milestone-evidence.json")
	var stdout, stderr bytes.Buffer

	rc := run([]string{
		"write-milestone-evidence",
		"--output", evidenceFile,
		"--profile", "m4",
		"--sha", "candidate",
		"--run-id", "7",
		"--run-attempt", "2",
		"--workflow-url", "https://github.com/o/r/actions/runs/7",
	}, strings.NewReader(""), &stdout, &stderr)
	if rc != 0 {
		t.Fatalf("write-milestone-evidence rc=%d err=%s", rc, stderr.String())
	}

	rc = run([]string{
		"release-evidence",
		"--target-sha", "candidate",
		"--evidence", evidenceFile,
		"--run-id", "7",
		"--expected-profile", "m4",
	}, strings.NewReader(""), &stdout, &stderr)
	if rc != 0 || strings.TrimSpace(stdout.String()) != "m4" {
		t.Fatalf("release-evidence rc=%d out=%q err=%q", rc, stdout.String(), stderr.String())
	}

	if rc := run([]string{"release-evidence"}, strings.NewReader(""), &stdout, &stderr); rc != 2 {
		t.Errorf("missing target-sha rc=%d, want 2", rc)
	}
	if rc := run([]string{"release-evidence", "--target-sha", "abc"}, strings.NewReader(""), &stdout, &stderr); rc != 2 {
		t.Errorf("missing mode rc=%d, want 2", rc)
	}
	if rc := run([]string{"release-evidence", "--target-sha", "abc", "--evidence", evidenceFile}, strings.NewReader(""), &stdout, &stderr); rc != 2 {
		t.Errorf("missing run-id rc=%d, want 2", rc)
	}
	if rc := run([]string{"release-evidence", "--target-sha", "abc", "--check-runs"}, strings.NewReader(""), &stdout, &stderr); rc != 1 {
		t.Errorf("empty check-runs rc=%d, want 1", rc)
	}
	if rc := run([]string{"release-evidence", "--target-sha", "abc", "--check-runs-pending"}, strings.NewReader(""), &stdout, &stderr); rc != 0 {
		t.Errorf("empty check-runs-pending rc=%d, want 0", rc)
	}
	if rc := run([]string{"write-milestone-evidence"}, strings.NewReader(""), &stdout, &stderr); rc != 2 {
		t.Errorf("missing write-milestone-evidence flags rc=%d, want 2", rc)
	}

	// API fallback mode flag validation and exit codes.
	runsFile := filepath.Join(dir, "verify-runs.jsonl")
	jobsFile := filepath.Join(dir, "verify-jobs.jsonl")
	if err := os.WriteFile(runsFile, []byte(`{"id":7,"path":".github/workflows/verify.yml","head_sha":"candidate","event":"push","status":"completed","conclusion":"success"}`+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	jobsJSONL := strings.Join([]string{
		`{"id":1,"run_id":7,"name":"verify (amd64)","status":"completed","conclusion":"success"}`,
		`{"id":2,"run_id":7,"name":"verify (arm64)","status":"completed","conclusion":"success"}`,
		`{"id":3,"run_id":7,"name":"verify-cluster","status":"completed","conclusion":"success"}`,
		`{"id":4,"run_id":7,"name":"verify-cluster (arm64)","status":"completed","conclusion":"success"}`,
		`{"id":5,"run_id":7,"name":"verify","status":"completed","conclusion":"success"}`,
	}, "\n") + "\n"
	if err := os.WriteFile(jobsFile, []byte(jobsJSONL), 0o644); err != nil {
		t.Fatal(err)
	}

	stdout.Reset()
	stderr.Reset()
	rc = run([]string{
		"release-evidence",
		"--api-fallback",
		"--target-sha", "candidate",
		"--run-id", "7",
		"--workflow-runs", runsFile,
		"--run-jobs", jobsFile,
		"--commit-profile", "m4",
		"--expected-profile", "m4",
	}, strings.NewReader(""), &stdout, &stderr)
	if rc != 0 || strings.TrimSpace(stdout.String()) != "m4" {
		t.Fatalf("release-evidence --api-fallback rc=%d out=%q err=%q", rc, stdout.String(), stderr.String())
	}

	// Profile mismatch returns exit 1.
	stdout.Reset()
	stderr.Reset()
	if rc := run([]string{
		"release-evidence",
		"--api-fallback",
		"--target-sha", "candidate",
		"--run-id", "7",
		"--workflow-runs", runsFile,
		"--run-jobs", jobsFile,
		"--commit-profile", "m3",
		"--expected-profile", "m4",
	}, strings.NewReader(""), &stdout, &stderr); rc != 1 {
		t.Errorf("release-evidence --api-fallback low profile rc=%d, want 1", rc)
	}

	// Missing required fallback flags or conflicting modes return exit 2.
	for _, badArgs := range [][]string{
		{"release-evidence", "--api-fallback", "--target-sha", "candidate"},
		{"release-evidence", "--api-fallback", "--target-sha", "candidate", "--run-id", "0", "--workflow-runs", runsFile, "--run-jobs", jobsFile, "--commit-profile", "m4"},
		{"release-evidence", "--api-fallback", "--target-sha", "candidate", "--run-id", "7", "--run-jobs", jobsFile, "--commit-profile", "m4"},
		{"release-evidence", "--api-fallback", "--target-sha", "candidate", "--run-id", "7", "--workflow-runs", runsFile, "--commit-profile", "m4"},
		{"release-evidence", "--api-fallback", "--target-sha", "candidate", "--run-id", "7", "--workflow-runs", runsFile, "--run-jobs", jobsFile},
		{"release-evidence", "--api-fallback", "--evidence", evidenceFile, "--target-sha", "candidate", "--run-id", "7", "--workflow-runs", runsFile, "--run-jobs", jobsFile, "--commit-profile", "m4"},
	} {
		stdout.Reset()
		stderr.Reset()
		if rc := run(badArgs, strings.NewReader(""), &stdout, &stderr); rc != 2 {
			t.Errorf("args %v rc=%d, want 2 (stderr=%s)", badArgs, rc, stderr.String())
		}
	}
}

func TestCLISortHighestDigestGHCRPermsPerf(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	var stdout, stderr bytes.Buffer

	// sort-workflow-runs
	rc := run([]string{"sort-workflow-runs"}, strings.NewReader(`{"id":2,"created_at":"2026-01-02T00:00:00Z"}`+"\n"+`{"id":1,"created_at":"2026-01-01T00:00:00Z"}`+"\n"), &stdout, &stderr)
	if rc != 0 || stdout.String() != "2\n1\n" {
		t.Fatalf("sort-workflow-runs rc=%d out=%q err=%q", rc, stdout.String(), stderr.String())
	}

	// highest-stable
	stdout.Reset()
	rc = run([]string{"highest-stable", "--version", "1.2.3"}, strings.NewReader("v1.2.2\nv1.2.3\n"), &stdout, &stderr)
	if rc != 0 || strings.TrimSpace(stdout.String()) != "1" {
		t.Fatalf("highest-stable rc=%d out=%q", rc, stdout.String())
	}
	stdout.Reset()
	rc = run([]string{"highest-stable", "--version", "1.2.3-m4"}, strings.NewReader("v1.0.0\n"), &stdout, &stderr)
	if rc != 0 || strings.TrimSpace(stdout.String()) != "0" {
		t.Fatalf("highest-stable prerelease rc=%d out=%q", rc, stdout.String())
	}
	if rc := run([]string{"highest-stable"}, strings.NewReader(""), &stdout, &stderr); rc != 2 {
		t.Errorf("highest-stable missing version rc=%d, want 2", rc)
	}

	// extract-image-digest
	meta := filepath.Join(dir, "meta.json")
	if err := os.WriteFile(meta, []byte(`{"containerimage.digest":"sha256:deadbeef"}`), 0o644); err != nil {
		t.Fatal(err)
	}
	stdout.Reset()
	rc = run([]string{"extract-image-digest", "--metadata-file", meta}, strings.NewReader(""), &stdout, &stderr)
	if rc != 0 || strings.TrimSpace(stdout.String()) != "sha256:deadbeef" {
		t.Fatalf("extract-image-digest rc=%d out=%q err=%q", rc, stdout.String(), stderr.String())
	}
	if rc := run([]string{"extract-image-digest"}, strings.NewReader(""), &stdout, &stderr); rc != 2 {
		t.Errorf("extract-image-digest missing flag rc=%d, want 2", rc)
	}

	// ghcr-check-tags
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/token" {
			_, _ = w.Write([]byte(`{"token":"t"}`))
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()
	rc = run([]string{"ghcr-check-tags", "--owner", "groeponline", "--version", "1.0.0", "--base-url", srv.URL}, strings.NewReader(""), &stdout, &stderr)
	if rc != 0 {
		t.Fatalf("ghcr-check-tags rc=%d err=%s", rc, stderr.String())
	}
	if rc := run([]string{"ghcr-check-tags"}, strings.NewReader(""), &stdout, &stderr); rc != 2 {
		t.Errorf("ghcr-check-tags missing flags rc=%d, want 2", rc)
	}

	// check-attestations
	if rc := run([]string{"check-attestations"}, strings.NewReader(""), &stdout, &stderr); rc != 2 {
		t.Errorf("check-attestations missing flags rc=%d, want 2", rc)
	}
	if rc := run([]string{"check-attestations", "--repo", "GroepOnline/Smart-load-orchestra"}, strings.NewReader(""), &stdout, &stderr); rc != 2 {
		t.Errorf("check-attestations missing target flags rc=%d, want 2", rc)
	}

	// check-release-workflow-eligibility & write-target-source-receipt
	if rc := run([]string{"check-release-workflow-eligibility"}, strings.NewReader("permissions: {}\n"), &stdout, &stderr); rc != 1 {
		t.Errorf("check-release-workflow-eligibility invalid workflow rc=%d, want 1", rc)
	}
	if rc := run([]string{"write-target-source-receipt"}, strings.NewReader(""), &stdout, &stderr); rc != 2 {
		t.Errorf("write-target-source-receipt missing flags rc=%d, want 2", rc)
	}

	// check-workflow-perms
	wf := filepath.Join(dir, "ci.yml")
	if err := os.WriteFile(wf, []byte("name: CI\non: push\npermissions: {}\njobs: {}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if rc := run([]string{"check-workflow-perms", wf}, strings.NewReader(""), &stdout, &stderr); rc != 0 {
		t.Fatalf("check-workflow-perms rc=%d err=%s", rc, stderr.String())
	}
	if rc := run([]string{"check-workflow-perms"}, strings.NewReader(""), &stdout, &stderr); rc != 2 {
		t.Errorf("check-workflow-perms no args rc=%d, want 2", rc)
	}

	// test-perf-report
	events := filepath.Join(dir, "events.jsonl")
	if err := os.WriteFile(events, []byte(`{"Action":"pass","Package":"p","Test":"TestA","Elapsed":0.1}`+"\n"+`{"Action":"pass","Package":"p","Elapsed":0.1}`+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	stdout.Reset()
	if rc := run([]string{"test-perf-report", "--events", events, "--go-test-rc", "0"}, strings.NewReader(""), &stdout, &stderr); rc != 0 {
		t.Fatalf("test-perf-report rc=%d err=%s", rc, stderr.String())
	}
	if rc := run([]string{"test-perf-report"}, strings.NewReader(""), &stdout, &stderr); rc != 2 {
		t.Errorf("test-perf-report missing flag rc=%d, want 2", rc)
	}
}
