package testperf

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestRunReportPassingAndSlowest(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	events := filepath.Join(dir, "events.jsonl")
	content := strings.Join([]string{
		`not json preamble`,
		`{"Action":"pass","Package":"example/a","Test":"TestFast","Elapsed":0.01}`,
		`{"Action":"pass","Package":"example/a","Test":"TestSlow","Elapsed":1.25}`,
		`{"Action":"skip","Package":"example/a","Test":"TestSkip","Elapsed":0.0}`,
		`{"Action":"pass","Package":"example/a","Elapsed":1.30}`,
		`{"Action":"pass","Package":"example/b","Test":"TestMid","Elapsed":0.50}`,
		`{"Action":"pass","Package":"example/b","Elapsed":0.55}`,
	}, "\n") + "\n"
	if err := os.WriteFile(events, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}

	var stdout, stderr bytes.Buffer
	if rc := RunReport(events, 0, &stdout, &stderr); rc != 0 {
		t.Fatalf("rc=%d, want 0 (stderr=%s)", rc, stderr.String())
	}
	out := stdout.String()
	if !strings.Contains(out, "=== Per-package test summary ===") || !strings.Contains(out, "=== Slowest 10 tests ===") {
		t.Errorf("missing headers in stdout:\n%s", out)
	}
	if strings.Index(out, "TestSlow") > strings.Index(out, "TestMid") {
		t.Errorf("expected TestSlow before TestMid:\n%s", out)
	}
	if stderr.Len() != 0 {
		t.Errorf("unexpected stderr: %s", stderr.String())
	}
}

func TestRunReportFailureReplaysDiagnostics(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	events := filepath.Join(dir, "fail.jsonl")
	content := strings.Join([]string{
		`plain stderr line`,
		`{"Action":"output","Package":"example/fail","Test":"TestBroken","Output":"boom!\n"}`,
		`{"Action":"fail","Package":"example/fail","Test":"TestBroken","Elapsed":0.12}`,
		`{"Action":"fail","Package":"example/fail","Elapsed":0.15}`,
		`{"Action":"build-output","ImportPath":"example/buildfail","Output":"compile error\n"}`,
		`{"Action":"build-fail","ImportPath":"example/buildfail","Elapsed":0.0}`,
	}, "\n") + "\n"
	if err := os.WriteFile(events, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}

	var stdout, stderr bytes.Buffer
	if rc := RunReport(events, 1, &stdout, &stderr); rc != 1 {
		t.Fatalf("rc=%d, want 1", rc)
	}
	if !strings.Contains(stdout.String(), "FAIL") {
		t.Errorf("expected FAIL status in stdout:\n%s", stdout.String())
	}
	errStr := stderr.String()
	for _, want := range []string{"=== Go test diagnostics ===", "plain stderr line", "boom!", "compile error"} {
		if !strings.Contains(errStr, want) {
			t.Errorf("stderr missing %q:\n%s", want, errStr)
		}
	}
}

func TestRunReportEmptyAndMissingFile(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	empty := filepath.Join(dir, "empty.jsonl")
	if err := os.WriteFile(empty, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	var stdout, stderr bytes.Buffer
	if rc := RunReport(empty, 0, &stdout, &stderr); rc != 0 {
		t.Fatalf("empty rc=%d, want 0", rc)
	}
	if !strings.Contains(stderr.String(), "warning: no test events captured") {
		t.Errorf("expected empty warning, got: %s", stderr.String())
	}

	stderr.Reset()
	if rc := RunReport(filepath.Join(dir, "missing.jsonl"), 0, &stdout, &stderr); rc != 2 {
		t.Fatalf("missing file rc=%d, want 2", rc)
	}
}

func TestRunReportNonZeroRCWithoutFailEventAndUnfinishedTests(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()

	// Non-zero goTestRC with no fail/build-fail events must still return 1.
	crashed := filepath.Join(dir, "crashed.jsonl")
	content := strings.Join([]string{
		`{"Action":"run","Package":"example/crash","Test":"TestNeverFinished"}`,
		`{"Action":"output","Package":"example/crash","Test":"TestNeverFinished","Output":"panic: boom\n"}`,
		`{"Action":"pass","Package":"example/crash","Test":"TestCompleted","Elapsed":0.25}`,
		`{"Action":"pass","Package":"example/crash","Elapsed":0.30}`,
	}, "\n") + "\n"
	if err := os.WriteFile(crashed, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}

	var stdout, stderr bytes.Buffer
	if rc := RunReport(crashed, 2, &stdout, &stderr); rc != 1 {
		t.Fatalf("non-zero goTestRC rc=%d, want 1", rc)
	}
	if !strings.Contains(stderr.String(), "panic: boom") {
		t.Errorf("expected diagnostics replay in stderr, got:\n%s", stderr.String())
	}
	if strings.Contains(stdout.String(), "TestNeverFinished") {
		t.Errorf("unfinished started-only test must not appear in slowest-10 table:\n%s", stdout.String())
	}
	if !strings.Contains(stdout.String(), "TestCompleted") {
		t.Errorf("completed test missing from stdout:\n%s", stdout.String())
	}
}
