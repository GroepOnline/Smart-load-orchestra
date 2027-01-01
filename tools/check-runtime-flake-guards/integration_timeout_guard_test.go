package main

import (
	"bytes"
	"strings"
	"testing"
)

func TestIntegrationTimeoutGuardFlagsUnscaledControlTimeoutAndDeadlines(t *testing.T) {
	root := t.TempDir()
	writeTempTestFile(t, root, "tools/check-runtime-flake-guards/baseline.json", `{"files":{}}`)
	writeTempTestFile(t, root, "tests/integration/node/sample_test.go", `package node

import (
	"os/exec"
	"time"
)

func sampleHelper(bin string) {
	_ = exec.Command(bin, "serve-webhook", "--control-timeout", "5s")
	_ = []string{"--control-timeout=5s"}
	_ = time.Now().Add(15 * time.Second)
	<-time.After(10 * time.Second)
}
`)

	var out bytes.Buffer
	err := run([]string{"--root", root}, &out)
	if err == nil {
		t.Fatalf("expected failure for unscaled integration timeouts, got nil")
	}
	got := out.String()
	if count := strings.Count(got, "unscaled literal --control-timeout"); count != 2 {
		t.Fatalf("expected 2 control-timeout violations, got %d:\n%s", count, got)
	}
	if !strings.Contains(got, "unscaled time.Now().Add wait deadline") {
		t.Fatalf("expected time.Now().Add violation, got:\n%s", got)
	}
	if !strings.Contains(got, "unscaled time.After wait deadline") {
		t.Fatalf("expected time.After violation, got:\n%s", got)
	}
}

func TestIntegrationTimeoutGuardAllowsScaledNegativeAndAnnotated(t *testing.T) {
	root := t.TempDir()
	writeTempTestFile(t, root, "tools/check-runtime-flake-guards/baseline.json", `{"files":{}}`)
	writeTempTestFile(t, root, "tests/integration/node/allowed_test.go", `package node

import (
	"os/exec"
	"time"
)

func ScaledTimeout(d time.Duration) time.Duration { return d }

func allowedHelper(bin string, timeout string) {
	_ = exec.Command(bin, "serve-webhook", "--control-timeout", ScaledTimeout(5*time.Second).String())
	_ = exec.Command(bin, "serve-webhook", "--control-timeout", timeout)
	_ = exec.Command(bin, "serve-webhook", "--control-timeout", "5s") // flake-guard:allow
	_ = []string{"--control-timeout=5s"} // flake-guard:allow
	_ = time.Now().Add(-time.Minute)
	_ = time.Now().Add(ScaledTimeout(15 * time.Second))
	_ = time.Now().Add(15 * time.Second) // flake-guard:allow
	<-time.After(ScaledTimeout(10 * time.Second))
	<-time.After(1500 * time.Millisecond) // flake-guard:allow
}
`)

	var out bytes.Buffer
	if err := run([]string{"--root", root}, &out); err != nil {
		t.Fatalf("expected no violations for scaled/negative/annotated timeouts, got %v:\n%s", err, out.String())
	}
}
