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

	"github.com/GroepOnline/Smart-load-orchestra/tests/integration/harness"
	h "github.com/GroepOnline/Smart-load-orchestra/tests/integration/harness"
)

func allowedHelper(bin string, timeout string) {
	_ = exec.Command(bin, "serve-webhook", "--control-timeout", harness.ScaledTimeout(5*time.Second).String())
	_ = exec.Command(bin, "serve-webhook", "--control-timeout", timeout)
	_ = exec.Command(bin, "serve-webhook", "--control-timeout", "5s") // flake-guard:allow
	_ = []string{"--control-timeout=5s"} // flake-guard:allow
	_ = time.Now().Add(-time.Minute)
	_ = time.Now().Add(harness.ScaledTimeout(15 * time.Second))
	_ = time.Now().Add(h.ScaledTimeout(15 * time.Second))
	_ = time.Now().Add(15 * time.Second) // flake-guard:allow
	<-time.After(harness.ScaledTimeout(10 * time.Second))
	<-time.After(1500 * time.Millisecond) // flake-guard:allow
}
`)
	writeTempTestFile(t, root, "tests/integration/harness/harness_allowed_test.go", `package harness

import "time"

func harnessInternalHelper() {
	<-time.After(ScaledTimeout(10 * time.Second))
	_ = time.Now().Add(ScaledTimeout(5 * time.Second))
}
`)

	var out bytes.Buffer
	if err := run([]string{"--root", root}, &out); err != nil {
		t.Fatalf("expected no violations for scaled/negative/annotated timeouts, got %v:\n%s", err, out.String())
	}
}

func TestIntegrationTimeoutGuardRejectsUnrelatedScaledTimeout(t *testing.T) {
	root := t.TempDir()
	writeTempTestFile(t, root, "tools/check-runtime-flake-guards/baseline.json", `{"files":{}}`)
	writeTempTestFile(t, root, "tests/integration/node/bypass_test.go", `package node

import (
	"time"

	harness "example.com/fakeharness"
	other "example.com/other"
)

func ScaledTimeout(d time.Duration) time.Duration { return d }

func bypassHelper() {
	<-time.After(ScaledTimeout(10 * time.Second))
	_ = time.Now().Add(ScaledTimeout(15 * time.Second))
	<-time.After(other.ScaledTimeout(10 * time.Second))
	_ = time.Now().Add(harness.ScaledTimeout(15 * time.Second))
}
`)
	writeTempTestFile(t, root, "tests/integration/node/shadowed_test.go", `package node

import (
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/tests/integration/harness"
)

type fakeHarness struct{}

func (fakeHarness) ScaledTimeout(d time.Duration) time.Duration { return d }

func shadowedHelper() {
	harness := fakeHarness{}
	<-time.After(harness.ScaledTimeout(10 * time.Second))
}
`)

	var out bytes.Buffer
	err := run([]string{"--root", root}, &out)
	if err == nil {
		t.Fatalf("expected failure for unrelated/shadowed ScaledTimeout calls, got nil")
	}
	got := out.String()
	if count := strings.Count(got, "unscaled time.After wait deadline"); count != 3 {
		t.Fatalf("expected 3 time.After violations, got %d:\n%s", count, got)
	}
	if count := strings.Count(got, "unscaled time.Now().Add wait deadline"); count != 2 {
		t.Fatalf("expected 2 time.Now().Add violations, got %d:\n%s", count, got)
	}
}

func TestIntegrationTimeoutGuardFlagsAliasedTimeImports(t *testing.T) {
	root := t.TempDir()
	writeTempTestFile(t, root, "tools/check-runtime-flake-guards/baseline.json", `{"files":{}}`)
	writeTempTestFile(t, root, "tests/integration/node/aliased_time_test.go", `package node

import (
	stdtime "time"

	"github.com/GroepOnline/Smart-load-orchestra/tests/integration/harness"
)

func aliasedTimeHelper() {
	<-stdtime.After(10 * stdtime.Second)
	_ = stdtime.Now().Add(15 * stdtime.Second)
	<-stdtime.After(harness.ScaledTimeout(10 * stdtime.Second))
	_ = stdtime.Now().Add(harness.ScaledTimeout(15 * stdtime.Second))
}
`)

	var out bytes.Buffer
	err := run([]string{"--root", root}, &out)
	if err == nil {
		t.Fatalf("expected failure for unscaled aliased time calls, got nil")
	}
	got := out.String()
	if count := strings.Count(got, "unscaled time.After wait deadline"); count != 1 {
		t.Fatalf("expected 1 time.After violation for aliased time import, got %d:\n%s", count, got)
	}
	if count := strings.Count(got, "unscaled time.Now().Add wait deadline"); count != 1 {
		t.Fatalf("expected 1 time.Now().Add violation for aliased time import, got %d:\n%s", count, got)
	}
}

func TestIntegrationTimeoutGuardAllowsArithmeticWrappingScaledTimeout(t *testing.T) {
	root := t.TempDir()
	writeTempTestFile(t, root, "tools/check-runtime-flake-guards/baseline.json", `{"files":{}}`)
	writeTempTestFile(t, root, "tests/integration/node/arithmetic_test.go", `package node

import (
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/tests/integration/harness"
)

func arithmeticHelper() {
	<-time.After(harness.ScaledTimeout(10*time.Second) + time.Second)
	_ = time.Now().Add(2 * harness.ScaledTimeout(5*time.Second))
	_ = time.Now().Add(+(harness.ScaledTimeout(5*time.Second) - 500*time.Millisecond))
}
`)

	var out bytes.Buffer
	if err := run([]string{"--root", root}, &out); err != nil {
		t.Fatalf("expected arithmetic wrapping harness.ScaledTimeout to pass, got %v:\n%s", err, out.String())
	}
}

func TestIntegrationTimeoutGuardRejectsZeroMultipliedScaledTimeout(t *testing.T) {
	root := t.TempDir()
	writeTempTestFile(t, root, "tools/check-runtime-flake-guards/baseline.json", `{"files":{}}`)
	writeTempTestFile(t, root, "tests/integration/node/zero_mul_test.go", `package node

import (
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/tests/integration/harness"
)

func zeroMulHelper() {
	<-time.After(0*harness.ScaledTimeout(10*time.Second) + 10*time.Second)
	_ = time.Now().Add(harness.ScaledTimeout(15*time.Second)*0 + 15*time.Second)
	<-time.After((0*time.Second)*harness.ScaledTimeout(5*time.Second) + 5*time.Second)
}
`)

	var out bytes.Buffer
	err := run([]string{"--root", root}, &out)
	if err == nil {
		t.Fatalf("expected failure for zero-multiplied ScaledTimeout expressions, got nil")
	}
	got := out.String()
	if count := strings.Count(got, "unscaled time.After wait deadline"); count != 2 {
		t.Fatalf("expected 2 time.After violations, got %d:\n%s", count, got)
	}
	if count := strings.Count(got, "unscaled time.Now().Add wait deadline"); count != 1 {
		t.Fatalf("expected 1 time.Now().Add violation, got %d:\n%s", count, got)
	}
}
