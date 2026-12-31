package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func writeTempTestFile(t *testing.T, root, rel, content string) {
	t.Helper()
	full := filepath.Join(root, filepath.FromSlash(rel))
	if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(full, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestCheckRuntimeFlakeGuardsFlagsNewSleepAndRealClock(t *testing.T) {
	root := t.TempDir()
	writeTempTestFile(t, root, "tools/check-runtime-flake-guards/baseline.json", `{"files":{}}`)
	writeTempTestFile(t, root, "internal/runtime/sample_lease_test.go", `package runtime
import "time"
func helper() {
	time.Sleep(50 * time.Millisecond)
	_ = realClock{}
	_ = daemonTestClock{}
	time.Sleep(2 * time.Second)
	time.Sleep(10 * time.Millisecond) // flake-guard:allow
	_ = realClock{} // flake-guard:allow
}
`)
	var out bytes.Buffer
	err := run([]string{"--root", root}, &out)
	if err == nil {
		t.Fatalf("expected failure, got nil; output:\n%s", out.String())
	}
	got := out.String()
	if !strings.Contains(got, "found 1 sub-second time.Sleep") {
		t.Fatalf("expected sub-second sleep violation, got:\n%s", got)
	}
	if !strings.Contains(got, "found 2 unguarded realClock/daemonTestClock") {
		t.Fatalf("expected realClock violation, got:\n%s", got)
	}
}

func TestCheckRuntimeFlakeGuardsPassesAndEnforcesRatchetLowering(t *testing.T) {
	root := t.TempDir()
	writeTempTestFile(t, root, "tools/check-runtime-flake-guards/baseline.json", `{"files":{"internal/runtime/sample_test.go":{"subsecond_sleeps":1,"real_clocks":1}}}`)
	writeTempTestFile(t, root, "internal/runtime/sample_test.go", `package runtime
import "time"
func helper() {
	time.Sleep(time.Millisecond * 25)
	_ = realClock{}
}
`)
	var out bytes.Buffer
	if err := run([]string{"--root", root}, &out); err != nil {
		t.Fatalf("expected pass, got %v:\n%s", err, out.String())
	}

	// Removing the sleep must require lowering the ratchet.
	writeTempTestFile(t, root, "internal/runtime/sample_test.go", `package runtime
func helper() {
	_ = realClock{}
}
`)
	out.Reset()
	if err := run([]string{"--root", root}, &out); err == nil {
		t.Fatalf("expected ratchet-lowering failure, got nil")
	}
	if !strings.Contains(out.String(), "below ratchet cap") {
		t.Fatalf("unexpected output:\n%s", out.String())
	}
}

func TestCheckRuntimeFlakeGuardsDetectsStaleAndInvalidArgs(t *testing.T) {
	root := t.TempDir()
	writeTempTestFile(t, root, "tools/check-runtime-flake-guards/baseline.json", `{"files":{"internal/runtime/missing_test.go":{"real_clocks":1}}}`)
	var out bytes.Buffer
	if err := run([]string{"--root", root}, &out); err == nil {
		t.Fatal("expected stale baseline failure")
	}
	if !strings.Contains(out.String(), "stale ratchet entry") {
		t.Fatalf("unexpected output:\n%s", out.String())
	}

	out.Reset()
	if err := run([]string{"--root", root, "extra"}, &out); err == nil {
		t.Fatal("expected positional arg error")
	}
}

func TestEvalDurationExprVariants(t *testing.T) {
	root := t.TempDir()
	writeTempTestFile(t, root, "tools/check-runtime-flake-guards/baseline.json", `{"files":{}}`)
	writeTempTestFile(t, root, "internal/runtime/dur_test.go", `package runtime
import "time"
func helper() {
	time.Sleep((100 * time.Microsecond))
	time.Sleep(time.Nanosecond)
	time.Sleep(0.5 * time.Second)
	time.Sleep(time.Second * (0.25))
	time.Sleep(0.3 * 1 * time.Second)
	time.Sleep(time.Second / 10)
	time.Sleep(time.Minute / 120)
	time.Sleep(1.5 * time.Second)
	time.Sleep(2 * time.Second / 1)
	time.Sleep(time.Second / 0)
	time.Sleep(time.Minute)
	time.Sleep(time.Hour)
}
`)
	var out bytes.Buffer
	if err := run([]string{"--root", root}, &out); err == nil {
		t.Fatal("expected failure for sub-second sleeps")
	}
	if !strings.Contains(out.String(), "found 7 sub-second time.Sleep") {
		t.Fatalf("unexpected output:\n%s", out.String())
	}
}

func TestCheckRuntimeFlakeGuardsFlagsTempDirUnixSockets(t *testing.T) {
	root := t.TempDir()
	writeTempTestFile(t, root, "tools/check-runtime-flake-guards/baseline.json", `{"files":{}}`)
	writeTempTestFile(t, root, "cmd/chef-runner/bad_sock_test.go", `package main
import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
)
func TestBad(t *testing.T) {
	dir := t.TempDir()
	_ = filepath.Join(dir, "rootless-docker.sock")
	_ = filepath.Join(t.TempDir(), "direct.sock")
	sub := filepath.Join(dir, "sub")
	_ = sub + "/concat.sock"
	_ = fmt.Sprintf("%s/sprintf.sock", dir)
	tmp, _ := os.MkdirTemp("", "slo-*")
	_ = filepath.Join(tmp, "empty-mkdirtemp.sock")
	tmp2, _ := os.MkdirTemp(os.TempDir(), "slo-*")
	_ = filepath.Join(tmp2, "ostempdir.sock")
	_ = filepath.Join(dir, "allowed.sock") // flake-guard:allow
}
`)
	var out bytes.Buffer
	err := run([]string{"--root", root}, &out)
	if err == nil {
		t.Fatalf("expected failure for t.TempDir()-derived unix sockets, got nil")
	}
	got := out.String()
	if !strings.Contains(got, "AF_UNIX sun_path limit") {
		t.Fatalf("expected AF_UNIX sun_path violation, got:\n%s", got)
	}
	if count := strings.Count(got, "AF_UNIX sun_path limit"); count != 6 {
		t.Fatalf("expected 6 unix socket violations, got %d:\n%s", count, got)
	}
}

func TestCheckRuntimeFlakeGuardsAllowsShortTmpUnixSockets(t *testing.T) {
	root := t.TempDir()
	writeTempTestFile(t, root, "tools/check-runtime-flake-guards/baseline.json", `{"files":{}}`)
	writeTempTestFile(t, root, "cmd/chef-runner/good_sock_test.go", `package main
import (
	"os"
	"path/filepath"
	"testing"
)
func TestGood(t *testing.T) {
	dir, _ := os.MkdirTemp("/tmp", "slo-sock-*")
	_ = filepath.Join(dir, "rootless-docker.sock")
	_ = "/run/user/1000/docker.sock"
	other := t.TempDir()
	_ = filepath.Join(other, "ws")
}
`)
	// Skipped directories must not trigger violations.
	writeTempTestFile(t, root, "third_party/ignored_test.go", `package ignored
import (
	"path/filepath"
	"testing"
)
func TestIgnored(t *testing.T) {
	_ = filepath.Join(t.TempDir(), "ignored.sock")
}
`)
	var out bytes.Buffer
	if err := run([]string{"--root", root}, &out); err != nil {
		t.Fatalf("expected pass for /tmp socket dir and hardcoded socket paths, got %v:\n%s", err, out.String())
	}
}
