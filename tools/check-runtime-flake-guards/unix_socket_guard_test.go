package main

import (
	"bytes"
	"strings"
	"testing"
)

func TestUnixSocketGuardReassignmentClearsTempDirMark(t *testing.T) {
	root := t.TempDir()
	writeTempTestFile(t, root, "tools/check-runtime-flake-guards/baseline.json", `{"files":{}}`)
	writeTempTestFile(t, root, "cmd/chef-runner/reassigned_sock_test.go", `package main

import (
	"os"
	"path/filepath"
	"testing"
)

func TestReassigned(t *testing.T) {
	dir := t.TempDir()
	dir = "/tmp/short"
	_ = filepath.Join(dir, "single-reassigned.sock")

	a, b := t.TempDir(), t.TempDir()
	a, b = "/tmp/a", "/tmp/b"
	_ = filepath.Join(a, "multi-a.sock")
	_ = filepath.Join(b, "multi-b.sock")

	c, _ := os.MkdirTemp("", "slo-*")
	c, _ = os.MkdirTemp("/tmp", "slo-sock-*")
	_ = filepath.Join(c, "mkdirtemp-reassigned.sock")
}
`)
	var out bytes.Buffer
	if err := run([]string{"--root", root}, &out); err != nil {
		t.Fatalf("expected no violations after reassignment to non-temp paths, got %v:\n%s", err, out.String())
	}
}

func TestUnixSocketGuardTracksStringConcatTempDir(t *testing.T) {
	root := t.TempDir()
	writeTempTestFile(t, root, "tools/check-runtime-flake-guards/baseline.json", `{"files":{}}`)
	writeTempTestFile(t, root, "cmd/chef-runner/concat_sock_test.go", `package main

import (
	"path/filepath"
	"testing"
)

func TestConcat(t *testing.T) {
	base := t.TempDir() + "/d"
	_ = filepath.Join(base, "from-concat.sock")

	nested := "/prefix/" + t.TempDir()
	_ = nested + "/rhs-concat.sock"

	appended := t.TempDir()
	appended += "/sub"
	_ = filepath.Join(appended, "add-assign.sock")
}
`)
	var out bytes.Buffer
	err := run([]string{"--root", root}, &out)
	if err == nil {
		t.Fatalf("expected failure for string-concatenated temp-dir socket paths, got nil")
	}
	got := out.String()
	if count := strings.Count(got, "AF_UNIX sun_path limit"); count != 3 {
		t.Fatalf("expected 3 unix socket violations, got %d:\n%s", count, got)
	}
}

func TestUnixSocketGuardTracksVarDeclaredTempDir(t *testing.T) {
	root := t.TempDir()
	writeTempTestFile(t, root, "tools/check-runtime-flake-guards/baseline.json", `{"files":{}}`)
	writeTempTestFile(t, root, "cmd/chef-runner/var_sock_test.go", `package main

import (
	"os"
	"path/filepath"
	"testing"
)

func TestVarDecl(t *testing.T) {
	var dir = t.TempDir()
	_ = filepath.Join(dir, "var-single.sock")

	var multi1, multi2 = t.TempDir(), "/tmp/short"
	_ = filepath.Join(multi1, "var-multi.sock")
	_ = filepath.Join(multi2, "var-short.sock")

	var mk, _ = os.MkdirTemp("", "slo-*")
	_ = filepath.Join(mk, "var-mkdirtemp.sock")
}
`)
	var out bytes.Buffer
	err := run([]string{"--root", root}, &out)
	if err == nil {
		t.Fatalf("expected failure for var-declared temp-dir socket paths, got nil")
	}
	got := out.String()
	if count := strings.Count(got, "AF_UNIX sun_path limit"); count != 3 {
		t.Fatalf("expected 3 unix socket violations, got %d:\n%s", count, got)
	}
}
