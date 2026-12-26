package main

import (
	"bytes"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

type failingWriter struct{}

func (failingWriter) Write([]byte) (int, error) { return 0, errors.New("write failed") }

func writeModuleFile(t *testing.T, root, rel, content string) {
	t.Helper()
	full := filepath.Join(root, filepath.FromSlash(rel))
	if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(full, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
}

func seedBaseModule(t *testing.T, dir string) {
	t.Helper()
	writeModuleFile(t, dir, "go.mod", "module example.com/testmod\n\ngo 1.22\n")
	writeModuleFile(t, dir, "internal/domain/domain.go", `package domain

type LiveState string

const LiveActive LiveState = "active"

type LivePort interface {
	Ping() error
}

type HelperType struct {
	Name string
}

type LiveEntity struct {
	State  LiveState
	Helper HelperType
}

var LiveErr = "err"

func NewLiveEntity(name string) *LiveEntity {
	return &LiveEntity{State: LiveActive, Helper: HelperType{Name: name}}
}

func (e *LiveEntity) Status() LiveState { return e.State }
`)
	writeModuleFile(t, dir, "internal/app/app.go", `package app

import "example.com/testmod/internal/domain"

func Use(p domain.LivePort) (domain.LiveState, string) {
	_ = p.Ping()
	e := domain.NewLiveEntity("ok")
	return e.Status(), domain.LiveErr
}
`)
}

func TestRunPassesWhenAllExportsReferencedInProduction(t *testing.T) {
	dir := t.TempDir()
	seedBaseModule(t, dir)

	var out bytes.Buffer
	err := run([]string{"--root", dir, "--baseline="}, &out)
	if err != nil {
		t.Fatalf("expected pass, got error: %v\noutput:\n%s", err, out.String())
	}
	if !strings.Contains(out.String(), "OK:") || !strings.Contains(out.String(), "internal/domain verified (0 ratcheted)") {
		t.Fatalf("unexpected output: %q", out.String())
	}
}

func TestRunRejectsExportsReferencedOnlyByTests(t *testing.T) {
	dir := t.TempDir()
	seedBaseModule(t, dir)

	writeModuleFile(t, dir, "internal/domain/dead.go", `package domain

type OrphanPort interface {
	Do() error
}

type OrphanModel struct {
	ID string
}

type OrphanState string

const OrphanConst = "unused"

var OrphanVar = "unused"

func NewOrphanModel(id string) *OrphanModel {
	return &OrphanModel{ID: id}
}
`)
	writeModuleFile(t, dir, "internal/domain/dead_test.go", `package domain

import "testing"

type fakeOrphan struct{}

func (fakeOrphan) Do() error { return nil }

var _ OrphanPort = fakeOrphan{}

func TestOrphanOnlyInTests(t *testing.T) {
	_ = NewOrphanModel("1")
	_ = OrphanState("x")
	_ = OrphanConst
	_ = OrphanVar
}
`)

	var out bytes.Buffer
	err := run([]string{"--root", dir, "--baseline="}, &out)
	if err == nil {
		t.Fatalf("expected failure for test-only exports, got nil\noutput:\n%s", out.String())
	}
	for _, want := range []string{
		"interface OrphanPort has zero production references outside internal/domain",
		"struct OrphanModel has zero production references outside internal/domain",
		"type OrphanState has zero production references outside internal/domain",
		"const OrphanConst has zero production references outside internal/domain",
		"var OrphanVar has zero production references outside internal/domain",
		"func NewOrphanModel has zero production references outside internal/domain",
	} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("missing expected diagnostic %q in output:\n%s", want, out.String())
		}
	}
}

func TestRunBaselineAllowlistAndStaleEntry(t *testing.T) {
	dir := t.TempDir()
	seedBaseModule(t, dir)
	writeModuleFile(t, dir, "internal/domain/legacy.go", `package domain

func LegacyHelper() string { return "legacy" }
`)
	writeModuleFile(t, dir, "tools/check-domain-exports/baseline.json", `{"symbols": ["LegacyHelper"]}`+"\n")

	var out bytes.Buffer
	if err := run([]string{"--root", dir}, &out); err != nil {
		t.Fatalf("expected ratcheted pass, got %v\noutput:\n%s", err, out.String())
	}
	if !strings.Contains(out.String(), "(1 ratcheted)") {
		t.Fatalf("expected 1 ratcheted in output, got %q", out.String())
	}

	// Add stale entry that is actually live -> must fail.
	writeModuleFile(t, dir, "tools/check-domain-exports/baseline.json", `{"symbols": ["LegacyHelper", "LiveEntity"]}`+"\n")
	out.Reset()
	err := run([]string{"--root", dir}, &out)
	if err == nil || !strings.Contains(out.String(), "LiveEntity is a stale baseline entry") {
		t.Fatalf("expected stale baseline failure, got err=%v output=%q", err, out.String())
	}
}

func TestRunErrorPaths(t *testing.T) {
	dir := t.TempDir()
	seedBaseModule(t, dir)

	checkErr := func(err error, want string) {
		t.Helper()
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Fatalf("error = %v; want substring %q", err, want)
		}
	}

	checkErr(run([]string{"--unknown"}, io.Discard), "flag provided")
	checkErr(run([]string{"--pkg="}, io.Discard), "non-empty --pkg")
	checkErr(run([]string{"--root", dir, "--baseline", "missing.json"}, io.Discard), "read baseline")

	badJSON := filepath.Join(dir, "bad.json")
	if err := os.WriteFile(badJSON, []byte("{bad"), 0o600); err != nil {
		t.Fatal(err)
	}
	checkErr(run([]string{"--root", dir, "--baseline", badJSON}, io.Discard), "parse baseline")
	checkErr(run([]string{"--root", dir, "--pkg", "internal/nonexistent", "--baseline="}, io.Discard), "not found")

	// Failing writer on both pass and fail paths.
	checkErr(run([]string{"--root", dir, "--baseline="}, failingWriter{}), "write failed")
	writeModuleFile(t, dir, "internal/domain/dead.go", "package domain\nfunc DeadOnly() {}\n")
	checkErr(run([]string{"--root", dir, "--baseline="}, failingWriter{}), "write failed")

	// Broken Go syntax triggers package load error.
	writeModuleFile(t, dir, "internal/domain/broken.go", "package domain\nfunc {\n")
	checkErr(run([]string{"--root", dir, "--baseline="}, io.Discard), "package load errors")
}
