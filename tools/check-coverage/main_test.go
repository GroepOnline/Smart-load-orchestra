package main

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"golang.org/x/tools/cover"
)

func TestValidate(t *testing.T) {
	profile := func(pkg string, covered, total int) *cover.Profile {
		return &cover.Profile{
			FileName: "example.org/repo/" + pkg + "/fixture.go",
			Blocks: []cover.ProfileBlock{
				{NumStmt: covered, Count: 1},
				{NumStmt: total - covered},
			},
		}
	}
	for _, tc := range []struct {
		name      string
		profiles  []*cover.Profile
		skipEmpty bool
		wantError string
	}{
		{"at thresholds", []*cover.Profile{profile("internal/domain", 85, 100), profile("internal/auth", 80, 100)}, false, ""},
		{"below core", []*cover.Profile{profile("internal/domain/sub", 84, 100)}, false, "internal/domain"},
		{"below other", []*cover.Profile{profile("internal/auth", 79, 100)}, false, "internal/auth"},
		{"skip empty", []*cover.Profile{profile("cmd/empty", 0, 0)}, true, ""},
		{"reject empty if strict", []*cover.Profile{profile("cmd/empty", 0, 0)}, false, "no statements"},
		{"reject absent profile", nil, true, "no packages"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			checkError(t, validate(io.Discard, tc.profiles, 85, 80, tc.skipEmpty), tc.wantError)
		})
	}
	checkError(t, validate(failingWriter{}, []*cover.Profile{profile("internal/auth", 80, 100)}, 85, 80, true), "write failed")
}

type failingWriter struct{}

func (failingWriter) Write([]byte) (int, error) { return 0, errors.New("write failed") }

func checkError(t *testing.T, err error, expected string) {
	t.Helper()
	if expected == "" {
		if err != nil {
			t.Fatal(err)
		}
	} else if err == nil || !strings.Contains(err.Error(), expected) {
		t.Fatalf("error = %v; want %q", err, expected)
	}
}

func TestRun(t *testing.T) {
	file := filepath.Join(t.TempDir(), "coverage.out")
	if err := os.WriteFile(file, []byte("mode: atomic\nexample.org/internal/auth/auth.go:3.1,5.2 1 1\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	checkError(t, run([]string{"--profile", file}, io.Discard), "")
	checkError(t, run([]string{"--invalid"}, io.Discard), "flag provided")
	checkError(t, run([]string{"--pkg-min=101"}, io.Discard), "percentage")
	checkError(t, run([]string{"--profile", file + ".missing"}, io.Discard), "no such file")
}

func TestMergeProfilesNoDoubleCounting(t *testing.T) {
	dir := t.TempDir()
	rootProfile := filepath.Join(dir, "root.out")
	nestedProfile := filepath.Join(dir, "nested.out")
	mergedProfile := filepath.Join(dir, "merged.out")

	rootData := strings.Join([]string{
		"mode: set",
		"example.org/auth-go/dpop.go:10.1,15.2 4 1",
		"example.org/auth-go/dpop.go:16.1,25.2 6 0",
		"example.org/internal/auth/auth.go:5.1,9.2 5 1",
		"",
	}, "\n")
	nestedData := strings.Join([]string{
		"mode: atomic",
		"example.org/auth-go/dpop.go:10.1,15.2 4 2",
		"example.org/auth-go/dpop.go:16.1,25.2 6 3",
		"",
	}, "\n")
	if err := os.WriteFile(rootProfile, []byte(rootData), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(nestedProfile, []byte(nestedData), 0o600); err != nil {
		t.Fatal(err)
	}

	// Root alone leaves auth-go at 4/10 (40%) and fails the 80% threshold.
	checkError(t, run([]string{"--profile", rootProfile, "--pkg-min=80"}, io.Discard), "example.org/auth-go")

	// Merging root + nested combines counts without doubling the 10-statement denominator.
	checkError(t, run([]string{"--merge", mergedProfile, rootProfile, nestedProfile}, io.Discard), "")

	profiles, err := cover.ParseProfiles(mergedProfile)
	if err != nil {
		t.Fatalf("parse merged: %v", err)
	}
	if len(profiles) != 2 {
		t.Fatalf("merged files = %d, want 2", len(profiles))
	}
	if profiles[0].Mode != "atomic" {
		t.Fatalf("mode = %q, want atomic", profiles[0].Mode)
	}
	var authStatements, authCovered int
	for _, p := range profiles {
		if p.FileName == "example.org/auth-go/dpop.go" {
			for _, b := range p.Blocks {
				authStatements += b.NumStmt
				if b.Count > 0 {
					authCovered += b.NumStmt
				}
			}
		}
	}
	if authStatements != 10 || authCovered != 10 {
		t.Fatalf("auth-go merged = %d/%d, want 10/10", authCovered, authStatements)
	}
	checkError(t, run([]string{"--profile", mergedProfile, "--pkg-min=80"}, io.Discard), "")

	// Error cases.
	checkError(t, run([]string{"--merge", mergedProfile}, io.Discard), "one or more input profiles")
	checkError(t, run([]string{"--merge", mergedProfile, filepath.Join(dir, "missing.out")}, io.Discard), "no such file")
	conflictProfile := filepath.Join(dir, "conflict.out")
	if err := os.WriteFile(conflictProfile, []byte("mode: count\nexample.org/auth-go/dpop.go:10.1,15.2 9 1\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	checkError(t, run([]string{"--merge", mergedProfile, rootProfile, conflictProfile}, io.Discard), "conflicting statement count")
}
