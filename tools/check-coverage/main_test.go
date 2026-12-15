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
		{"exclude redistest harness", []*cover.Profile{profile("internal/redisstore", 85, 100), profile("internal/redisstore/redistest", 10, 100)}, false, ""},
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
