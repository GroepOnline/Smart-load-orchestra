package main

import (
	"bytes"
	"fmt"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"go.yaml.in/yaml/v3"
)

func TestComputeNextBumpsAndOverrides(t *testing.T) {
	cases := []struct {
		latest   string
		messages []string
		override string
		want     string
	}{
		{"v0.3.0-m4", []string{"fix: repair"}, "", "v0.3.1"},
		{"v0.3.0-m4", []string{"feat: add capability"}, "", "v0.4.0"},
		{"v0.3.0-m4", []string{"feat(core)!: replace API"}, "", "v0.4.0"},
		{"v0.3.0-m4", []string{"chore: maintenance"}, "", "v0.3.1"},
		{"v0.3.0-m4", []string{"fix: repair\n\nBREAKING CHANGE: drop old endpoint"}, "", "v0.4.0"},
		{"v1.2.3-rc.1", []string{"fix: repair"}, "", "v1.2.4"},
		{"v1.2.3", []string{"feat: add capability"}, "", "v1.3.0"},
		{"v1.2.3", []string{"feat!: replace API"}, "", "v2.0.0"},
		{"v0.2.3", []string{"fix!: replace API"}, "", "v0.3.0"},
		{"v0.3.0-m4+build.7", []string{"fix: repair"}, "", "v0.3.1"},
		{"v0.3.0-01a", []string{"fix: repair"}, "", "v0.3.1"},
		{"v0.3.0-m4", []string{"fix: repair"}, "m4", "v0.3.1-m4"},
		{"v0.3.0-m4", []string{"feat: add capability"}, "m4", "v0.4.0-m4"},
		{"v0.3.0-m4", []string{"feat(core)!: replace API"}, "m5", "v0.4.0-m5"},
		{"v1.2.3", []string{"FEAT(api)!: replace API"}, "", "v2.0.0"},
		{"v1.2.3", []string{"Feat: add capability"}, "", "v1.3.0"},
		{"v0.3.0-m4", []string{"docs: describe BREAKING CHANGE policy"}, "m4", "v0.3.1-m4"},
		{"v0.3.0-m4", nil, "", ""},
		{"v0.3.0-m4", []string{"", "  "}, "", ""},
		{"v0.3.0-m4", []string{"Merge pull request #1"}, "m4", "v0.3.1-m4"},
	}
	for _, tc := range cases {
		got, err := computeNext(tc.latest, tc.messages, tc.override)
		if err != nil {
			t.Fatalf("computeNext(%q, %q): %v", tc.latest, tc.messages, err)
		}
		if got != tc.want {
			t.Fatalf("computeNext(%q, %q, %q) = %q, want %q", tc.latest, tc.messages, tc.override, got, tc.want)
		}
	}
}

func TestBreakingFooterParsing(t *testing.T) {
	nonBreaking := []string{
		"docs: add example\n\nExample:\nBREAKING CHANGE: just an example",
		"docs: add example\nExample:\nBREAKING CHANGE: just an example",
		"docs: add example\nBREAKING CHANGE: quoted in body\n\nMore body text.",
		"docs: add example\n\nBREAKING CHANGE: quoted in body\n\nMore body text.\n\nSigned-off-by: Bob <bob@example.com>",
		"fix: repair\n\nRefs #42\nNot a trailer line\nBREAKING CHANGE: not a footer",
		"fix: repair\n\nRefs #42\n  BREAKING CHANGE: indented continuation",
		"fix: repair\n\n  BREAKING CHANGE: indented first line",
		"fix: repair\n  BREAKING CHANGE: indented under subject",
	}
	for _, msg := range nonBreaking {
		got, err := computeNext("v1.2.3", []string{msg}, "")
		if err != nil || got != "v1.2.4" {
			t.Fatalf("non-breaking %q -> %q (%v), want v1.2.4", msg, got, err)
		}
	}

	realFooters := []string{
		"fix: repair\nBREAKING CHANGE: drop old endpoint",
		"fix: repair\nBREAKING-CHANGE: drop old endpoint",
		"fix: repair\nRefs #42\nBREAKING CHANGE: drop old endpoint",
		"fix: repair\nBREAKING CHANGE: drop old endpoint\n\nSigned-off-by: Bob <bob@example.com>",
		"fix: repair\n\nBody text.\n\nBREAKING CHANGE: drop old endpoint",
		"fix: repair\n\nBREAKING CHANGE: remove endpoint\nUse /v2 instead.",
		"fix: repair\n\nRefs #42\nBREAKING CHANGE: remove endpoint\nUse /v2 instead.\n\nSigned-off-by: Bob <bob@example.com>",
	}
	for _, msg := range realFooters {
		got, err := computeNext("v1.2.3", []string{msg}, "")
		if err != nil || got != "v2.0.0" {
			t.Fatalf("breaking %q -> %q (%v), want v2.0.0", msg, got, err)
		}
	}
}

func TestInvalidBaselineTags(t *testing.T) {
	for _, bad := range []string{"not-semver", "v1.2.3-01", "v1.2.3-00", "v1.2.3-rc.01", "v1.2.3-alpha.007"} {
		if _, err := computeNext(bad, []string{"fix: repair"}, ""); err == nil {
			t.Fatalf("expected error for invalid tag %q", bad)
		}
	}
}

func TestRunCLI(t *testing.T) {
	var out, errOut bytes.Buffer
	code := run([]string{"--latest-tag", "v0.3.0-m4", "--prerelease", "m5"}, strings.NewReader("feat: add capability\n"), &out, &errOut)
	if code != 0 || strings.TrimSpace(out.String()) != "v0.4.0-m5" {
		t.Fatalf("subject mode: code=%d out=%q err=%q", code, out.String(), errOut.String())
	}

	out.Reset()
	errOut.Reset()
	code = run(
		[]string{"--latest-tag", "v0.3.0-m4", "--prerelease", "m4", "--full-messages"},
		strings.NewReader("fix: repair\n\nBREAKING CHANGE: drop old endpoint\x00"),
		&out,
		&errOut,
	)
	if code != 0 || strings.TrimSpace(out.String()) != "v0.4.0-m4" {
		t.Fatalf("full-messages mode: code=%d out=%q err=%q", code, out.String(), errOut.String())
	}

	if code := run([]string{"--latest-tag", "bad"}, strings.NewReader("fix: x\n"), &out, &errOut); code != 2 {
		t.Fatalf("bad tag: code=%d want 2", code)
	}
	if code := run(nil, strings.NewReader(""), &out, &errOut); code != 2 {
		t.Fatalf("missing flag: code=%d want 2", code)
	}
}

func TestAutoTagWorkflowShellSyntaxAndPermissions(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "..", ".github", "workflows", "auto-tag.yml"))
	if err != nil {
		t.Fatal(err)
	}
	var doc map[string]any
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	job := doc["jobs"].(map[string]any)["auto-tag"].(map[string]any)
	for _, s := range job["steps"].([]any) {
		step := s.(map[string]any)
		script, ok := step["run"].(string)
		if !ok {
			continue
		}
		tmp := filepath.Join(t.TempDir(), "step.sh")
		if err := os.WriteFile(tmp, []byte(script), 0o600); err != nil {
			t.Fatal(err)
		}
		if out, err := exec.Command("bash", "-n", tmp).CombinedOutput(); err != nil {
			t.Fatalf("step %v bash -n failed: %v\n%s", step["name"], err, out)
		}
	}
}

func TestSemverOverflowRejected(t *testing.T) {
	tooBig := "99999999999999999999999999999"
	for _, tag := range []string{
		"v" + tooBig + ".0.0",
		"v1." + tooBig + ".0",
		"v1.0." + tooBig,
	} {
		if _, err := computeNext(tag, []string{"fix: x"}, ""); err == nil {
			t.Fatalf("expected overflow error for %s", tag)
		}
	}
	maxStr := fmt.Sprintf("%d", math.MaxInt)
	cases := []struct {
		tag string
		msg string
	}{
		{"v" + maxStr + ".0.0", "feat!: break"},
		{"v0." + maxStr + ".0", "feat!: break"},
		{"v1." + maxStr + ".0", "feat: add"},
		{"v1.2." + maxStr, "fix: patch"},
	}
	for _, tc := range cases {
		if _, err := computeNext(tc.tag, []string{tc.msg}, ""); err == nil {
			t.Fatalf("expected bump overflow error for %s with %q", tc.tag, tc.msg)
		}
	}
}
