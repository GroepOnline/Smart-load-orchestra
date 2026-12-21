package semvertool

import (
	"errors"
	"testing"
)

func TestComputeNextStripsPrereleaseAndAppliesOverride(t *testing.T) {
	t.Parallel()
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
		{"v1.2.3-rc.1", []string{"feat: add capability"}, "", "v1.3.0"},
		{"v1.2.3", []string{"feat: add capability"}, "", "v1.3.0"},
		{"v1.2.3", []string{"fix: repair"}, "", "v1.2.4"},
		{"v1.2.3", []string{"feat!: replace API"}, "", "v2.0.0"},
		{"v0.2.3", []string{"fix!: replace API"}, "", "v0.3.0"},
		{"v0.3.0-m4+build.7", []string{"fix: repair"}, "", "v0.3.1"},
		{"v0.3.0-m4+001", []string{"fix: repair"}, "", "v0.3.1"},
		{"v0.3.0-0", []string{"fix: repair"}, "", "v0.3.1"},
		{"v0.3.0-01a", []string{"fix: repair"}, "", "v0.3.1"},
		{"0.3.0-m4", []string{"fix: repair"}, "", "v0.3.1"},
		{"v0.3.0-m4", []string{"fix: repair"}, "m4", "v0.3.1-m4"},
		{"v0.3.0-m4", []string{"feat: add capability"}, "m4", "v0.4.0-m4"},
		{"v0.3.0-m4", []string{"feat(core)!: replace API"}, "m5", "v0.4.0-m5"},
		{"v0.3.0-m4+build.7", []string{"fix: repair"}, "m5", "v0.3.1-m5"},
		{"v1.2.3-rc.1", []string{"fix: repair"}, "rc.2", "v1.2.4-rc.2"},
	}
	for _, tc := range cases {
		got, err := ComputeNext(tc.latest, tc.messages, tc.override)
		if err != nil {
			t.Fatalf("ComputeNext(%q, %v, %q) error: %v", tc.latest, tc.messages, tc.override, err)
		}
		if got != tc.want {
			t.Errorf("ComputeNext(%q, %v, %q) = %q, want %q", tc.latest, tc.messages, tc.override, got, tc.want)
		}
	}
}

func TestComputeNextCaseInsensitiveTypes(t *testing.T) {
	t.Parallel()
	cases := []struct {
		msg  string
		want string
	}{
		{"FEAT(api)!: replace API", "v2.0.0"},
		{"Feat: add capability", "v1.3.0"},
		{"FEAT(ui): add panel", "v1.3.0"},
		{"FIX: repair bug", "v1.2.4"},
		{"CHORE!: drop legacy config", "v2.0.0"},
		{"docs: describe BREAKING CHANGE policy", "v1.2.4"},
	}
	for _, tc := range cases {
		got, err := ComputeNext("v1.2.3", []string{tc.msg}, "")
		if err != nil {
			t.Fatalf("ComputeNext(%q) error: %v", tc.msg, err)
		}
		if got != tc.want {
			t.Errorf("ComputeNext(%q) = %q, want %q", tc.msg, got, tc.want)
		}
	}
}

func TestComputeNextBreakingFooterParsing(t *testing.T) {
	t.Parallel()
	nonBreaking := []string{
		"docs: add example\n\nExample:\nBREAKING CHANGE: just an example",
		"docs: add example\nExample:\nBREAKING CHANGE: just an example",
		"docs: add example\nBREAKING CHANGE: quoted in body\n\nMore body text.",
		"docs: add example\n\nBREAKING CHANGE: quoted in body\n\nMore body text.",
		"docs: add example\n\nBREAKING CHANGE: quoted in body\n\nMore body text.\n\nSigned-off-by: Bob <bob@example.com>",
		"docs: add example\n\nHere is a sample:\nBREAKING-CHANGE: sample only",
		"fix: repair\n\nRefs #42\nNot a trailer line\nBREAKING CHANGE: not a footer",
		"fix: repair\n\nRefs #42\n  BREAKING CHANGE: indented continuation",
		"fix: repair\n\n  BREAKING CHANGE: indented first line",
		"fix: repair\n  BREAKING CHANGE: indented under subject",
	}
	for _, msg := range nonBreaking {
		got, err := ComputeNext("v1.2.3", []string{msg}, "")
		if err != nil {
			t.Fatalf("ComputeNext error: %v", err)
		}
		if got != "v1.2.4" {
			t.Errorf("non-breaking msg %q -> %q, want v1.2.4", msg, got)
		}
	}

	realFooters := []string{
		"fix: repair\nBREAKING CHANGE: drop old endpoint",
		"fix: repair\nBREAKING-CHANGE: drop old endpoint",
		"fix: repair\nRefs #42\nBREAKING CHANGE: drop old endpoint",
		"fix: repair\nBREAKING CHANGE: drop old endpoint\n\nSigned-off-by: Bob <bob@example.com>",
		"fix: repair\n\nBody text.\n\nBREAKING CHANGE: drop old endpoint",
		"fix: repair\n\nBody text.\n\nBREAKING-CHANGE: drop old endpoint",
		"fix: repair\n\nBody text.\n\nRefs #42\nBREAKING CHANGE: drop old endpoint",
		"fix: repair\n\nBREAKING CHANGE: drop old endpoint\nReviewed-by: Alice",
		"fix: repair\n\nBody text.\n\nBREAKING CHANGE: drop old endpoint\n\nCo-authored-by: Alice <alice@example.com>",
		"fix: repair\n\nBREAKING-CHANGE: drop old endpoint\n  with indented continuation\n\nSigned-off-by: Bob <bob@example.com>",
		"fix: repair\n\nBREAKING CHANGE: remove endpoint\nUse /v2 instead.",
		"fix: repair\r\n\r\nRefs #42\r\nBREAKING CHANGE: remove endpoint\r\nUse /v2 instead.\r\n\r\nSigned-off-by: Bob <bob@example.com>",
	}
	for _, msg := range realFooters {
		got, err := ComputeNext("v1.2.3", []string{msg}, "")
		if err != nil {
			t.Fatalf("ComputeNext error: %v", err)
		}
		if got != "v2.0.0" {
			t.Errorf("breaking footer msg %q -> %q, want v2.0.0", msg, got)
		}
	}
}

func TestComputeNextEmptyAndInvalidBaseline(t *testing.T) {
	t.Parallel()
	if got, err := ComputeNext("v0.3.0-m4", nil, ""); err != nil || got != "" {
		t.Errorf("empty history = (%q, %v), want (\"\", nil)", got, err)
	}
	if got, err := ComputeNext("v0.3.0-m4", []string{"", "  "}, ""); err != nil || got != "" {
		t.Errorf("blank history = (%q, %v), want (\"\", nil)", got, err)
	}
	if got, err := ComputeNext("v0.3.0-m4", []string{"Merge pull request #1"}, "m4"); err != nil || got != "v0.3.1-m4" {
		t.Errorf("non-conventional = (%q, %v), want (v0.3.1-m4, nil)", got, err)
	}

	invalidTags := []string{
		"not-semver",
		"v1.2.3-01",
		"v1.2.3-00",
		"v1.2.3-rc.01",
		"v1.2.3-alpha.007",
		"v9223372036854775808.1.2",
		"v1.9223372036854775808.2",
		"v1.2.9223372036854775808",
	}
	for _, bad := range invalidTags {
		_, err := ComputeNext(bad, []string{"fix: repair"}, "")
		var invalidErr *InvalidSemVerError
		if !errors.As(err, &invalidErr) {
			t.Errorf("ComputeNext(%q) err = %v, want InvalidSemVerError", bad, err)
		}
	}
}

func TestIsHighestStable(t *testing.T) {
	t.Parallel()
	cases := []struct {
		version string
		tags    []string
		want    bool
	}{
		{"1.2.3", []string{"v1.0.0", "v1.2.2", "v1.2.3", "v2.0.0-rc.1"}, true},
		{"1.2.3", []string{"v1.2.4"}, false},
		{"1.2.3", []string{"v1.3.0"}, false},
		{"1.2.3", []string{"v2.0.0"}, false},
		{"1.2.3-m4", []string{"v0.1.0"}, false},
		{"1.2.3+build.1", []string{"v1.2.2", "v1.2.3"}, true},
		{"not-a-version", []string{"v1.0.0"}, false},
		{"1.0.0", []string{"v9223372036854775808.0.0"}, false},
		{"1.2.3", []string{"v9223372036854775808.0.0"}, false},
		{"9223372036854775808.0.0", []string{"v9223372036854775809.0.0"}, false},
		{"9223372036854775809.0.0", []string{"v9223372036854775808.0.0"}, true},
		{"1.9223372036854775808.0", []string{"v1.0.0"}, true},
		{"1.0.9223372036854775808", []string{"v1.0.0"}, true},
		{"1.0.9223372036854775808", []string{"v1.0.9223372036854775809"}, false},
		{"1.0.9223372036854775808", []string{"v1.0.10000000000000000000"}, false},
	}
	for _, tc := range cases {
		if got := IsHighestStable(tc.version, tc.tags); got != tc.want {
			t.Errorf("IsHighestStable(%q, %v) = %v, want %v", tc.version, tc.tags, got, tc.want)
		}
	}
}
