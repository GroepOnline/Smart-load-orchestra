//go:build linux

package runtime

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestParseCgroupLeafPID(t *testing.T) {
	cases := []struct {
		name    string
		wantPID int
		wantOK  bool
	}{
		{"att-att_01-4242-1", 4242, true},
		{"att-my-hyphenated-attempt-99999-12", 99999, true},
		{"probe-1234-1", 0, false},
		{"att-onlyid", 0, false},
		{"att-id-0-1", 0, false},
		{"att-id-123-0", 0, false},
		{"att-id-notapid-1", 0, false},
		{"att--123-1", 0, false},
		{"unrelated", 0, false},
	}
	for _, tc := range cases {
		pid, ok := parseCgroupLeafPID(tc.name)
		if ok != tc.wantOK || pid != tc.wantPID {
			t.Errorf("parseCgroupLeafPID(%q) = (%d, %v), want (%d, %v)", tc.name, pid, ok, tc.wantPID, tc.wantOK)
		}
	}
}

func TestCgroupSweepOrphanLeavesReapsDeadAndSkipsLiveAndSymlinks(t *testing.T) {
	root := newFakeCgroupV2Root(t)
	mgr, err := newCgroupV2ManagerForTest(CgroupV2Config{Root: root, DefaultPidsMax: 64})
	if err != nil {
		t.Fatal(err)
	}
	mgr.pidAlive = func(pid int) bool { return pid == 55000 }

	deadLeaf1 := filepath.Join(root, "att-attempt_dead-51001-1")
	deadLeaf2 := filepath.Join(root, "att-my-hyphen-att-51002-7")
	liveLeaf := filepath.Join(root, "att-attempt_live-55000-2")
	unrelatedDir := filepath.Join(root, "user.slice")
	outsideTarget := filepath.Join(t.TempDir(), "outside-cgroup")
	symlinkLeaf := filepath.Join(root, "att-symlink-51003-1")

	for _, dir := range []string{deadLeaf1, deadLeaf2, liveLeaf, unrelatedDir, outsideTarget} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Symlink(outsideTarget, symlinkLeaf); err != nil {
		t.Fatal(err)
	}

	report, err := mgr.SweepOrphanLeaves()
	if err != nil {
		t.Fatalf("SweepOrphanLeaves unexpected error: %v", err)
	}
	if report.Reaped != 2 {
		t.Fatalf("reaped=%d, want 2", report.Reaped)
	}
	if report.Skipped != 1 {
		t.Fatalf("skipped=%d, want 1", report.Skipped)
	}
	if report.Failed != 0 {
		t.Fatalf("failed=%d, want 0", report.Failed)
	}
	for _, removed := range []string{deadLeaf1, deadLeaf2} {
		if _, statErr := os.Stat(removed); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("expected dead leaf %q to be removed, stat err=%v", removed, statErr)
		}
	}
	for _, preserved := range []string{liveLeaf, unrelatedDir, outsideTarget} {
		if _, statErr := os.Stat(preserved); statErr != nil {
			t.Fatalf("expected %q to be preserved, stat err=%v", preserved, statErr)
		}
	}
}

func TestCgroupSweepOrphanLeavesInvokesKillAndSurfacesError(t *testing.T) {
	root := newFakeCgroupV2Root(t)
	mgr, err := newCgroupV2ManagerForTest(CgroupV2Config{Root: root})
	if err != nil {
		t.Fatal(err)
	}
	mgr.pidAlive = func(int) bool { return false }

	// In a regular temp filesystem, a non-empty directory cannot be removed by
	// os.Remove, which lets us assert both that CgroupLeaf.Kill wrote "1" to
	// cgroup.kill and that the removal error is counted in Failed.
	stuckLeaf := filepath.Join(root, "att-stuck-51009-3")
	if err := os.MkdirAll(stuckLeaf, 0o700); err != nil {
		t.Fatal(err)
	}
	killFile := filepath.Join(stuckLeaf, "cgroup.kill")
	if err := os.WriteFile(killFile, nil, 0o600); err != nil {
		t.Fatal(err)
	}

	report, err := mgr.SweepOrphanLeaves()
	if err == nil {
		t.Fatal("expected error for non-empty fake cgroup leaf")
	}
	if report.Failed != 1 || report.Reaped != 0 {
		t.Fatalf("report=%+v, want Failed=1 Reaped=0", report)
	}
	raw, readErr := os.ReadFile(killFile)
	if readErr != nil || strings.TrimSpace(string(raw)) != "1" {
		t.Fatalf("cgroup.kill=%q err=%v, want \"1\"", string(raw), readErr)
	}
}
