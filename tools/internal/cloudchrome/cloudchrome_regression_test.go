package cloudchrome

import (
	"archive/tar"
	"bytes"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func TestChromeDirsDetectsProfilePathContainingSkipSubstring(t *testing.T) {
	profilePath := "/home/me/cloud-chrome/profile"
	proc := makeFakeProc(t, map[string][]string{
		"201": {"/opt/google/chrome/chrome", "--user-data-dir=" + profilePath},
		"202": {"/opt/google/chrome/chrome", "--user-data-dir", "/home/me/chrome-session.sh/profile"},
		"203": {"bash", "/repo/scripts/cloud-agent-chrome.sh", "status"},
		"204": {"/usr/local/bin/slo-tool", "cloud-chrome", "status"},
	})
	dirs, err := ChromeDirs(proc)
	if err != nil {
		t.Fatalf("ChromeDirs: %v", err)
	}
	want := []string{"/home/me/chrome-session.sh/profile", profilePath}
	if !slices.Equal(dirs, want) {
		t.Fatalf("dirs = %v, want %v", dirs, want)
	}
	running, err := ChromeRunningIn(proc, profilePath)
	if err != nil || !running {
		t.Fatalf("expected ChromeRunningIn=true for %s, got running=%v err=%v", profilePath, running, err)
	}
}

func TestImportProfileRejectsFinalComponentSymlink(t *testing.T) {
	tmp := t.TempDir()
	outside := filepath.Join(tmp, "outside.txt")
	if err := os.WriteFile(outside, []byte("keep-me\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	profile := filepath.Join(tmp, "profile")
	if err := os.MkdirAll(filepath.Join(profile, "Default"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(profile, "Default", "Cookies")); err != nil {
		t.Fatal(err)
	}

	tarball := filepath.Join(tmp, "session.tgz")
	writeCustomTarball(t, tarball, []tarEntrySpec{
		{name: "session/", kind: tar.TypeDir},
		{name: "session/Default/", kind: tar.TypeDir},
		{name: "session/Default/Cookies", kind: tar.TypeReg, content: []byte("pwned\n")},
	})

	err := ImportProfile(tarball, profile)
	if err == nil || !strings.Contains(err.Error(), "symlinked profile path") {
		t.Fatalf("expected symlink rejection, got %v", err)
	}
	got, err := os.ReadFile(outside)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "keep-me\n" {
		t.Fatalf("outside target was modified: %q", string(got))
	}
}

func TestImportProfileOversizedMemberLeavesExistingProfileIntact(t *testing.T) {
	origMember := maxArchiveMemberBytes
	origTotal := maxArchiveTotalBytes
	maxArchiveMemberBytes = 32
	maxArchiveTotalBytes = 64
	t.Cleanup(func() {
		maxArchiveMemberBytes = origMember
		maxArchiveTotalBytes = origTotal
	})

	tmp := t.TempDir()
	profile := filepath.Join(tmp, "profile")
	cookiesPath := filepath.Join(profile, "Default", "Cookies")
	if err := os.MkdirAll(filepath.Dir(cookiesPath), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(cookiesPath, []byte("original-cookie\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	tarball := filepath.Join(tmp, "partial.tgz")
	writeCustomTarball(t, tarball, []tarEntrySpec{
		{name: "session/", kind: tar.TypeDir},
		{name: "session/Default/", kind: tar.TypeDir},
		{name: "session/Default/Cookies", kind: tar.TypeReg, content: []byte("overwritten\n")},
		{name: "session/Default/Huge", kind: tar.TypeReg, content: bytes.Repeat([]byte("A"), 48)},
	})

	err := ImportProfile(tarball, profile)
	if err == nil || !strings.Contains(err.Error(), "exceeds maximum size") {
		t.Fatalf("expected oversized member error, got %v", err)
	}
	got, err := os.ReadFile(cookiesPath)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "original-cookie\n" {
		t.Fatalf("existing Cookies file was overwritten by rejected archive: %q", string(got))
	}
}

func TestCmdInitExportsFallbackChromeBinInEnvFile(t *testing.T) {
	proc := makeFakeProc(t, nil)
	cfg := makeTestCfg(t, proc)
	cfg.ChromeBin = ""
	var stdout, stderr bytes.Buffer
	if rc := Run(cfg, []string{"init"}, &stdout, &stderr); rc != 0 {
		t.Fatalf("init rc=%d stderr=%s", rc, stderr.String())
	}
	envRaw, err := os.ReadFile(cfg.EnvFile)
	if err != nil {
		t.Fatal(err)
	}
	wantLine := `export CHEF_CHROME_BIN="/usr/bin/google-chrome-stable"`
	if !strings.Contains(string(envRaw), wantLine) {
		t.Fatalf("envfile missing fallback CHEF_CHROME_BIN:\n%s", string(envRaw))
	}
}
