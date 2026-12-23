package cloudchrome

import (
	"archive/tar"
	"bytes"
	"os"
	"os/exec"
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
	wantLine := `export CHEF_CHROME_BIN='/usr/bin/google-chrome-stable'`
	if !strings.Contains(string(envRaw), wantLine) {
		t.Fatalf("envfile missing fallback CHEF_CHROME_BIN:\n%s", string(envRaw))
	}
}

func TestCmdInitShellQuotesChromeBinAndProfile(t *testing.T) {
	proc := makeFakeProc(t, nil)
	cfg := makeTestCfg(t, proc)
	tmp := t.TempDir()
	marker := filepath.Join(tmp, "injected")
	cfg.ChromeBin = "/nonexistent/chrome; touch " + marker
	cfg.Profile = filepath.Join(tmp, "prof's $(touch "+marker+")")

	var stdout, stderr bytes.Buffer
	if rc := Run(cfg, []string{"init"}, &stdout, &stderr); rc != 0 {
		t.Fatalf("init rc=%d stderr=%s", rc, stderr.String())
	}

	// Executing the wrapper must not trigger shell command injection.
	_ = exec.Command("bash", cfg.Wrapper).Run()
	if _, err := os.Stat(marker); !os.IsNotExist(err) {
		t.Fatalf("command injection executed via wrapper: %s exists", marker)
	}

	// Sourcing the env file must preserve literal values without command substitution.
	out, err := exec.Command("bash", "-c", `. "$1" && printf '%s\n%s' "$CHEF_CHROME_BIN" "$CHEF_CHROME_USER_DATA_DIR"`, "_", cfg.EnvFile).CombinedOutput()
	if err != nil {
		t.Fatalf("source envfile failed: %v\n%s", err, string(out))
	}
	if _, err := os.Stat(marker); !os.IsNotExist(err) {
		t.Fatalf("command injection executed via envfile: %s exists", marker)
	}
	want := cfg.ChromeBin + "\n" + cfg.Profile
	if string(out) != want {
		t.Fatalf("sourced env = %q, want %q", string(out), want)
	}

	// Control characters like newlines are rejected up front.
	cfgBad := makeTestCfg(t, proc)
	cfgBad.ChromeBin = "/usr/bin/google-chrome\ntouch " + marker
	stderr.Reset()
	if rc := Run(cfgBad, []string{"init"}, &stdout, &stderr); rc == 0 {
		t.Fatalf("expected init to reject newline in ChromeBin")
	}
}

func TestImportProfileTypeConflictLeavesExistingProfileIntact(t *testing.T) {
	tmp := t.TempDir()
	profile := filepath.Join(tmp, "profile")
	prefsPath := filepath.Join(profile, "Default", "Preferences")
	cookiesPath := filepath.Join(profile, "Default", "Cookies")
	if err := os.MkdirAll(filepath.Dir(prefsPath), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(prefsPath, []byte("orig-prefs\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(cookiesPath, []byte("orig-cookies\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	// Archive replaces Preferences first, then has a directory colliding with existing file Cookies.
	tarball := filepath.Join(tmp, "conflict.tgz")
	writeCustomTarball(t, tarball, []tarEntrySpec{
		{name: "session/", kind: tar.TypeDir},
		{name: "session/Default/", kind: tar.TypeDir},
		{name: "session/Default/Preferences", kind: tar.TypeReg, content: []byte("overwritten\n")},
		{name: "session/Default/Cookies/", kind: tar.TypeDir},
	})

	err := ImportProfile(tarball, profile)
	if err == nil || !strings.Contains(err.Error(), "profile path is not a directory") {
		t.Fatalf("expected type conflict rejection, got %v", err)
	}
	got, err := os.ReadFile(prefsPath)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "orig-prefs\n" {
		t.Fatalf("existing Preferences was overwritten despite failed import: %q", string(got))
	}
}

func TestImportProfileAllowsDoubleDotInFilename(t *testing.T) {
	tmp := t.TempDir()
	profile := filepath.Join(tmp, "profile")
	tarball := filepath.Join(tmp, "dots.tgz")
	writeCustomTarball(t, tarball, []tarEntrySpec{
		{name: "session/", kind: tar.TypeDir},
		{name: "session/Default/", kind: tar.TypeDir},
		{name: "session/Default/prefs..bak", kind: tar.TypeReg, content: []byte("backup-ok\n")},
	})

	if err := ImportProfile(tarball, profile); err != nil {
		t.Fatalf("expected filename with '..' substring to import cleanly, got: %v", err)
	}
	got, err := os.ReadFile(filepath.Join(profile, "Default", "prefs..bak"))
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "backup-ok\n" {
		t.Fatalf("restored content = %q, want %q", string(got), "backup-ok\n")
	}
}

func TestCloudAgentChromeShimFallsBackToPathWhenGoBuildFails(t *testing.T) {
	root, err := filepath.Abs("../../..")
	if err != nil {
		t.Fatal(err)
	}
	fakeBinDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(fakeBinDir, "go"), []byte("#!/bin/sh\nexit 1\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(fakeBinDir, "slo-tool"), []byte("#!/bin/sh\necho CHROME_PATH_FALLBACK_OK\nexit 0\n"), 0o755); err != nil {
		t.Fatal(err)
	}

	cmd := exec.Command("bash", filepath.Join(root, "scripts", "cloud-agent-chrome.sh"), "wrapper")
	cmd.Dir = root
	var env []string
	for _, entry := range os.Environ() {
		if strings.HasPrefix(entry, "SLO_TOOL_BIN=") {
			continue
		}
		if strings.HasPrefix(entry, "PATH=") {
			env = append(env, "PATH="+fakeBinDir+":"+strings.TrimPrefix(entry, "PATH="))
			continue
		}
		env = append(env, entry)
	}
	cmd.Env = env
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("expected PATH fallback when go build fails, got %v:\n%s", err, string(out))
	}
	if !strings.Contains(string(out), "CHROME_PATH_FALLBACK_OK") {
		t.Fatalf("expected PATH fallback output, got:\n%s", string(out))
	}
}
