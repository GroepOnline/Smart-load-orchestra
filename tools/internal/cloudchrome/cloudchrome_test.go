package cloudchrome

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

func makeFakeProc(t *testing.T, procs map[string][]string) string {
	t.Helper()
	root := t.TempDir()
	for pid, argv := range procs {
		pidDir := filepath.Join(root, pid)
		if err := os.MkdirAll(pidDir, 0o755); err != nil {
			t.Fatal(err)
		}
		var buf bytes.Buffer
		for _, a := range argv {
			buf.WriteString(a)
			buf.WriteByte(0)
		}
		if err := os.WriteFile(filepath.Join(pidDir, "cmdline"), buf.Bytes(), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return root
}

func makeTestCfg(t *testing.T, procRoot string) Config {
	t.Helper()
	tmp := t.TempDir()
	profile := filepath.Join(tmp, "profile")
	if err := os.MkdirAll(filepath.Join(profile, "Default"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(profile, "Default", "Cookies"), []byte("cookie-data\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	return Config{
		Profile:       profile,
		DefaultChrome: filepath.Join(tmp, "default-chrome"),
		ExportDir:     filepath.Join(tmp, "exports"),
		Wrapper:       filepath.Join(tmp, "bin", "chef-chrome"),
		EnvFile:       filepath.Join(tmp, "chef-chrome.env"),
		ChromeBin:     "/usr/bin/google-chrome",
		ProcRoot:      procRoot,
		Now:           func() time.Time { return time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC) },
	}
}

type tarEntrySpec struct {
	name    string
	kind    byte
	content []byte
	link    string
}

func writeCustomTarball(t *testing.T, path string, entries []tarEntrySpec) {
	t.Helper()
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	gz := gzip.NewWriter(f)
	tw := tar.NewWriter(gz)
	for _, e := range entries {
		hdr := &tar.Header{Name: e.name, Typeflag: e.kind, Mode: 0o644}
		if e.kind == tar.TypeDir {
			hdr.Mode = 0o700
		}
		if e.kind == tar.TypeSymlink {
			hdr.Linkname = e.link
		}
		if e.kind == tar.TypeReg {
			hdr.Size = int64(len(e.content))
		}
		if err := tw.WriteHeader(hdr); err != nil {
			t.Fatal(err)
		}
		if e.kind == tar.TypeReg && len(e.content) > 0 {
			if _, err := tw.Write(e.content); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := gz.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestChromeDirsAndRunningIn(t *testing.T) {
	proc := makeFakeProc(t, map[string][]string{
		"101":  {"/opt/google/chrome/chrome", "--user-data-dir=/tmp/my profile"},
		"102":  {"google-chrome", "--user-data-dir=/tmp/second"},
		"103":  {"bash", "cloud-agent-chrome.sh", "--user-data-dir=/tmp/ignored"},
		"104":  {"python3", "app.py", "--user-data-dir=/tmp/other-app"},
		"self": {"chrome", "--user-data-dir=/tmp/non-digit"},
	})
	dirs, err := ChromeDirs(proc)
	if err != nil {
		t.Fatalf("ChromeDirs: %v", err)
	}
	want := []string{"/tmp/my profile", "/tmp/second"}
	if !slices.Equal(dirs, want) {
		t.Fatalf("dirs = %v, want %v", dirs, want)
	}
	running, err := ChromeRunningIn(proc, "/tmp/my profile")
	if err != nil || !running {
		t.Fatalf("expected running=true, got %v err=%v", running, err)
	}
	running, err = ChromeRunningIn(proc, "/tmp/other")
	if err != nil || running {
		t.Fatalf("expected running=false, got %v err=%v", running, err)
	}
	if _, err := ChromeRunningIn(filepath.Join(proc, "nonexistent"), "/tmp/other"); err == nil {
		t.Fatal("expected fail-closed error when procRoot is missing")
	}
}

func TestInitStatusLocateWrapper(t *testing.T) {
	proc := makeFakeProc(t, map[string][]string{
		"200": {"chromium", "--user-data-dir=/tmp/active profile"},
	})
	cfg := makeTestCfg(t, proc)

	var out, errBuf bytes.Buffer
	if rc := Run(cfg, []string{"init"}, &out, &errBuf); rc != 0 {
		t.Fatalf("init rc=%d stderr=%s", rc, errBuf.String())
	}
	if _, err := os.Stat(cfg.Wrapper); err != nil {
		t.Fatalf("wrapper missing: %v", err)
	}
	if _, err := os.Stat(cfg.EnvFile); err != nil {
		t.Fatalf("envfile missing: %v", err)
	}

	out.Reset()
	errBuf.Reset()
	if rc := Run(cfg, []string{"wrapper"}, &out, &errBuf); rc != 0 || strings.TrimSpace(out.String()) != cfg.Wrapper {
		t.Fatalf("wrapper rc=%d out=%q", rc, out.String())
	}

	out.Reset()
	if rc := Run(cfg, []string{"status", "--json"}, &out, &errBuf); rc != 0 {
		t.Fatalf("status --json rc=%d stderr=%s", rc, errBuf.String())
	}
	var st statusPayload
	if err := json.Unmarshal(out.Bytes(), &st); err != nil || !st.Exists || !st.CookiesDB || st.Bytes <= 0 {
		t.Fatalf("unexpected status: %+v err=%v", st, err)
	}

	out.Reset()
	if rc := Run(cfg, []string{"status"}, &out, &errBuf); rc != 0 || !strings.Contains(out.String(), "cookies=1") {
		t.Fatalf("status text rc=%d out=%q", rc, out.String())
	}

	out.Reset()
	if rc := Run(cfg, []string{"locate", "--json"}, &out, &errBuf); rc != 0 {
		t.Fatalf("locate --json rc=%d", rc)
	}
	if !strings.Contains(out.String(), "/tmp/active profile") {
		t.Fatalf("locate json missing profile: %s", out.String())
	}

	out.Reset()
	if rc := Run(cfg, []string{"locate"}, &out, &errBuf); rc != 0 || !strings.Contains(out.String(), "/tmp/active profile") {
		t.Fatalf("locate text rc=%d out=%q", rc, out.String())
	}

	// Empty proc locate text mode logs info.
	cfgEmpty := makeTestCfg(t, makeFakeProc(t, nil))
	out.Reset()
	errBuf.Reset()
	if rc := Run(cfgEmpty, []string{"locate"}, &out, &errBuf); rc != 0 || !strings.Contains(errBuf.String(), "no running chrome") {
		t.Fatalf("empty locate rc=%d stderr=%q", rc, errBuf.String())
	}
}

func TestExportImportAndSecurityGuards(t *testing.T) {
	proc := makeFakeProc(t, nil)
	cfg := makeTestCfg(t, proc)

	// Add excluded cache and log files to verify exclusion during export.
	if err := os.MkdirAll(filepath.Join(cfg.Profile, "Cache"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(cfg.Profile, "Cache", "blob"), []byte("ignore"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(cfg.Profile, "debug.log"), []byte("ignore"), 0o600); err != nil {
		t.Fatal(err)
	}

	var out, errBuf bytes.Buffer
	if rc := Run(cfg, []string{"export"}, &out, &errBuf); rc == 0 || !strings.Contains(errBuf.String(), "--yes") {
		t.Fatalf("expected --yes error, rc=%d stderr=%q", rc, errBuf.String())
	}
	errBuf.Reset()
	if rc := Run(cfg, []string{"export", "--from-running", "--yes"}, &out, &errBuf); rc == 0 || !strings.Contains(errBuf.String(), "--from-running") {
		t.Fatalf("expected --from-running error, rc=%d stderr=%q", rc, errBuf.String())
	}
	errBuf.Reset()
	if rc := Run(cfg, []string{"export", "--yes"}, &out, &errBuf); rc != 0 {
		t.Fatalf("export rc=%d stderr=%s", rc, errBuf.String())
	}
	tarball := filepath.Join(cfg.ExportDir, "chrome-session-20261222T100000Z.tgz")
	info, err := os.Stat(tarball)
	if err != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("tarball stat err=%v perm=%o", err, info.Mode().Perm())
	}

	// Import into fresh target profile.
	targetCfg := cfg
	targetCfg.Profile = filepath.Join(t.TempDir(), "restored")
	errBuf.Reset()
	if rc := Run(targetCfg, []string{"import", tarball, "--yes"}, &out, &errBuf); rc != 0 {
		t.Fatalf("import rc=%d stderr=%s", rc, errBuf.String())
	}
	raw, err := os.ReadFile(filepath.Join(targetCfg.Profile, "Default", "Cookies"))
	if err != nil || string(raw) != "cookie-data\n" {
		t.Fatalf("restored cookies=%q err=%v", string(raw), err)
	}
	if _, err := os.Stat(filepath.Join(targetCfg.Profile, "Cache")); !os.IsNotExist(err) {
		t.Fatal("expected Cache dir to be excluded from export")
	}

	// Security rejections: traversal, symlink member, symlinked profile dir, .git path.
	travTB := filepath.Join(t.TempDir(), "trav.tgz")
	writeCustomTarball(t, travTB, []tarEntrySpec{
		{name: "session/../escape.txt", kind: tar.TypeReg, content: []byte("x")},
	})
	errBuf.Reset()
	if rc := Run(targetCfg, []string{"import", travTB, "--yes"}, &out, &errBuf); rc == 0 || !strings.Contains(errBuf.String(), "unsafe path") {
		t.Fatalf("expected unsafe path error, rc=%d stderr=%q", rc, errBuf.String())
	}

	symTB := filepath.Join(t.TempDir(), "sym.tgz")
	writeCustomTarball(t, symTB, []tarEntrySpec{
		{name: "session/link", kind: tar.TypeSymlink, link: "/tmp"},
	})
	errBuf.Reset()
	if rc := Run(targetCfg, []string{"import", symTB, "--yes"}, &out, &errBuf); rc == 0 || !strings.Contains(errBuf.String(), "unsupported member type") {
		t.Fatalf("expected unsupported member type, rc=%d stderr=%q", rc, errBuf.String())
	}

	gitCfg := targetCfg
	gitCfg.Profile = filepath.Join(t.TempDir(), "repo", ".git", "profile")
	errBuf.Reset()
	if rc := Run(gitCfg, []string{"import", tarball, "--yes"}, &out, &errBuf); rc == 0 || !strings.Contains(errBuf.String(), "git path") {
		t.Fatalf("expected git path refusal, rc=%d stderr=%q", rc, errBuf.String())
	}
}

func TestHelpUnknownAndEnvConfig(t *testing.T) {
	t.Setenv("CHEF_CHROME_USER_DATA_DIR", "/tmp/custom-profile")
	t.Setenv("CHEF_CHROME_EXPORT_DIR", "/tmp/custom-exports")
	t.Setenv("CHEF_CHROME_BIN", "/usr/bin/chromium")
	cfg := ConfigFromEnv()
	if cfg.Profile != "/tmp/custom-profile" || cfg.ExportDir != "/tmp/custom-exports" || cfg.ChromeBin != "/usr/bin/chromium" {
		t.Fatalf("unexpected ConfigFromEnv: %+v", cfg)
	}

	var out, errBuf bytes.Buffer
	if rc := Run(cfg, nil, &out, &errBuf); rc != 2 {
		t.Fatalf("empty args rc=%d want 2", rc)
	}
	if rc := Run(cfg, []string{"--help"}, &out, &errBuf); rc != 0 {
		t.Fatalf("--help rc=%d want 0", rc)
	}
	if rc := Run(cfg, []string{"bogus"}, &out, &errBuf); rc != 1 {
		t.Fatalf("bogus rc=%d want 1", rc)
	}
}

func TestCloudChromeErrorBranches(t *testing.T) {
	proc := makeFakeProc(t, nil)
	cfg := makeTestCfg(t, proc)
	var out, errBuf bytes.Buffer

	// Unknown flags & missing profile for export.
	if rc := Run(cfg, []string{"export", "--bogus"}, &out, &errBuf); rc == 0 {
		t.Fatal("expected unknown export flag error")
	}
	missingCfg := cfg
	missingCfg.Profile = filepath.Join(t.TempDir(), "does-not-exist")
	if rc := Run(missingCfg, []string{"export", "--yes"}, &out, &errBuf); rc == 0 {
		t.Fatal("expected missing profile error")
	}

	// Running chrome refuses export and import.
	runningProc := makeFakeProc(t, map[string][]string{
		"300": {"google-chrome", "--user-data-dir=" + cfg.Profile},
	})
	runningCfg := cfg
	runningCfg.ProcRoot = runningProc
	if rc := Run(runningCfg, []string{"export", "--yes"}, &out, &errBuf); rc == 0 {
		t.Fatal("expected running chrome export refusal")
	}

	// Export valid tarball, then test import error branches.
	if rc := Run(cfg, []string{"export", "--yes"}, &out, &errBuf); rc != 0 {
		t.Fatalf("export failed: %s", errBuf.String())
	}
	tb := filepath.Join(cfg.ExportDir, "chrome-session-20261222T100000Z.tgz")

	for _, args := range [][]string{
		{"import", "--bogus"},
		{"import", tb},
		{"import", "--yes"},
		{"import", filepath.Join(t.TempDir(), "missing.tgz"), "--yes"},
	} {
		if rc := Run(cfg, args, &out, &errBuf); rc == 0 {
			t.Fatalf("expected import error for args=%v", args)
		}
	}
	if rc := Run(runningCfg, []string{"import", tb, "--yes"}, &out, &errBuf); rc == 0 {
		t.Fatal("expected running chrome import refusal")
	}

	// Corrupt archive fails VerifyArchiveMembers.
	badTB := filepath.Join(t.TempDir(), "bad.tgz")
	if err := os.WriteFile(badTB, []byte("not-gzip"), 0o600); err != nil {
		t.Fatal(err)
	}
	if rc := Run(cfg, []string{"import", badTB, "--yes"}, &out, &errBuf); rc == 0 {
		t.Fatal("expected corrupt tarball error")
	}

	// Symlinked and non-directory intermediate profile paths fail VerifyArchiveMembers.
	outside := t.TempDir()
	symProfile := filepath.Join(t.TempDir(), "sym-prof")
	if err := os.MkdirAll(symProfile, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(symProfile, "Default")); err != nil {
		t.Fatal(err)
	}
	if probs, err := VerifyArchiveMembers(tb, symProfile); err != nil || len(probs) == 0 || !strings.Contains(probs[0], "symlinked profile directory") {
		t.Fatalf("expected symlinked profile dir error, probs=%v err=%v", probs, err)
	}

	fileProfile := filepath.Join(t.TempDir(), "file-prof")
	if err := os.MkdirAll(fileProfile, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(fileProfile, "Default"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if probs, err := VerifyArchiveMembers(tb, fileProfile); err != nil || len(probs) == 0 || !strings.Contains(probs[0], "not a directory") {
		t.Fatalf("expected not a directory error, probs=%v err=%v", probs, err)
	}

	// Missing procRoot fails closed on status, locate, export, import.
	badProcCfg := cfg
	badProcCfg.ProcRoot = filepath.Join(t.TempDir(), "no-proc")
	for _, args := range [][]string{{"status"}, {"locate"}, {"export", "--yes"}, {"import", tb, "--yes"}} {
		if rc := Run(badProcCfg, args, &out, &errBuf); rc == 0 {
			t.Fatalf("expected fail-closed error for %v", args)
		}
	}
}

func TestExtractStrippedTarballRejectsZipSlip(t *testing.T) {
	cases := []struct {
		name  string
		entry tarEntrySpec
	}{
		{
			name:  "parent traversal",
			entry: tarEntrySpec{name: "session/../escape.txt", kind: tar.TypeReg, content: []byte("pwned")},
		},
		{
			name:  "nested traversal",
			entry: tarEntrySpec{name: "session/sub/../../escape.txt", kind: tar.TypeReg, content: []byte("pwned")},
		},
		{
			name:  "absolute path",
			entry: tarEntrySpec{name: "/tmp/escape.txt", kind: tar.TypeReg, content: []byte("pwned")},
		},
		{
			name:  "backslash traversal",
			entry: tarEntrySpec{name: `session/..\escape.txt`, kind: tar.TypeReg, content: []byte("pwned")},
		},
		{
			name:  "symlink member",
			entry: tarEntrySpec{name: "session/link", kind: tar.TypeSymlink, link: "/tmp"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			profileDir := filepath.Join(root, "profile")
			if err := os.MkdirAll(profileDir, 0o700); err != nil {
				t.Fatal(err)
			}
			tb := filepath.Join(root, "evil.tgz")
			writeCustomTarball(t, tb, []tarEntrySpec{tc.entry})

			if err := extractStrippedTarball(tb, profileDir); err == nil {
				t.Fatalf("extractStrippedTarball unexpectedly succeeded for %q", tc.entry.name)
			}
			if _, err := os.Stat(filepath.Join(root, "escape.txt")); !os.IsNotExist(err) {
				t.Fatalf("zip slip wrote file outside profileDir for %q", tc.entry.name)
			}
		})
	}
}

func TestImportProfileRejectsDecompressionBomb(t *testing.T) {
	origMember, origTotal := maxArchiveMemberBytes, maxArchiveTotalBytes
	t.Cleanup(func() {
		maxArchiveMemberBytes = origMember
		maxArchiveTotalBytes = origTotal
	})

	t.Run("member exceeds limit", func(t *testing.T) {
		maxArchiveMemberBytes = 64
		maxArchiveTotalBytes = 1024
		root := t.TempDir()
		profileDir := filepath.Join(root, "profile")
		tb := filepath.Join(root, "bomb.tgz")
		writeCustomTarball(t, tb, []tarEntrySpec{
			{name: "session/big.bin", kind: tar.TypeReg, content: bytes.Repeat([]byte("A"), 128)},
		})
		if err := ImportProfile(tb, profileDir); err == nil || !strings.Contains(err.Error(), "exceeds maximum size") {
			t.Fatalf("expected member size limit error, got %v", err)
		}
		if _, err := os.Stat(filepath.Join(profileDir, "big.bin")); !os.IsNotExist(err) {
			t.Fatal("oversized member file should be removed on failure")
		}
	})

	t.Run("total exceeds limit", func(t *testing.T) {
		maxArchiveMemberBytes = 64
		maxArchiveTotalBytes = 100
		root := t.TempDir()
		profileDir := filepath.Join(root, "profile")
		tb := filepath.Join(root, "total-bomb.tgz")
		writeCustomTarball(t, tb, []tarEntrySpec{
			{name: "session/a.bin", kind: tar.TypeReg, content: bytes.Repeat([]byte("A"), 60)},
			{name: "session/b.bin", kind: tar.TypeReg, content: bytes.Repeat([]byte("B"), 60)},
		})
		if err := ImportProfile(tb, profileDir); err == nil || !strings.Contains(err.Error(), "exceeds maximum size") {
			t.Fatalf("expected total size limit error, got %v", err)
		}
	})
}
