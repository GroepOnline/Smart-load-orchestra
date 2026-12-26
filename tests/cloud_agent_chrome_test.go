package tests

import (
	"archive/tar"
	"compress/gzip"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

type chromeFixture struct {
	t         *testing.T
	script    string
	tmp       string
	profile   string
	artifacts string
	env       map[string]string
}

func newChromeFixture(t *testing.T) *chromeFixture {
	t.Helper()
	if runtime.GOOS != "linux" {
		t.Skip("cloud-agent-chrome.sh tests read /proc; they only run on Linux")
	}
	root, err := filepath.Abs("..")
	if err != nil {
		t.Fatalf("resolve repo root: %v", err)
	}
	tmp := t.TempDir()
	profile := filepath.Join(tmp, "profile")
	if err := os.MkdirAll(filepath.Join(profile, "Default"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(profile, "Default", "Cookies"), []byte("not-a-real-cookie\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	artifacts := filepath.Join(tmp, "artifacts")
	if err := os.MkdirAll(artifacts, 0o755); err != nil {
		t.Fatal(err)
	}
	env := make(map[string]string)
	for _, entry := range os.Environ() {
		if k, v, ok := strings.Cut(entry, "="); ok {
			env[k] = v
		}
	}
	env["HOME"] = filepath.Join(tmp, "home")
	env["CHEF_CHROME_USER_DATA_DIR"] = profile
	env["CHEF_CHROME_EXPORT_DIR"] = artifacts
	env["CHEF_CHROME_WRAPPER"] = filepath.Join(tmp, "bin", "chef-chrome")
	env["CHEF_CHROME_ENVFILE"] = filepath.Join(tmp, "chef-chrome.env")
	env["SLO_TOOL_BIN"] = ensureHookSloToolBin(t)
	return &chromeFixture{
		t:         t,
		script:    filepath.Join(root, "scripts", "cloud-agent-chrome.sh"),
		tmp:       tmp,
		profile:   profile,
		artifacts: artifacts,
		env:       env,
	}
}

func (f *chromeFixture) envSlice(override map[string]string) []string {
	merged := make(map[string]string, len(f.env)+len(override))
	for k, v := range f.env {
		merged[k] = v
	}
	for k, v := range override {
		merged[k] = v
	}
	out := make([]string, 0, len(merged))
	for k, v := range merged {
		out = append(out, k+"="+v)
	}
	return out
}

func (f *chromeFixture) runScript(profile, pathPrefix string, args ...string) (int, string, string) {
	f.t.Helper()
	override := map[string]string{}
	if profile != "" {
		override["CHEF_CHROME_USER_DATA_DIR"] = profile
	}
	if pathPrefix != "" {
		override["PATH"] = pathPrefix + ":" + f.env["PATH"]
	}
	cmdArgs := append([]string{f.script}, args...)
	cmd := exec.Command("bash", cmdArgs...)
	cmd.Dir = f.tmp
	cmd.Env = f.envSlice(override)
	var stdout, stderr strings.Builder
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
	rc := 0
	if err != nil {
		if ee, ok := err.(*exec.ExitError); ok {
			rc = ee.ExitCode()
		} else {
			f.t.Fatalf("exec bash %v: %v", args, err)
		}
	}
	return rc, stdout.String(), stderr.String()
}

func (f *chromeFixture) spawnFakeChrome(profile, argv0 string) *exec.Cmd {
	f.t.Helper()
	if argv0 == "" {
		argv0 = "google-chrome"
	}
	cmd := exec.Command(
		"bash", "-c",
		`exec -a "$1" bash -c 'sleep 30; true' -- "$2"`,
		"fake-chrome",
		argv0,
		"--user-data-dir="+profile,
	)
	if err := cmd.Start(); err != nil {
		f.t.Fatalf("start fake chrome: %v", err)
	}
	f.t.Cleanup(func() {
		if cmd.Process != nil {
			_ = cmd.Process.Kill()
		}
		_ = cmd.Wait()
	})
	cmdlinePath := filepath.Join("/proc", strconv.Itoa(cmd.Process.Pid), "cmdline")
	for range 60 {
		raw, err := os.ReadFile(cmdlinePath)
		if err == nil && strings.Contains(string(raw), "--user-data-dir=") {
			return cmd
		}
		time.Sleep(50 * time.Millisecond)
	}
	f.t.Fatal("fake chrome process did not report its argv")
	return nil
}

type tarMember struct {
	name    string
	content []byte
	kind    string // "dir", "symlink", "file"
	target  string
}

func (f *chromeFixture) writeTarball(path string, members []tarMember) string {
	f.t.Helper()
	file, err := os.Create(path)
	if err != nil {
		f.t.Fatal(err)
	}
	defer func() { _ = file.Close() }()
	gz := gzip.NewWriter(file)
	defer func() { _ = gz.Close() }()
	tw := tar.NewWriter(gz)
	defer func() { _ = tw.Close() }()
	for _, m := range members {
		hdr := &tar.Header{Name: m.name, Mode: 0o644}
		switch m.kind {
		case "dir":
			hdr.Typeflag = tar.TypeDir
			hdr.Mode = 0o700
		case "symlink":
			hdr.Typeflag = tar.TypeSymlink
			hdr.Linkname = m.target
		default:
			hdr.Typeflag = tar.TypeReg
			hdr.Size = int64(len(m.content))
		}
		if err := tw.WriteHeader(hdr); err != nil {
			f.t.Fatal(err)
		}
		if m.kind == "file" && len(m.content) > 0 {
			if _, err := tw.Write(m.content); err != nil {
				f.t.Fatal(err)
			}
		}
	}
	return path
}

func (f *chromeFixture) makeTarball() string {
	f.t.Helper()
	source := filepath.Join(f.tmp, "session")
	if err := os.MkdirAll(filepath.Join(source, "Default"), 0o755); err != nil {
		f.t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(source, "Default", "Cookies"), []byte("restored\n"), 0o644); err != nil {
		f.t.Fatal(err)
	}
	tarball := filepath.Join(f.tmp, "session.tgz")
	cmd := exec.Command("tar", "-czf", tarball, "-C", f.tmp, "session")
	if out, err := cmd.CombinedOutput(); err != nil {
		f.t.Fatalf("tar: %v\n%s", err, out)
	}
	return tarball
}

func TestCloudAgentChromeStatusAndLocate(t *testing.T) {
	t.Run("status survives failing du", func(t *testing.T) {
		f := newChromeFixture(t)
		shimDir := filepath.Join(f.tmp, "shim")
		_ = os.MkdirAll(shimDir, 0o755)
		_ = os.WriteFile(filepath.Join(shimDir, "du"), []byte("#!/usr/bin/env bash\nexit 1\n"), 0o755)
		rc, stdout, stderr := f.runScript("", shimDir, "status", "--json")
		if rc != 0 {
			t.Fatalf("rc=%d stderr=%s", rc, stderr)
		}
		var payload struct {
			Bytes     int64  `json:"bytes"`
			CookiesDB bool   `json:"cookiesDb"`
			Profile   string `json:"profile"`
		}
		if err := json.Unmarshal([]byte(stdout), &payload); err != nil {
			t.Fatalf("json: %v stdout=%q", err, stdout)
		}
		if payload.Bytes <= 0 || !payload.CookiesDB || payload.Profile != f.profile {
			t.Fatalf("unexpected payload: %+v", payload)
		}
	})

	t.Run("status reports profile size", func(t *testing.T) {
		f := newChromeFixture(t)
		rc, stdout, stderr := f.runScript("", "", "status", "--json")
		if rc != 0 {
			t.Fatalf("rc=%d stderr=%s", rc, stderr)
		}
		var payload struct {
			Bytes int64 `json:"bytes"`
		}
		if err := json.Unmarshal([]byte(stdout), &payload); err != nil || payload.Bytes <= 0 {
			t.Fatalf("expected positive bytes, payload=%+v err=%v", payload, err)
		}
	})

	t.Run("status json escapes awkward paths", func(t *testing.T) {
		f := newChromeFixture(t)
		awkward := filepath.Join(f.tmp, `quote"and\backslash`)
		_ = os.MkdirAll(awkward, 0o755)
		rc, stdout, stderr := f.runScript(awkward, "", "status", "--json")
		if rc != 0 {
			t.Fatalf("rc=%d stderr=%s", rc, stderr)
		}
		var payload struct {
			Profile string `json:"profile"`
		}
		if err := json.Unmarshal([]byte(stdout), &payload); err != nil || payload.Profile != awkward {
			t.Fatalf("profile=%q want %q err=%v", payload.Profile, awkward, err)
		}
	})

	t.Run("locate keeps spaces in profile path", func(t *testing.T) {
		f := newChromeFixture(t)
		spaced := filepath.Join(f.tmp, "my profile")
		_ = os.MkdirAll(spaced, 0o755)
		f.spawnFakeChrome(spaced, "google-chrome")
		rc, stdout, stderr := f.runScript("", "", "locate", "--json")
		if rc != 0 {
			t.Fatalf("rc=%d stderr=%s", rc, stderr)
		}
		var payload struct {
			Running []string `json:"running"`
		}
		if err := json.Unmarshal([]byte(stdout), &payload); err != nil || !slices.Contains(payload.Running, spaced) {
			t.Fatalf("running=%v want %q err=%v", payload.Running, spaced, err)
		}
	})

	t.Run("locate reports json list", func(t *testing.T) {
		f := newChromeFixture(t)
		rc, stdout, stderr := f.runScript("", "", "locate", "--json")
		if rc != 0 {
			t.Fatalf("rc=%d stderr=%s", rc, stderr)
		}
		var payload map[string]any
		if err := json.Unmarshal([]byte(stdout), &payload); err != nil {
			t.Fatal(err)
		}
		if _, ok := payload["running"].([]any); !ok {
			t.Fatalf("running is not a list: %#v", payload["running"])
		}
	})

	t.Run("locate recognises opt chrome binary", func(t *testing.T) {
		f := newChromeFixture(t)
		spaced := filepath.Join(f.tmp, "opt profile")
		_ = os.MkdirAll(spaced, 0o755)
		f.spawnFakeChrome(spaced, "/opt/google/chrome/chrome")
		rc, stdout, stderr := f.runScript("", "", "locate", "--json")
		if rc != 0 {
			t.Fatalf("rc=%d stderr=%s", rc, stderr)
		}
		var payload struct {
			Running []string `json:"running"`
		}
		if err := json.Unmarshal([]byte(stdout), &payload); err != nil || !slices.Contains(payload.Running, spaced) {
			t.Fatalf("running=%v want %q err=%v", payload.Running, spaced, err)
		}
	})
}

func TestCloudAgentChromeExportImportInit(t *testing.T) {
	t.Run("export requires yes", func(t *testing.T) {
		f := newChromeFixture(t)
		rc, _, stderr := f.runScript("", "", "export")
		if rc == 0 || !strings.Contains(stderr, "--yes") {
			t.Fatalf("rc=%d stderr=%q", rc, stderr)
		}
		entries, _ := os.ReadDir(f.artifacts)
		if len(entries) != 0 {
			t.Fatalf("expected empty artifacts, got %d", len(entries))
		}
	})

	t.Run("export from running refused with reason", func(t *testing.T) {
		f := newChromeFixture(t)
		rc, _, stderr := f.runScript("", "", "export", "--from-running", "--yes")
		if rc == 0 || !strings.Contains(stderr, "--from-running") || !strings.Contains(stderr, "close Chrome") {
			t.Fatalf("rc=%d stderr=%q", rc, stderr)
		}
	})

	t.Run("export refuses profile in use", func(t *testing.T) {
		f := newChromeFixture(t)
		f.spawnFakeChrome(f.profile, "google-chrome")
		rc, _, stderr := f.runScript("", "", "export", "--yes")
		if rc == 0 || !strings.Contains(stderr, "chrome is using") {
			t.Fatalf("rc=%d stderr=%q", rc, stderr)
		}
	})

	t.Run("export succeeds without python3", func(t *testing.T) {
		f := newChromeFixture(t)
		emptyPath := filepath.Join(f.tmp, "empty-path")
		_ = os.MkdirAll(emptyPath, 0o755)
		env := make([]string, 0, len(f.env))
		for k, v := range f.env {
			if k == "BASH_ENV" || k == "ENV" || k == "PATH" {
				continue
			}
			env = append(env, k+"="+v)
		}
		env = append(env, "PATH="+emptyPath)
		bash, err := exec.LookPath("bash")
		if err != nil {
			bash = "/bin/bash"
		}
		cmd := exec.Command(bash, f.script, "export", "--yes")
		cmd.Dir = f.tmp
		cmd.Env = env
		var stderr strings.Builder
		cmd.Stderr = &stderr
		if err := cmd.Run(); err != nil {
			t.Fatalf("expected export to succeed without python3, err=%v stderr=%q", err, stderr.String())
		}
	})

	t.Run("export creates tarball with tight permissions", func(t *testing.T) {
		f := newChromeFixture(t)
		rc, _, stderr := f.runScript("", "", "export", "--yes")
		if rc != 0 {
			t.Fatalf("rc=%d stderr=%s", rc, stderr)
		}
		matches, _ := filepath.Glob(filepath.Join(f.artifacts, "chrome-session-*.tgz"))
		if len(matches) != 1 {
			t.Fatalf("expected 1 tarball, got %v", matches)
		}
		info, err := os.Stat(matches[0])
		if err != nil || info.Mode().Perm() != 0o600 {
			t.Fatalf("tarball perm=%o err=%v", info.Mode().Perm(), err)
		}
	})

	t.Run("import requires yes and rejects missing tarball", func(t *testing.T) {
		f := newChromeFixture(t)
		tb := f.makeTarball()
		if rc, _, stderr := f.runScript("", "", "import", tb); rc == 0 || !strings.Contains(stderr, "--yes") {
			t.Fatalf("rc=%d stderr=%q", rc, stderr)
		}
		if rc, _, stderr := f.runScript("", "", "import", filepath.Join(f.tmp, "absent.tgz"), "--yes"); rc == 0 || !strings.Contains(stderr, "tarball not found") {
			t.Fatalf("rc=%d stderr=%q", rc, stderr)
		}
	})

	t.Run("import restores cookies and refuses symlink or traversal", func(t *testing.T) {
		f := newChromeFixture(t)
		tb := f.makeTarball()
		target := filepath.Join(f.tmp, "restored")
		if rc, _, stderr := f.runScript(target, "", "import", tb, "--yes"); rc != 0 {
			t.Fatalf("import rc=%d stderr=%s", rc, stderr)
		}
		raw, err := os.ReadFile(filepath.Join(target, "Default", "Cookies"))
		if err != nil || string(raw) != "restored\n" {
			t.Fatalf("restored cookies=%q err=%v", string(raw), err)
		}

		outside := filepath.Join(f.tmp, "outside")
		_ = os.MkdirAll(outside, 0o755)
		symTB := f.writeTarball(filepath.Join(f.tmp, "symlink.tgz"), []tarMember{
			{name: "session/", kind: "dir"},
			{name: "session/Default/", kind: "dir"},
			{name: "session/Default/Cookies", content: []byte("restored\n"), kind: "file"},
			{name: "session/escape", kind: "symlink", target: outside},
		})
		if rc, _, stderr := f.runScript("", "", "import", symTB, "--yes"); rc == 0 || !strings.Contains(stderr, "unsupported member type") {
			t.Fatalf("symlink rc=%d stderr=%q", rc, stderr)
		}

		travTB := f.writeTarball(filepath.Join(f.tmp, "traversal.tgz"), []tarMember{
			{name: "session/../escaped.txt", content: []byte("pwned\n"), kind: "file"},
		})
		if rc, _, stderr := f.runScript("", "", "import", travTB, "--yes"); rc == 0 || !strings.Contains(stderr, "unsafe path") {
			t.Fatalf("traversal rc=%d stderr=%q", rc, stderr)
		}

		_ = os.Rename(filepath.Join(f.profile, "Default"), filepath.Join(f.tmp, "old-default"))
		_ = os.Symlink(outside, filepath.Join(f.profile, "Default"))
		plainTB := f.writeTarball(filepath.Join(f.tmp, "plain.tgz"), []tarMember{
			{name: "session/", kind: "dir"},
			{name: "session/Default/", kind: "dir"},
			{name: "session/Default/Cookies", content: []byte("restored\n"), kind: "file"},
		})
		if rc, _, stderr := f.runScript("", "", "import", plainTB, "--yes"); rc == 0 || !strings.Contains(stderr, "symlinked profile directory") {
			t.Fatalf("symlinked subdir rc=%d stderr=%q", rc, stderr)
		}
	})

	t.Run("export then import roundtrip and init", func(t *testing.T) {
		f := newChromeFixture(t)
		if rc, _, stderr := f.runScript("", "", "export", "--yes"); rc != 0 {
			t.Fatalf("export rc=%d stderr=%s", rc, stderr)
		}
		matches, _ := filepath.Glob(filepath.Join(f.artifacts, "chrome-session-*.tgz"))
		target := filepath.Join(f.tmp, "roundtrip")
		if rc, _, stderr := f.runScript(target, "", "import", matches[0], "--yes"); rc != 0 {
			t.Fatalf("import rc=%d stderr=%s", rc, stderr)
		}
		if _, err := os.Stat(filepath.Join(target, "Default", "Cookies")); err != nil {
			t.Fatalf("roundtrip cookies missing: %v", err)
		}
		if rc, _, stderr := f.runScript("", "", "init"); rc != 0 {
			t.Fatalf("init rc=%d stderr=%s", rc, stderr)
		}
		raw, _ := os.ReadFile(filepath.Join(f.profile, "Default", "Cookies"))
		if string(raw) != "not-a-real-cookie\n" {
			t.Fatalf("init wiped cookies: %q", string(raw))
		}
		rc, stdout, stderr := f.runScript("", "", "wrapper")
		if rc != 0 || strings.TrimSpace(stdout) != filepath.Join(f.tmp, "bin", "chef-chrome") {
			t.Fatalf("wrapper rc=%d stdout=%q stderr=%q", rc, stdout, stderr)
		}
	})
}
