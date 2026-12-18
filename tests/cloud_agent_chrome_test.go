package tests

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

type chromeTestEnv struct {
	t         *testing.T
	tmp       string
	profile   string
	artifacts string
	script    string
	env       map[string]string
}

func newChromeTestEnv(t *testing.T) *chromeTestEnv {
	t.Helper()
	tmp := t.TempDir()
	profile := filepath.Join(tmp, "profile")
	if err := os.MkdirAll(filepath.Join(profile, "Default"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(profile, "Default", "Cookies"), []byte("not-a-real-cookie\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	artifacts := filepath.Join(tmp, "artifacts")
	if err := os.MkdirAll(artifacts, 0o755); err != nil {
		t.Fatal(err)
	}
	env := make(map[string]string)
	for _, kv := range os.Environ() {
		if k, v, ok := strings.Cut(kv, "="); ok {
			env[k] = v
		}
	}
	env["HOME"] = filepath.Join(tmp, "home")
	env["CHEF_CHROME_USER_DATA_DIR"] = profile
	env["CHEF_CHROME_EXPORT_DIR"] = artifacts
	env["CHEF_CHROME_WRAPPER"] = filepath.Join(tmp, "bin", "chef-chrome")
	env["CHEF_CHROME_ENVFILE"] = filepath.Join(tmp, "chef-chrome.env")
	return &chromeTestEnv{
		t:         t,
		tmp:       tmp,
		profile:   profile,
		artifacts: artifacts,
		script:    filepath.Join(repoRootDir(t), "scripts", "cloud-agent-chrome.sh"),
		env:       env,
	}
}

func (c *chromeTestEnv) run(profile, pathPrefix string, args ...string) (int, string, string) {
	c.t.Helper()
	envMap := make(map[string]string, len(c.env))
	for k, v := range c.env {
		envMap[k] = v
	}
	if profile != "" {
		envMap["CHEF_CHROME_USER_DATA_DIR"] = profile
	}
	if pathPrefix != "" {
		envMap["PATH"] = pathPrefix + ":" + envMap["PATH"]
	}
	return c.runWithEnv(envMap, args...)
}

func (c *chromeTestEnv) runWithEnv(envMap map[string]string, args ...string) (int, string, string) {
	c.t.Helper()
	bash, err := exec.LookPath("bash")
	if err != nil {
		bash = "/bin/bash"
	}
	cmdArgs := append([]string{c.script}, args...)
	cmd := exec.Command(bash, cmdArgs...)
	cmd.Dir = c.tmp
	envSlice := make([]string, 0, len(envMap))
	for k, v := range envMap {
		envSlice = append(envSlice, k+"="+v)
	}
	cmd.Env = envSlice
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err = cmd.Run()
	code := 0
	if err != nil {
		if ee, ok := err.(*exec.ExitError); ok {
			code = ee.ExitCode()
		} else {
			c.t.Fatalf("exec error: %v", err)
		}
	}
	return code, stdout.String(), stderr.String()
}

func (c *chromeTestEnv) spawnFakeChrome(profile, argv0 string) {
	c.t.Helper()
	cmd := exec.Command("bash", "-c", `exec -a "$1" bash -c "sleep 30; true" -- "--user-data-dir=$2"`, "_", argv0, profile)
	if err := cmd.Start(); err != nil {
		c.t.Fatal(err)
	}
	c.t.Cleanup(func() {
		if cmd.Process != nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	})
	cmdlinePath := fmt.Sprintf("/proc/%d/cmdline", cmd.Process.Pid)
	for i := 0; i < 60; i++ {
		if raw, err := os.ReadFile(cmdlinePath); err == nil && bytes.Contains(raw, []byte("--user-data-dir=")) {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	c.t.Fatal("fake chrome process did not report its argv")
}

type tarMember struct {
	name    string
	content []byte
	kind    string
	link    string
}

func (c *chromeTestEnv) writeTarball(path string, members []tarMember) string {
	c.t.Helper()
	f, err := os.Create(path)
	if err != nil {
		c.t.Fatal(err)
	}
	gz := gzip.NewWriter(f)
	tw := tar.NewWriter(gz)
	for _, m := range members {
		var hdr *tar.Header
		switch m.kind {
		case "dir":
			hdr = &tar.Header{Name: m.name, Typeflag: tar.TypeDir, Mode: 0o700}
		case "symlink":
			hdr = &tar.Header{Name: m.name, Typeflag: tar.TypeSymlink, Linkname: m.link, Mode: 0o777}
		default:
			hdr = &tar.Header{Name: m.name, Typeflag: tar.TypeReg, Mode: 0o600, Size: int64(len(m.content))}
		}
		if err := tw.WriteHeader(hdr); err != nil {
			c.t.Fatal(err)
		}
		if m.kind == "file" {
			if _, err := tw.Write(m.content); err != nil {
				c.t.Fatal(err)
			}
		}
	}
	if err := tw.Close(); err != nil {
		c.t.Fatal(err)
	}
	if err := gz.Close(); err != nil {
		c.t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		c.t.Fatal(err)
	}
	return path
}

func (c *chromeTestEnv) makeTarball() string {
	c.t.Helper()
	return c.writeTarball(filepath.Join(c.tmp, "session.tgz"), []tarMember{
		{name: "session/", kind: "dir"},
		{name: "session/Default/", kind: "dir"},
		{name: "session/Default/Cookies", content: []byte("restored\n"), kind: "file"},
	})
}

func TestCloudAgentChromeStatusAndLocate(t *testing.T) {
	t.Run("status_survives_failing_du", func(t *testing.T) {
		c := newChromeTestEnv(t)
		shimDir := filepath.Join(c.tmp, "shim")
		_ = os.MkdirAll(shimDir, 0o755)
		_ = os.WriteFile(filepath.Join(shimDir, "du"), []byte("#!/usr/bin/env bash\nexit 1\n"), 0o755)
		code, stdout, stderr := c.run("", shimDir, "status", "--json")
		if code != 0 {
			t.Fatalf("status failed: %d %s", code, stderr)
		}
		var payload map[string]any
		if err := json.Unmarshal([]byte(stdout), &payload); err != nil {
			t.Fatal(err)
		}
		if payload["bytes"].(float64) != 0 || payload["cookiesDb"] != true || payload["profile"] != c.profile {
			t.Fatalf("unexpected payload: %v", payload)
		}
	})

	t.Run("status_reports_size_and_escapes_awkward_paths", func(t *testing.T) {
		c := newChromeTestEnv(t)
		code, stdout, stderr := c.run("", "", "status", "--json")
		if code != 0 {
			t.Fatalf("status failed: %d %s", code, stderr)
		}
		var payload map[string]any
		_ = json.Unmarshal([]byte(stdout), &payload)
		if payload["bytes"].(float64) <= 0 {
			t.Fatalf("expected positive bytes, got %v", payload)
		}

		awkward := filepath.Join(c.tmp, `quote"and\backslash`)
		_ = os.MkdirAll(awkward, 0o755)
		code, stdout, stderr = c.run(awkward, "", "status", "--json")
		if code != 0 {
			t.Fatalf("awkward status failed: %d %s", code, stderr)
		}
		var p2 map[string]any
		if err := json.Unmarshal([]byte(stdout), &p2); err != nil {
			t.Fatal(err)
		}
		if p2["profile"] != awkward {
			t.Fatalf("expected %q, got %v", awkward, p2["profile"])
		}
	})

	t.Run("locate_handles_spaces_and_opt_chrome", func(t *testing.T) {
		c := newChromeTestEnv(t)
		spaced := filepath.Join(c.tmp, "my profile")
		_ = os.MkdirAll(spaced, 0o755)
		c.spawnFakeChrome(spaced, "google-chrome")
		code, stdout, stderr := c.run("", "", "locate", "--json")
		if code != 0 || !strings.Contains(stdout, spaced) {
			t.Fatalf("locate failed: %d %s %s", code, stdout, stderr)
		}

		optProfile := filepath.Join(c.tmp, "opt profile")
		_ = os.MkdirAll(optProfile, 0o755)
		c.spawnFakeChrome(optProfile, "/opt/google/chrome/chrome")
		code, stdout, stderr = c.run("", "", "locate", "--json")
		if code != 0 || !strings.Contains(stdout, optProfile) {
			t.Fatalf("locate opt chrome failed: %d %s %s", code, stdout, stderr)
		}
	})
}

func TestCloudAgentChromeExportImportInit(t *testing.T) {
	t.Run("export_guards_and_roundtrip", func(t *testing.T) {
		c := newChromeTestEnv(t)
		code, _, stderr := c.run("", "", "export")
		if code == 0 || !strings.Contains(stderr, "--yes") {
			t.Fatalf("expected --yes guard, got %d %s", code, stderr)
		}
		code, _, stderr = c.run("", "", "export", "--from-running", "--yes")
		if code == 0 || !strings.Contains(stderr, "--from-running") || !strings.Contains(stderr, "close Chrome") {
			t.Fatalf("expected --from-running refusal, got %d %s", code, stderr)
		}

		// Fails closed without python3 on PATH.
		emptyPath := filepath.Join(c.tmp, "empty-path")
		_ = os.MkdirAll(emptyPath, 0o755)
		cleanEnv := make(map[string]string, len(c.env))
		for k, v := range c.env {
			if k == "BASH_ENV" || k == "ENV" {
				continue
			}
			cleanEnv[k] = v
		}
		cleanEnv["PATH"] = emptyPath
		code, _, stderr = c.runWithEnv(cleanEnv, "export", "--yes")
		if code == 0 || !strings.Contains(stderr, "python3") {
			t.Fatalf("expected fail-closed python3 error, got %d %s", code, stderr)
		}

		// Export + roundtrip import.
		code, _, stderr = c.run("", "", "export", "--yes")
		if code != 0 {
			t.Fatalf("export failed: %d %s", code, stderr)
		}
		matches, _ := filepath.Glob(filepath.Join(c.artifacts, "chrome-session-*.tgz"))
		if len(matches) != 1 {
			t.Fatalf("expected 1 tarball, got %v", matches)
		}
		info, _ := os.Stat(matches[0])
		if info.Mode().Perm() != 0o600 {
			t.Fatalf("expected 0600 perms, got %o", info.Mode().Perm())
		}

		restored := filepath.Join(c.tmp, "restored")
		code, _, stderr = c.run(restored, "", "import", matches[0], "--yes")
		if code != 0 {
			t.Fatalf("import failed: %d %s", code, stderr)
		}
		if _, err := os.Stat(filepath.Join(restored, "Default", "Cookies")); err != nil {
			t.Fatalf("expected restored cookies: %v", err)
		}

		// Refuses profile in use.
		c.spawnFakeChrome(c.profile, "google-chrome")
		code, _, stderr = c.run("", "", "export", "--yes")
		if code == 0 || !strings.Contains(stderr, "chrome is using") {
			t.Fatalf("expected in-use refusal, got %d %s", code, stderr)
		}
	})

	t.Run("import_security_guards_and_init", func(t *testing.T) {
		c := newChromeTestEnv(t)
		tb := c.makeTarball()
		code, _, stderr := c.run("", "", "import", tb)
		if code == 0 || !strings.Contains(stderr, "--yes") {
			t.Fatalf("expected --yes guard, got %d %s", code, stderr)
		}
		code, _, stderr = c.run("", "", "import", filepath.Join(c.tmp, "absent.tgz"), "--yes")
		if code == 0 || !strings.Contains(stderr, "tarball not found") {
			t.Fatalf("expected missing tarball error, got %d %s", code, stderr)
		}

		outside := filepath.Join(c.tmp, "outside")
		_ = os.MkdirAll(outside, 0o755)
		symTB := c.writeTarball(filepath.Join(c.tmp, "symlink.tgz"), []tarMember{
			{name: "session/", kind: "dir"},
			{name: "session/Default/", kind: "dir"},
			{name: "session/Default/Cookies", content: []byte("restored\n"), kind: "file"},
			{name: "session/escape", kind: "symlink", link: outside},
		})
		code, _, stderr = c.run("", "", "import", symTB, "--yes")
		if code == 0 || !strings.Contains(stderr, "unsupported member type") {
			t.Fatalf("expected symlink refusal, got %d %s", code, stderr)
		}

		travTB := c.writeTarball(filepath.Join(c.tmp, "traversal.tgz"), []tarMember{
			{name: "session/../escaped.txt", content: []byte("pwned\n"), kind: "file"},
		})
		code, _, stderr = c.run("", "", "import", travTB, "--yes")
		if code == 0 || !strings.Contains(stderr, "unsafe path") {
			t.Fatalf("expected traversal refusal, got %d %s", code, stderr)
		}

		// Symlinked profile subdir refused.
		_ = os.Rename(filepath.Join(c.profile, "Default"), filepath.Join(c.tmp, "old-default"))
		_ = os.Symlink(outside, filepath.Join(c.profile, "Default"))
		code, _, stderr = c.run("", "", "import", tb, "--yes")
		if code == 0 || !strings.Contains(stderr, "symlinked profile directory") {
			t.Fatalf("expected symlinked profile dir refusal, got %d %s", code, stderr)
		}

		// Init preserves existing profile and prints wrapper path.
		c2 := newChromeTestEnv(t)
		code, _, stderr = c2.run("", "", "init")
		if code != 0 {
			t.Fatalf("init failed: %d %s", code, stderr)
		}
		raw, _ := os.ReadFile(filepath.Join(c2.profile, "Default", "Cookies"))
		if string(raw) != "not-a-real-cookie\n" {
			t.Fatal("init wiped existing profile")
		}
		code, stdout, stderr := c2.run("", "", "wrapper")
		if code != 0 || strings.TrimSpace(stdout) != filepath.Join(c2.tmp, "bin", "chef-chrome") {
			t.Fatalf("wrapper failed: %d %q %s", code, stdout, stderr)
		}
	})
}
