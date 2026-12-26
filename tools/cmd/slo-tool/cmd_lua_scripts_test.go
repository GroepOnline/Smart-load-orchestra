package main

import (
	"bytes"
	"context"
	"crypto/sha1"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

type fakeLuaScriptLoader struct {
	loaded  map[string]string
	failOn  int
	calls   int
	badSHA  bool
	closed  bool
	failErr error
}

func (f *fakeLuaScriptLoader) ScriptLoad(_ context.Context, script string) *redis.StringCmd {
	f.calls++
	if f.failOn > 0 && f.calls == f.failOn {
		return redis.NewStringResult("", f.failErr)
	}
	sum := sha1.Sum([]byte(script))
	sha := hex.EncodeToString(sum[:])
	if f.badSHA {
		sha = strings.Repeat("0", 40)
	}
	if f.loaded == nil {
		f.loaded = map[string]string{}
	}
	f.loaded[sha] = script
	return redis.NewStringResult(sha, nil)
}

func (f *fakeLuaScriptLoader) Close() error {
	f.closed = true
	return nil
}

func TestRunLoadLuaScriptsWriteDir(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "composed")
	var stdout, stderr bytes.Buffer
	rc := run([]string{"load-lua-scripts", "--write-dir", dir}, strings.NewReader(""), &stdout, &stderr)
	if rc != 0 {
		t.Fatalf("rc=%d, stderr=%s", rc, stderr.String())
	}
	wantCount := len(redisstore.Scripts) + len(redisstore.ControlScripts)
	lines := strings.Split(strings.TrimSpace(stdout.String()), "\n")
	if len(lines) != wantCount {
		t.Fatalf("output lines=%d, want %d", len(lines), wantCount)
	}
	for _, s := range allComposedLuaScripts() {
		raw, err := os.ReadFile(filepath.Join(dir, s.Name+".lua"))
		if err != nil {
			t.Fatalf("read %s.lua: %v", s.Name, err)
		}
		if string(raw) != s.Src {
			t.Fatalf("%s.lua content mismatch", s.Name)
		}
	}
}

func TestRunLoadLuaScriptsRedisLoader(t *testing.T) {
	orig := openLuaScriptLoader
	t.Cleanup(func() { openLuaScriptLoader = orig })

	fake := &fakeLuaScriptLoader{}
	openLuaScriptLoader = func(redisURL string) (luaScriptLoader, error) {
		if redisURL != "redis://127.0.0.1:6379/0" {
			return nil, errors.New("unexpected url: " + redisURL)
		}
		return fake, nil
	}

	var stdout, stderr bytes.Buffer
	rc := run([]string{"load-lua-scripts", "--redis-url", "redis://127.0.0.1:6379/0"}, strings.NewReader(""), &stdout, &stderr)
	if rc != 0 {
		t.Fatalf("rc=%d, stderr=%s", rc, stderr.String())
	}
	wantCount := len(redisstore.Scripts) + len(redisstore.ControlScripts)
	if fake.calls != wantCount || len(fake.loaded) != wantCount || !fake.closed {
		t.Fatalf("loader calls=%d loaded=%d closed=%v, want %d", fake.calls, len(fake.loaded), fake.closed, wantCount)
	}
}

func TestRunLoadLuaScriptsErrors(t *testing.T) {
	t.Setenv("VALKEY_URL", "")
	t.Setenv("REDIS_URL", "")

	var stdout, stderr bytes.Buffer
	if rc := run([]string{"load-lua-scripts"}, strings.NewReader(""), &stdout, &stderr); rc != 2 {
		t.Fatalf("missing target rc=%d, want 2", rc)
	}
	if rc := run([]string{"load-lua-scripts", "extra"}, strings.NewReader(""), &stdout, &stderr); rc != 2 {
		t.Fatalf("extra arg rc=%d, want 2", rc)
	}
	if rc := run([]string{"load-lua-scripts", "--redis-url", "://bad-url"}, strings.NewReader(""), &stdout, &stderr); rc != 1 {
		t.Fatalf("invalid url rc=%d, want 1", rc)
	}

	orig := openLuaScriptLoader
	t.Cleanup(func() { openLuaScriptLoader = orig })

	openLuaScriptLoader = func(string) (luaScriptLoader, error) {
		return &fakeLuaScriptLoader{failOn: 1, failErr: errors.New("boom")}, nil
	}
	if rc := run([]string{"load-lua-scripts", "--redis-url", "redis://127.0.0.1:6379/0"}, strings.NewReader(""), &stdout, &stderr); rc != 1 {
		t.Fatalf("script load error rc=%d, want 1", rc)
	}

	openLuaScriptLoader = func(string) (luaScriptLoader, error) {
		return &fakeLuaScriptLoader{badSHA: true}, nil
	}
	if rc := run([]string{"load-lua-scripts", "--redis-url", "redis://127.0.0.1:6379/0"}, strings.NewReader(""), &stdout, &stderr); rc != 1 {
		t.Fatalf("sha mismatch rc=%d, want 1", rc)
	}
}
