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
	"sync"
	"testing"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

type fakeLuaScriptTarget struct {
	mu      sync.Mutex
	loaded  map[string]string
	failOn  int
	calls   int
	badSHA  bool
	failErr error
}

func (f *fakeLuaScriptTarget) ScriptLoad(_ context.Context, script string) *redis.StringCmd {
	f.mu.Lock()
	defer f.mu.Unlock()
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

type fakeLuaScriptLoader struct {
	targets map[string]*fakeLuaScriptTarget
	closed  bool
}

func (f *fakeLuaScriptLoader) ForEachTarget(ctx context.Context, fn func(ctx context.Context, addr string, target luaScriptTarget) error) error {
	for addr, target := range f.targets {
		if err := fn(ctx, addr, target); err != nil {
			return err
		}
	}
	return nil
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

	target := &fakeLuaScriptTarget{}
	fake := &fakeLuaScriptLoader{targets: map[string]*fakeLuaScriptTarget{"127.0.0.1:6379": target}}
	openLuaScriptLoader = func(redisURL string, cluster bool) (luaScriptLoader, error) {
		if redisURL != "redis://127.0.0.1:6379/0" || cluster {
			return nil, errors.New("unexpected args: " + redisURL)
		}
		return fake, nil
	}

	var stdout, stderr bytes.Buffer
	rc := run([]string{"load-lua-scripts", "--redis-url", "redis://127.0.0.1:6379/0"}, strings.NewReader(""), &stdout, &stderr)
	if rc != 0 {
		t.Fatalf("rc=%d, stderr=%s", rc, stderr.String())
	}
	wantCount := len(redisstore.Scripts) + len(redisstore.ControlScripts)
	if target.calls != wantCount || len(target.loaded) != wantCount || !fake.closed {
		t.Fatalf("loader calls=%d loaded=%d closed=%v, want %d", target.calls, len(target.loaded), fake.closed, wantCount)
	}
}

func TestRunLoadLuaScriptsClusterAllShards(t *testing.T) {
	orig := openLuaScriptLoader
	t.Cleanup(func() { openLuaScriptLoader = orig })

	shard1 := &fakeLuaScriptTarget{}
	shard2 := &fakeLuaScriptTarget{}
	shard3 := &fakeLuaScriptTarget{}
	fake := &fakeLuaScriptLoader{
		targets: map[string]*fakeLuaScriptTarget{
			"10.0.0.1:6379": shard1,
			"10.0.0.2:6379": shard2,
			"10.0.0.3:6379": shard3,
		},
	}
	openLuaScriptLoader = func(redisURL string, cluster bool) (luaScriptLoader, error) {
		if !cluster || redisURL != "redis://10.0.0.1:6379?addr=10.0.0.2:6379" {
			return nil, errors.New("unexpected cluster args")
		}
		return fake, nil
	}

	var stdout, stderr bytes.Buffer
	rc := run([]string{"load-lua-scripts", "--cluster", "--redis-url", "redis://10.0.0.1:6379?addr=10.0.0.2:6379"}, strings.NewReader(""), &stdout, &stderr)
	if rc != 0 {
		t.Fatalf("rc=%d, stderr=%s", rc, stderr.String())
	}
	wantCount := len(redisstore.Scripts) + len(redisstore.ControlScripts)
	for name, shard := range map[string]*fakeLuaScriptTarget{"shard1": shard1, "shard2": shard2, "shard3": shard3} {
		if shard.calls != wantCount || len(shard.loaded) != wantCount {
			t.Fatalf("%s calls=%d loaded=%d, want %d", name, shard.calls, len(shard.loaded), wantCount)
		}
	}
	if !fake.closed {
		t.Fatal("cluster loader was not closed")
	}
	lines := strings.Split(strings.TrimSpace(stdout.String()), "\n")
	if len(lines) != wantCount*3 {
		t.Fatalf("output lines=%d, want %d", len(lines), wantCount*3)
	}
}

func TestRunLoadLuaScriptsMultipleNodeURLs(t *testing.T) {
	orig := openLuaScriptLoader
	t.Cleanup(func() { openLuaScriptLoader = orig })

	var opened []string
	openLuaScriptLoader = func(redisURL string, cluster bool) (luaScriptLoader, error) {
		if cluster {
			return nil, errors.New("expected standalone mode")
		}
		opened = append(opened, redisURL)
		return &fakeLuaScriptLoader{targets: map[string]*fakeLuaScriptTarget{"": {}}}, nil
	}

	var stdout, stderr bytes.Buffer
	rc := run([]string{"load-lua-scripts", "--redis-url", "redis://node1:6379/0, redis://node2:6379/0"}, strings.NewReader(""), &stdout, &stderr)
	if rc != 0 {
		t.Fatalf("rc=%d, stderr=%s", rc, stderr.String())
	}
	if len(opened) != 2 || opened[0] != "redis://node1:6379/0" || opened[1] != "redis://node2:6379/0" {
		t.Fatalf("opened=%#v", opened)
	}
}

func TestOpenLuaScriptLoaderStandaloneAndCluster(t *testing.T) {
	standalone, err := openLuaScriptLoader("redis://127.0.0.1:6379/0", false)
	if err != nil {
		t.Fatalf("standalone open: %v", err)
	}
	_ = standalone.Close()

	cluster, err := openLuaScriptLoader("redis://127.0.0.1:6379?addr=127.0.0.1:6380", true)
	if err != nil {
		t.Fatalf("cluster open: %v", err)
	}
	_ = cluster.Close()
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
	if rc := run([]string{"load-lua-scripts", "--cluster", "--redis-url", "://bad-url"}, strings.NewReader(""), &stdout, &stderr); rc != 1 {
		t.Fatalf("invalid cluster url rc=%d, want 1", rc)
	}

	orig := openLuaScriptLoader
	t.Cleanup(func() { openLuaScriptLoader = orig })

	openLuaScriptLoader = func(string, bool) (luaScriptLoader, error) {
		return &fakeLuaScriptLoader{targets: map[string]*fakeLuaScriptTarget{}}, nil
	}
	if rc := run([]string{"load-lua-scripts", "--cluster", "--redis-url", "redis://127.0.0.1:6379"}, strings.NewReader(""), &stdout, &stderr); rc != 1 {
		t.Fatalf("zero targets rc=%d, want 1", rc)
	}

	openLuaScriptLoader = func(string, bool) (luaScriptLoader, error) {
		return &fakeLuaScriptLoader{targets: map[string]*fakeLuaScriptTarget{"127.0.0.1:6379": {failOn: 1, failErr: errors.New("boom")}}}, nil
	}
	if rc := run([]string{"load-lua-scripts", "--redis-url", "redis://127.0.0.1:6379/0"}, strings.NewReader(""), &stdout, &stderr); rc != 1 {
		t.Fatalf("script load error rc=%d, want 1", rc)
	}

	openLuaScriptLoader = func(string, bool) (luaScriptLoader, error) {
		return &fakeLuaScriptLoader{targets: map[string]*fakeLuaScriptTarget{"127.0.0.1:6379": {badSHA: true}}}, nil
	}
	if rc := run([]string{"load-lua-scripts", "--redis-url", "redis://127.0.0.1:6379/0"}, strings.NewReader(""), &stdout, &stderr); rc != 1 {
		t.Fatalf("sha mismatch rc=%d, want 1", rc)
	}
}
