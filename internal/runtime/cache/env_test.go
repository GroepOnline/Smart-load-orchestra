package cache

import (
	"path/filepath"
	"slices"
	"testing"
)

func TestAppendModCacheRWFlag(t *testing.T) {
	if got := AppendModCacheRWFlag(""); got != "-modcacherw" {
		t.Fatalf("empty: got %q", got)
	}
	if got := AppendModCacheRWFlag("-trimpath"); got != "-trimpath -modcacherw" {
		t.Fatalf("append: got %q", got)
	}
	if got := AppendModCacheRWFlag(" -modcacherw -trimpath "); got != "-modcacherw -trimpath" {
		t.Fatalf("existing: got %q", got)
	}
}

func TestExecutableEnvAndSandboxMountPaths(t *testing.T) {
	t.Setenv("TEST_ALLOW_VAR", "val1")
	t.Setenv("GOFLAGS", "-trimpath")
	ws := t.TempDir()

	env, err := ExecutableEnv(ws, []string{"TEST_ALLOW_VAR", "GOFLAGS", "MISSING_VAR"}, nil)
	if err != nil {
		t.Fatalf("ExecutableEnv(nil lease): %v", err)
	}
	for _, want := range []string{
		"TEST_ALLOW_VAR=val1",
		"GOFLAGS=-trimpath -modcacherw",
		"GOCACHE=" + filepath.Join(ws, "cache", "go-build"),
		"GOMODCACHE=" + filepath.Join(ws, "cache", "go-mod"),
		"GIT_TERMINAL_PROMPT=0",
	} {
		if !slices.Contains(env, want) {
			t.Fatalf("missing %q in %v", want, env)
		}
	}

	lease := &CacheLease{
		CacheRoot:        "/cache-root",
		GoBuildDir:       "/cache-root/go-build",
		GoModDir:         "/cache-root/go-mod",
		XDGDir:           "/cache-root/xdg",
		ForeignTierRoots: []string{"/cache-root/untrusted"},
		Persistent:       true,
	}
	leaseEnv, err := ExecutableEnv(ws, []string{"GOFLAGS"}, lease)
	if err != nil {
		t.Fatalf("ExecutableEnv(lease): %v", err)
	}
	if !slices.Contains(leaseEnv, "GOCACHE=/cache-root/go-build") || !slices.Contains(leaseEnv, "XDG_CACHE_HOME=/cache-root/xdg") {
		t.Fatalf("unexpected lease env: %v", leaseEnv)
	}

	if h, r, a := SandboxMountPaths(nil); h != nil || r != "" || a != nil {
		t.Fatalf("expected empty mount paths for nil lease, got %v %q %v", h, r, a)
	}
	hidden, root, allowed := SandboxMountPaths(lease)
	if root != "/cache-root" || len(hidden) != 1 || len(allowed) != 3 {
		t.Fatalf("unexpected mount paths: hidden=%v root=%q allowed=%v", hidden, root, allowed)
	}
}
