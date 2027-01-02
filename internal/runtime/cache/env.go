package cache

import (
	"os"
	"path/filepath"
	"strings"

	runtimeoutputs "github.com/GroepOnline/Smart-load-orchestra/internal/runtime/outputs"
)

// AppendModCacheRWFlag ensures -modcacherw is present in GOFLAGS so Go module
// caches remain writable and cleanly removable on workspace teardown.
func AppendModCacheRWFlag(existing string) string {
	tokens := strings.Fields(existing)
	for _, tok := range tokens {
		if tok == "-modcacherw" || tok == "--modcacherw" || tok == "-modcacherw=true" || tok == "--modcacherw=true" {
			return strings.TrimSpace(existing)
		}
	}
	if len(tokens) == 0 {
		return "-modcacherw"
	}
	return strings.TrimSpace(existing) + " -modcacherw"
}

// ExecutableEnv builds the sanitized process environment for an attempt,
// wiring cache directories from lease when present or workspace-local defaults.
func ExecutableEnv(workspace string, allow []string, lease *CacheLease) ([]string, error) {
	home := filepath.Join(workspace, "home")
	tmp := filepath.Join(workspace, "tmp")
	artifacts := filepath.Join(workspace, "artifacts")
	dirs := []string{home, tmp, artifacts}
	var xdgDir, goBuildDir, goModDir string
	if lease == nil {
		cacheRoot := filepath.Join(workspace, "cache")
		xdgDir = cacheRoot
		goBuildDir = filepath.Join(cacheRoot, "go-build")
		goModDir = filepath.Join(cacheRoot, "go-mod")
		dirs = append(dirs, cacheRoot, goBuildDir, goModDir)
	} else {
		xdgDir = lease.XDGDir
		goBuildDir = lease.GoBuildDir
		goModDir = lease.GoModDir
	}
	for _, dir := range dirs {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return nil, err
		}
	}
	outputFile, err := runtimeoutputs.PrepareFile(workspace)
	if err != nil {
		return nil, err
	}
	summaryFile, err := runtimeoutputs.PrepareSummaryFile(workspace)
	if err != nil {
		return nil, err
	}
	env := make([]string, 0, len(allow)+13)
	var goflags string
	for _, name := range allow {
		value, ok := os.LookupEnv(name)
		if !ok {
			continue
		}
		if name == "GOFLAGS" {
			goflags = value
			continue
		}
		env = append(env, name+"="+value)
	}
	env = append(env,
		"HOME="+home,
		"XDG_CACHE_HOME="+xdgDir,
		"GOCACHE="+goBuildDir,
		"GOMODCACHE="+goModDir,
		"GOFLAGS="+AppendModCacheRWFlag(goflags),
		"TMPDIR="+tmp,
		"CHEF_ARTIFACT_DIR="+artifacts,
		runtimeoutputs.ChefOutputEnvVar+"="+outputFile,
		runtimeoutputs.GitHubOutputEnvVar+"="+outputFile,
		runtimeoutputs.ChefStepSummaryEnvVar+"="+summaryFile,
		runtimeoutputs.GitHubStepSummaryEnvVar+"="+summaryFile,
		"GIT_TERMINAL_PROMPT=0",
	)
	return env, nil
}

// SandboxMountPaths returns foreign-tier hidden paths and the masked cache root
// with allowed writable bind paths for a CacheLease.
func SandboxMountPaths(lease *CacheLease) (hidden []string, maskedRoot string, allowed []string) {
	if lease == nil {
		return nil, "", nil
	}
	if len(lease.ForeignTierRoots) > 0 {
		hidden = append(hidden, lease.ForeignTierRoots...)
	}
	if lease.CacheRoot != "" {
		maskedRoot = lease.CacheRoot
		if lease.Persistent {
			for _, dir := range []string{lease.GoBuildDir, lease.GoModDir, lease.XDGDir} {
				if dir != "" {
					allowed = append(allowed, dir)
				}
			}
		}
	}
	return hidden, maskedRoot, allowed
}
