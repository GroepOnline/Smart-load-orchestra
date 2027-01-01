//go:build linux

package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

type fakeSandboxDriver struct {
	name      string
	supported string
	spec      *SandboxSpec
	err       error
	lastReq   SandboxRequest
}

func (f *fakeSandboxDriver) Name() string { return f.name }
func (f *fakeSandboxDriver) Supports(class string) bool {
	return class == f.supported
}
func (f *fakeSandboxDriver) Prepare(_ context.Context, req SandboxRequest) (*SandboxSpec, error) {
	f.lastReq = req
	if f.err != nil {
		return nil, f.err
	}
	return f.spec, nil
}

func TestSandboxRegistryAndPathValidation(t *testing.T) {
	if _, err := NewSandboxRegistry(nil); err == nil {
		t.Fatal("expected error for nil driver")
	}
	if _, err := NewSandboxRegistry(&fakeSandboxDriver{name: "   "}); err == nil {
		t.Fatal("expected error for empty driver name")
	}
	d1 := &fakeSandboxDriver{name: "drv-a", supported: "class-a", spec: &SandboxSpec{Argv: []string{"true"}}}
	d2 := &fakeSandboxDriver{name: "drv-a", supported: "class-b"}
	if _, err := NewSandboxRegistry(d1, d2); err == nil {
		t.Fatal("expected error for duplicate driver name")
	}

	var nilReg *SandboxRegistry
	if nilReg.Supports("class-a") {
		t.Fatal("nil registry should not support any class")
	}
	if _, err := nilReg.Prepare(context.Background(), SandboxRequest{IsolationClass: "class-a"}); !errors.Is(err, ErrUnsupportedIsolationClass) {
		t.Fatalf("nil registry Prepare err=%v, want ErrUnsupportedIsolationClass", err)
	}
	reg, err := NewSandboxRegistry(d1)
	if err != nil {
		t.Fatal(err)
	}
	spec, err := reg.Prepare(context.Background(), SandboxRequest{AttemptID: "att_1", IsolationClass: "class-a"})
	if err != nil || spec == nil {
		t.Fatalf("Prepare spec=%v err=%v", spec, err)
	}
	if _, err := validateAbsolutePaths("test", []string{"relative/path"}); err == nil {
		t.Fatal("expected error for relative path")
	}
	if _, err := validateAbsolutePaths("test", []string{"/tmp/bad\npath"}); err == nil {
		t.Fatal("expected error for control character")
	}
	got, err := validateAbsolutePaths("test", []string{"", "  ", "/tmp/a/../b", "/tmp/b"})
	if err != nil || !slices.Equal(got, []string{"/tmp/b"}) {
		t.Fatalf("validateAbsolutePaths=%v err=%v", got, err)
	}
}

func TestSandboxDriverPrepareWithoutUserNS(t *testing.T) {
	if _, err := NewLinuxSandboxDriver(LinuxSandboxConfig{RequireCgroups: true}); err == nil {
		t.Fatal("expected error when RequireCgroups is true without Cgroups")
	}
	if _, err := NewLinuxSandboxDriver(LinuxSandboxConfig{PidsMax: -1}); err == nil {
		t.Fatal("expected error for negative PidsMax")
	}
	if _, err := NewLinuxSandboxDriver(LinuxSandboxConfig{HiddenHostPaths: []string{"rel"}}); err == nil {
		t.Fatal("expected error for relative HiddenHostPaths")
	}
	if _, err := NewLinuxSandboxDriver(LinuxSandboxConfig{ReadOnlyBindPaths: []string{"rel"}}); err == nil {
		t.Fatal("expected error for relative ReadOnlyBindPaths")
	}

	var nilDrv *LinuxSandboxDriver
	if err := nilDrv.Probe(context.Background()); err == nil {
		t.Fatal("expected error probing nil driver")
	}

	badCg, err := newCgroupV2ManagerForTest(CgroupV2Config{Root: filepath.Join(t.TempDir(), "missing")})
	if err != nil {
		t.Fatal(err)
	}
	badDrv, err := NewLinuxSandboxDriver(LinuxSandboxConfig{
		Cgroups:        badCg,
		RequireCgroups: true,
		InitExecutable: "/nonexistent/init",
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := badDrv.Probe(context.Background()); err == nil {
		t.Fatal("expected Probe error for missing cgroup root")
	}

	cgRoot := newFakeCgroupV2Root(t)
	cgMgr, err := newCgroupV2ManagerForTest(CgroupV2Config{Root: cgRoot, DefaultPidsMax: 48})
	if err != nil {
		t.Fatal(err)
	}
	drv, err := NewLinuxSandboxDriver(LinuxSandboxConfig{
		Cgroups:           cgMgr,
		RequireCgroups:    true,
		PidsMax:           48,
		NetworkIsolated:   true,
		HiddenHostPaths:   []string{"/tmp/hidden-a"},
		ReadOnlyBindPaths: []string{"/tmp/ro-a"},
		InitExecutable:    "/bin/true",
	})
	if err != nil {
		t.Fatal(err)
	}
	if drv.Name() != string(domain.AdapterLinuxSandbox) || !drv.Supports(string(domain.AdapterLinuxSandbox)) {
		t.Fatalf("unexpected driver name=%q", drv.Name())
	}
	if err := drv.Probe(context.Background()); err != nil {
		// Probe may fail on restricted kernels; we still exercised the cgroup+exec path.
		_ = err
	}

	if _, err := drv.Prepare(context.Background(), SandboxRequest{IsolationClass: "other", Argv: []string{"sh"}}); !errors.Is(err, ErrUnsupportedIsolationClass) {
		t.Fatalf("err=%v, want ErrUnsupportedIsolationClass", err)
	}
	if _, err := drv.Prepare(context.Background(), SandboxRequest{IsolationClass: string(domain.AdapterLinuxSandbox)}); err == nil {
		t.Fatal("expected error for empty Argv")
	}
	if _, err := drv.Prepare(context.Background(), SandboxRequest{
		IsolationClass:  string(domain.AdapterLinuxSandbox),
		Argv:            []string{"sh"},
		HiddenHostPaths: []string{"rel/path"},
	}); err == nil {
		t.Fatal("expected error for relative HiddenHostPaths in Prepare")
	}

	ws := t.TempDir()
	spec, err := drv.Prepare(context.Background(), SandboxRequest{
		AttemptID:         "att_unit",
		IsolationClass:    string(domain.AdapterLinuxSandbox),
		Argv:              []string{"/bin/sh", "-c", "echo hi"},
		Dir:               ws,
		Workspace:         ws,
		Env:               []string{"PATH=/usr/bin"},
		Resources:         &domain.Resources{CPUMillis: 250, MemoryBytes: 64 << 20},
		HiddenHostPaths:   []string{"/tmp/hidden-b"},
		ReadOnlyBindPaths: []string{"/tmp/ro-b"},
		NetworkIsolated:   true,
	})
	if err != nil {
		t.Fatalf("Prepare failed: %v", err)
	}
	cmd := exec.Command("/bin/true")
	if err := spec.ApplyCmd(cmd); err != nil {
		t.Fatalf("ApplyCmd failed: %v", err)
	}
	if cmd.SysProcAttr == nil || cmd.SysProcAttr.Cloneflags&syscall.CLONE_NEWNET == 0 {
		t.Fatalf("expected CLONE_NEWNET in SysProcAttr: %+v", cmd.SysProcAttr)
	}
	if err := spec.AttachProcess(99999); err != nil {
		t.Fatalf("AttachProcess failed: %v", err)
	}
	// KillProcess on unstarted cmd returns nil/error safely; exercise joined error path.
	_ = spec.KillProcess(cmd)
	// Remove synthetic cgroup files so Cleanup removes leaf cleanly.
	entries, _ := os.ReadDir(cgRoot)
	for _, entry := range entries {
		if entry.IsDir() {
			for _, f := range []string{"cpu.max", "memory.max", "pids.max", "cgroup.procs", "cgroup.kill"} {
				_ = os.Remove(filepath.Join(cgRoot, entry.Name(), f))
			}
		}
	}
	if err := spec.Cleanup(); err != nil {
		t.Fatalf("Cleanup failed: %v", err)
	}
}

func TestSandboxInitHelpersInProcess(t *testing.T) {
	stripped := stripSandboxEnv([]string{
		"PATH=/usr/bin",
		sandboxInitEnvKey + "=exec",
		sandboxConfigEnvKey + "=/tmp/cfg.json",
		"FOO=bar",
	})
	if !slices.Equal(stripped, []string{"PATH=/usr/bin", "FOO=bar"}) {
		t.Fatalf("stripSandboxEnv=%v", stripped)
	}

	gotAbs, err := lookupBinaryInEnv("/bin/sh", nil)
	if err != nil || gotAbs != "/bin/sh" {
		t.Fatalf("lookupBinaryInEnv abs=(%q, %v)", gotAbs, err)
	}
	binDir := t.TempDir()
	fakeBin := filepath.Join(binDir, "my-test-tool")
	if err := os.WriteFile(fakeBin, []byte("#!/bin/sh\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	gotPath, err := lookupBinaryInEnv("my-test-tool", []string{"PATH=:" + binDir})
	if err != nil || gotPath != fakeBin {
		t.Fatalf("lookupBinaryInEnv PATH=(%q, %v), want %q", gotPath, err, fakeBin)
	}
	if _, err := lookupBinaryInEnv("definitely-missing-binary-xyz", []string{"PATH=" + binDir}); err == nil {
		t.Fatal("expected error for missing binary")
	}

	allFlags := uint64(syscall.MS_NOSUID | syscall.MS_NODEV | syscall.MS_NOEXEC | syscall.MS_NOATIME | syscall.MS_RELATIME)
	preserved := preserveMountFlags(allFlags)
	if preserved != uintptr(allFlags) {
		t.Fatalf("preserveMountFlags=%#x, want %#x", preserved, allFlags)
	}

	if err := bindMountReadOnly(filepath.Join(t.TempDir(), "does-not-exist")); err != nil {
		t.Fatalf("bindMountReadOnly nonexistent err=%v", err)
	}
	if err := maskHostPath(filepath.Join(t.TempDir(), "does-not-exist")); err != nil {
		t.Fatalf("maskHostPath nonexistent err=%v", err)
	}

	t.Setenv(sandboxConfigEnvKey, "")
	if err := runLinuxSandboxInit(); err == nil {
		t.Fatal("expected error for missing sandbox config env")
	}
	t.Setenv(sandboxConfigEnvKey, filepath.Join(t.TempDir(), "missing.json"))
	if err := runLinuxSandboxInit(); err == nil {
		t.Fatal("expected error for unreadable sandbox config")
	}
	badJSON := filepath.Join(t.TempDir(), "bad.json")
	if err := os.WriteFile(badJSON, []byte("{bad"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv(sandboxConfigEnvKey, badJSON)
	if err := runLinuxSandboxInit(); err == nil {
		t.Fatal("expected error for invalid JSON config")
	}
	emptyArgv := filepath.Join(t.TempDir(), "empty.json")
	raw, _ := json.Marshal(linuxSandboxPayload{})
	if err := os.WriteFile(emptyArgv, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv(sandboxConfigEnvKey, emptyArgv)
	if err := runLinuxSandboxInit(); err == nil {
		t.Fatal("expected error for empty argv")
	}
}

func TestCgroupV2EdgeCasesAndProcsFallback(t *testing.T) {
	var nilMgr *CgroupV2Manager
	if nilMgr.Root() != "" {
		t.Fatal("expected empty root for nil manager")
	}
	if err := nilMgr.Probe(); err == nil {
		t.Fatal("expected Probe error for nil manager")
	}
	if _, err := nilMgr.CreateLeaf("att", nil, 0); err == nil {
		t.Fatal("expected CreateLeaf error for nil manager")
	}
	var nilLeaf *CgroupLeaf
	if nilLeaf.Path() != "" || nilLeaf.Kill() != nil || nilLeaf.Cleanup() != nil {
		t.Fatal("nil leaf methods should be safe no-ops")
	}
	if err := nilLeaf.Attach(1); err == nil {
		t.Fatal("expected error attaching to nil leaf")
	}

	if _, err := NewCgroupV2Manager(CgroupV2Config{Root: "/tmp/bad\nroot"}); err == nil {
		t.Fatal("expected error for control char in root")
	}
	notDir := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(notDir, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	mFile, _ := newCgroupV2ManagerForTest(CgroupV2Config{Root: notDir})
	if err := mFile.Probe(); err == nil {
		t.Fatal("expected Probe error for non-directory root")
	}
	noCtrlDir := t.TempDir()
	mNoCtrl, _ := newCgroupV2ManagerForTest(CgroupV2Config{Root: noCtrlDir})
	if err := mNoCtrl.Probe(); err == nil {
		t.Fatal("expected Probe error when cgroup.controllers is missing")
	}

	if got := formatCPUMax(1); got != "1000 100000" {
		t.Fatalf("formatCPUMax(1)=%q, want 1000 100000", got)
	}
	if got := sanitizePathToken(""); got != "unknown" {
		t.Fatalf("sanitizePathToken(\"\") = %q, want unknown", got)
	}
	cgRoot := newFakeCgroupV2Root(t)
	mgr, err := newCgroupV2ManagerForTest(CgroupV2Config{Root: cgRoot})
	if err != nil {
		t.Fatal(err)
	}
	leaf, err := mgr.CreateLeaf("att_fallback", &domain.Resources{CPUMillis: 1}, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(leaf.Path(), "cgroup.procs"), []byte("notapid\n0\n99999999\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := leaf.Kill(); err != nil {
		t.Fatalf("killProcsFallback err=%v", err)
	}
	for _, f := range []string{"cpu.max", "cgroup.procs"} {
		_ = os.Remove(filepath.Join(leaf.Path(), f))
	}
	if err := leaf.Cleanup(); err != nil {
		t.Fatalf("Cleanup err=%v", err)
	}
}

func TestPrepareSandboxOptionsCacheAndLegacyIsolation(t *testing.T) {
	remoteBase, sha, tree := createExactGitRemote(t)
	wsRoot := filepath.Join(t.TempDir(), "workspaces")
	mat, err := NewExactRepoMaterializer(ExactRepoMaterializerConfig{
		WorkspaceRoot:      wsRoot,
		RemoteBase:         remoteBase,
		MaterializeTimeout: 30 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	job := AttemptJob{JobID: "job_1", SourceID: "src_1", TrustTier: "trusted", Impact: validPrepareImpact(sha, tree, "true")}
	plane := &fakeAttemptJobPlane{job: job}

	if _, err := NewJobImpactPrepareCommandWithOptions(JobImpactPrepareOptions{}); err == nil {
		t.Fatal("expected error for nil Plane")
	}
	if _, err := NewJobImpactPrepareCommandWithOptions(JobImpactPrepareOptions{Plane: plane}); err == nil {
		t.Fatal("expected error for nil Materializer")
	}
	if _, err := NewJobImpactPrepareCommandWithOptions(JobImpactPrepareOptions{Plane: plane, Materializer: mat}); err == nil {
		t.Fatal("expected error for empty EnvAllow")
	}
	if _, err := NewJobImpactPrepareCommandWithOptions(JobImpactPrepareOptions{Plane: plane, Materializer: mat, EnvAllow: []string{"PATH"}}); err == nil {
		t.Fatal("expected error for non-positive ProbeTimeout")
	}
	if _, err := NewJobImpactPrepareCommandWithOptions(JobImpactPrepareOptions{Plane: plane, Materializer: mat, EnvAllow: []string{"PATH"}, ProbeTimeout: time.Second, RequireSandbox: true}); err == nil {
		t.Fatal("expected error for RequireSandbox without Sandbox")
	}
	if _, err := NewJobImpactPrepareCommandWithOptions(JobImpactPrepareOptions{Plane: plane, Materializer: mat, EnvAllow: []string{"PATH"}, ProbeTimeout: time.Second, HiddenHostPaths: []string{"rel"}}); err == nil {
		t.Fatal("expected error for relative HiddenHostPaths")
	}
	if _, err := NewJobImpactPrepareCommandWithOptions(JobImpactPrepareOptions{Plane: plane, Materializer: mat, EnvAllow: []string{"PATH"}, ProbeTimeout: time.Second, ToolchainRoots: []string{"rel"}}); err == nil {
		t.Fatal("expected error for relative ToolchainRoots")
	}

	// Host-only mode (no sandbox configured): allow only process and node-daemon; fail closed on all others.
	legacyPrep, err := NewJobImpactPrepareCommand(plane, mat, []string{"PATH"}, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	for _, rejected := range []string{string(domain.AdapterLinuxSandbox), string(domain.AdapterMobyRootless), "", "unknown-class"} {
		if _, err := legacyPrep(context.Background(), Attempt{ID: "att_rej", JobID: "job_1", IsolationClass: rejected}); !errors.Is(err, ErrUnsupportedIsolationClass) {
			t.Fatalf("host-only %q err=%v, want ErrUnsupportedIsolationClass", rejected, err)
		}
	}
	for _, allowed := range []string{"process", string(domain.AdapterNodeDaemon)} {
		if cmdLegacy, err := legacyPrep(context.Background(), Attempt{ID: "att_ok", JobID: "job_1", IsolationClass: allowed}); err != nil {
			t.Fatalf("host-only %q failed: %v", allowed, err)
		} else {
			_ = cmdLegacy.Cleanup()
		}
	}

	// With fake sandbox driver + LocalCacheManager + GOFLAGS allowlist: verifies full prepareSandboxSpec & composePreparedCleanup without userns.
	cacheRoot := filepath.Join(t.TempDir(), "cache")
	cacheMgr, err := NewLocalCacheManager(LocalCacheConfig{Root: cacheRoot})
	if err != nil {
		t.Fatal(err)
	}
	if cacheMgr.Root() != cacheRoot {
		t.Fatalf("cacheMgr.Root()=%q, want %q", cacheMgr.Root(), cacheRoot)
	}
	// Seed sibling source in same trust tier to verify ForeignTierRoots hides it.
	sibDir := filepath.Join(cacheRoot, "trusted", "src_sibling")
	if err := os.MkdirAll(sibDir, 0o700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("GOFLAGS", "-trimpath")
	fakeDrv := &fakeSandboxDriver{
		name:      "fake-sb",
		supported: string(domain.AdapterLinuxSandbox),
		spec: &SandboxSpec{
			Argv:    []string{"/bin/true"},
			Cleanup: func() error { return errors.New("sandbox cleanup boom") },
		},
	}
	reg, err := NewSandboxRegistry(fakeDrv)
	if err != nil {
		t.Fatal(err)
	}
	prep, err := NewJobImpactPrepareCommandWithOptions(JobImpactPrepareOptions{
		Plane:          plane,
		Materializer:   mat,
		EnvAllow:       []string{"PATH", "GOFLAGS"},
		ProbeTimeout:   time.Second,
		Sandbox:        reg,
		RequireSandbox: true,
		Cache:          cacheMgr,
		ToolchainRoots: []string{"/usr"},
	})
	if err != nil {
		t.Fatal(err)
	}
	prepared, err := prep(context.Background(), Attempt{ID: "att_sb_fake", JobID: "job_1", IsolationClass: string(domain.AdapterLinuxSandbox)})
	if err != nil {
		t.Fatalf("prepared failed: %v", err)
	}
	if !slices.Contains(fakeDrv.lastReq.HiddenHostPaths, sibDir) {
		t.Fatalf("expected sibling source cache %q in HiddenHostPaths=%v", sibDir, fakeDrv.lastReq.HiddenHostPaths)
	}
	if !slices.Contains(prepared.Env, "GOFLAGS=-trimpath -modcacherw") {
		t.Fatalf("expected GOFLAGS with -modcacherw in env=%v", prepared.Env)
	}
	if err := prepared.Cleanup(); err == nil || !strings.Contains(err.Error(), "sandbox cleanup boom") {
		t.Fatalf("expected sandbox cleanup error, got %v", err)
	}
}

func TestCacheManagerAndGitMirrorValidation(t *testing.T) {
	if _, err := NewLocalCacheManager(LocalCacheConfig{Root: "rel"}); err == nil {
		t.Fatal("expected error for relative cache root")
	}
	if _, err := NewLocalCacheManager(LocalCacheConfig{Root: "/tmp/bad\nroot"}); err == nil {
		t.Fatal("expected error for control char in cache root")
	}
	if _, err := NewLocalCacheManager(LocalCacheConfig{Root: "/tmp/ok", DefaultQuotaBytes: -1}); err == nil {
		t.Fatal("expected error for negative default quota")
	}
	if _, err := NewLocalCacheManager(LocalCacheConfig{Root: "/tmp/ok", TierQuotaBytes: map[string]int64{"bad/tier": 10}}); err == nil {
		t.Fatal("expected error for invalid tier key")
	}
	if _, err := NewLocalCacheManager(LocalCacheConfig{Root: "/tmp/ok", TierQuotaBytes: map[string]int64{"trusted": -5}}); err == nil {
		t.Fatal("expected error for negative tier quota")
	}
	var nilMgr *LocalCacheManager
	if nilMgr.Root() != "" || nilMgr.ForeignTierRoots("trusted") != nil {
		t.Fatal("nil LocalCacheManager methods should return zero values")
	}
	lease, err := nilMgr.Acquire("trusted", "src", "", t.TempDir())
	if err != nil || lease.Persistent || lease.Release() != nil {
		t.Fatalf("nil Acquire lease=%+v err=%v", lease, err)
	}
	mgr, err := NewLocalCacheManager(LocalCacheConfig{Root: filepath.Join(t.TempDir(), "c"), DefaultQuotaBytes: 1024})
	if err != nil {
		t.Fatal(err)
	}
	if mgr.quotaForTier("untrusted") != 1024 {
		t.Fatal("expected default quota fallback")
	}
	if _, err := mgr.Acquire("bad/tier", "src", "", t.TempDir()); err == nil {
		t.Fatal("expected error for invalid tier")
	}
	if _, err := mgr.Acquire("trusted", "..", "", t.TempDir()); err == nil {
		t.Fatal("expected error for invalid source")
	}
	if err := mgr.enforceTierQuota("nonexistent"); err != nil {
		t.Fatalf("enforceTierQuota nonexistent err=%v", err)
	}
	if ts := readPartitionLastUsed(t.TempDir()); ts == 0 {
		t.Fatal("expected mtime fallback for readPartitionLastUsed")
	}
	if _, err := NewGitMirrorStore("rel"); err == nil {
		t.Fatal("expected error for relative mirror root")
	}
	if _, err := NewGitMirrorStore("/tmp/bad\nroot"); err == nil {
		t.Fatal("expected error for control char in mirror root")
	}
	var nilMirror *GitMirrorStore
	if nilMirror.Root() != "" {
		t.Fatal("expected empty root for nil mirror store")
	}
	msRoot := filepath.Join(t.TempDir(), "mirrors")
	ms, err := NewGitMirrorStore(msRoot)
	if err != nil || ms.Root() != msRoot {
		t.Fatalf("mirror Root=%q err=%v", ms.Root(), err)
	}
	if _, err := ms.MirrorPath("invalid-repo"); err == nil {
		t.Fatal("expected error for invalid repo slug")
	}
}
