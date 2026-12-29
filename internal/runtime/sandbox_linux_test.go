//go:build linux

package runtime

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

// newCgroupV2ManagerForTest constructs a CgroupV2Manager backed by an explicit
// synthetic cgroup root directory for unit tests without relaxing production
// mount-root enforcement in NewCgroupV2Manager.
func newCgroupV2ManagerForTest(cfg CgroupV2Config) (*CgroupV2Manager, error) {
	cleaned, err := validateCgroupV2Config(cfg)
	if err != nil {
		return nil, err
	}
	return &CgroupV2Manager{
		root:           cleaned,
		mountRoot:      cleaned,
		defaultPidsMax: cfg.DefaultPidsMax,
	}, nil
}

func newFakeCgroupV2Root(t *testing.T) string {
	t.Helper()
	root := filepath.Join(t.TempDir(), "cgroup-v2")
	if err := os.MkdirAll(root, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "cgroup.controllers"), []byte("cpu memory pids\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "cgroup.subtree_control"), []byte("cpu memory pids\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	return root
}

func TestCgroupV2ManagerLimitsAttachKillAndCleanup(t *testing.T) {
	if _, err := NewCgroupV2Manager(CgroupV2Config{Root: "relative/path"}); err == nil {
		t.Fatal("expected error for relative cgroup root")
	}
	if _, err := NewCgroupV2Manager(CgroupV2Config{Root: "/tmp/bad", DefaultPidsMax: -1}); err == nil {
		t.Fatal("expected error for negative DefaultPidsMax")
	}

	root := newFakeCgroupV2Root(t)
	mgr, err := newCgroupV2ManagerForTest(CgroupV2Config{Root: root, DefaultPidsMax: 64})
	if err != nil {
		t.Fatal(err)
	}
	if mgr.Root() != root {
		t.Fatalf("root=%q, want %q", mgr.Root(), root)
	}
	if err := mgr.Probe(); err != nil {
		t.Fatalf("probe failed: %v", err)
	}

	leaf, err := mgr.CreateLeaf("att_01/unsafe", &domain.Resources{
		CPUMillis:   500,
		MemoryBytes: 128 * 1024 * 1024,
	}, 0)
	if err != nil {
		t.Fatal(err)
	}
	cpuRaw, err := os.ReadFile(filepath.Join(leaf.Path(), "cpu.max"))
	if err != nil || strings.TrimSpace(string(cpuRaw)) != "50000 100000" {
		t.Fatalf("cpu.max=%q err=%v", string(cpuRaw), err)
	}
	memRaw, err := os.ReadFile(filepath.Join(leaf.Path(), "memory.max"))
	if err != nil || strings.TrimSpace(string(memRaw)) != "134217728" {
		t.Fatalf("memory.max=%q err=%v", string(memRaw), err)
	}
	pidsRaw, err := os.ReadFile(filepath.Join(leaf.Path(), "pids.max"))
	if err != nil || strings.TrimSpace(string(pidsRaw)) != "64" {
		t.Fatalf("pids.max=%q err=%v", string(pidsRaw), err)
	}

	if err := leaf.Attach(0); err == nil {
		t.Fatal("expected error attaching invalid pid 0")
	}
	if err := leaf.Attach(4242); err != nil {
		t.Fatal(err)
	}
	procsRaw, err := os.ReadFile(filepath.Join(leaf.Path(), "cgroup.procs"))
	if err != nil || strings.TrimSpace(string(procsRaw)) != "4242" {
		t.Fatalf("cgroup.procs=%q err=%v", string(procsRaw), err)
	}

	// Simulate kernel cgroup.kill file presence and verify Kill writes "1".
	killPath := filepath.Join(leaf.Path(), "cgroup.kill")
	if err := os.WriteFile(killPath, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := leaf.Kill(); err != nil {
		t.Fatal(err)
	}
	killRaw, err := os.ReadFile(killPath)
	if err != nil || strings.TrimSpace(string(killRaw)) != "1" {
		t.Fatalf("cgroup.kill=%q err=%v", string(killRaw), err)
	}

	// Remove leaf files (real kernel removes virtual files automatically when
	// rmdir'ing a cgroup directory; in tmpfs we clear our synthetic files).
	for _, name := range []string{"cpu.max", "memory.max", "pids.max", "cgroup.procs", "cgroup.kill"} {
		_ = os.Remove(filepath.Join(leaf.Path(), name))
	}
	if err := leaf.Cleanup(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(leaf.Path()); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("leaf still exists after cleanup: %v", err)
	}
	// Idempotent second cleanup.
	if err := leaf.Cleanup(); err != nil {
		t.Fatal(err)
	}
}

func TestSandboxRegistryFailsClosedOnUnknownIsolationClass(t *testing.T) {
	drv, err := NewLinuxSandboxDriver(LinuxSandboxConfig{})
	if err != nil {
		t.Fatal(err)
	}
	reg, err := NewSandboxRegistry(drv)
	if err != nil {
		t.Fatal(err)
	}
	if !reg.Supports(string(domain.AdapterLinuxSandbox)) {
		t.Fatal("expected registry to support linux-sandbox")
	}
	if reg.Supports("kata-vm") || reg.Supports("") {
		t.Fatal("registry unexpectedly supported unknown or empty isolation class")
	}
	if _, err := reg.Prepare(context.Background(), SandboxRequest{
		AttemptID:      "att_1",
		IsolationClass: "moby-rootless",
		Argv:           []string{"sh", "-c", "true"},
	}); !errors.Is(err, ErrUnsupportedIsolationClass) {
		t.Fatalf("err=%v, want ErrUnsupportedIsolationClass", err)
	}
	if _, err := reg.Prepare(context.Background(), SandboxRequest{
		AttemptID:      "att_1",
		IsolationClass: "",
		Argv:           []string{"sh", "-c", "true"},
	}); !errors.Is(err, ErrUnsupportedIsolationClass) {
		t.Fatalf("empty class err=%v, want ErrUnsupportedIsolationClass", err)
	}
}

func TestJobImpactPrepareFailsClosedOnUnsupportedIsolationClass(t *testing.T) {
	remoteBase, sha, tree := createExactGitRemote(t)
	workspaceRoot := filepath.Join(t.TempDir(), "workspaces")
	materializer, err := NewExactRepoMaterializer(ExactRepoMaterializerConfig{
		WorkspaceRoot:      workspaceRoot,
		RemoteBase:         remoteBase,
		MaterializeTimeout: 30 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	drv, err := NewLinuxSandboxDriver(LinuxSandboxConfig{})
	if err != nil {
		t.Fatal(err)
	}
	reg, err := NewSandboxRegistry(drv)
	if err != nil {
		t.Fatal(err)
	}
	job := AttemptJob{JobID: "job_test", SourceID: "src_1", TrustTier: "trusted", Impact: validPrepareImpact(sha, tree, "true")}
	prepare, err := NewJobImpactPrepareCommandWithOptions(JobImpactPrepareOptions{
		Plane:          &fakeAttemptJobPlane{job: job},
		Materializer:   materializer,
		EnvAllow:       []string{"PATH"},
		ProbeTimeout:   time.Second,
		Sandbox:        reg,
		RequireSandbox: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := prepare(context.Background(), Attempt{ID: "att_bad", JobID: "job_test", IsolationClass: "unsupported-class"}); !errors.Is(err, ErrUnsupportedIsolationClass) {
		t.Fatalf("err=%v, want ErrUnsupportedIsolationClass", err)
	}
}

func TestLinuxSandboxHidesCredentialsIsolatesPIDAndBindMountsToolchainReadOnly(t *testing.T) {
	secretDir := t.TempDir()
	tokenFile := filepath.Join(secretDir, "node.jwt")
	oauthKeyFile := filepath.Join(secretDir, "oauth.pem")
	if err := os.WriteFile(tokenFile, []byte("SUPER_SECRET_RUNNER_JWT"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(oauthKeyFile, []byte("SUPER_SECRET_OAUTH_PEM"), 0o600); err != nil {
		t.Fatal(err)
	}

	toolchainRoot := filepath.Join(t.TempDir(), "toolchain")
	if err := os.MkdirAll(toolchainRoot, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(toolchainRoot, "version.txt"), []byte("go1.27.5\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	cgroupRoot := newFakeCgroupV2Root(t)
	cgMgr, err := newCgroupV2ManagerForTest(CgroupV2Config{Root: cgroupRoot, DefaultPidsMax: 32})
	if err != nil {
		t.Fatal(err)
	}
	drv, err := NewLinuxSandboxDriver(LinuxSandboxConfig{
		Cgroups:           cgMgr,
		RequireCgroups:    true,
		PidsMax:           32,
		HiddenHostPaths:   []string{tokenFile, oauthKeyFile},
		ReadOnlyBindPaths: []string{toolchainRoot},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := drv.Probe(context.Background()); err != nil {
		t.Skipf("kernel does not allow unprivileged user/mount namespaces in this environment: %v", err)
	}
	reg, err := NewSandboxRegistry(drv)
	if err != nil {
		t.Fatal(err)
	}

	remoteBase, sha, tree := createExactGitRemote(t)
	workspaceRoot := filepath.Join(t.TempDir(), "workspaces")
	materializer, err := NewExactRepoMaterializer(ExactRepoMaterializerConfig{
		WorkspaceRoot:      workspaceRoot,
		RemoteBase:         remoteBase,
		MaterializeTimeout: 30 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}

	cmdScript := strings.Join([]string{
		"printf 'PID=%s\\n' \"$$\"",
		"printf 'TOKEN=[%s]\\n' \"$(cat " + tokenFile + ")\"",
		"printf 'KEY=[%s]\\n' \"$(cat " + oauthKeyFile + ")\"",
		"printf 'TC=[%s]\\n' \"$(cat " + filepath.Join(toolchainRoot, "version.txt") + ")\"",
		"if touch " + filepath.Join(toolchainRoot, "mutated") + " 2>/dev/null; then echo 'TC_WRITABLE=1'; else echo 'TC_WRITABLE=0'; fi",
	}, "; ")

	job := AttemptJob{
		JobID:     "job_sb",
		SourceID:  "src_sb",
		TrustTier: "untrusted",
		Resources: &domain.Resources{CPUMillis: 1000, MemoryBytes: 256 * 1024 * 1024},
		Impact:    validPrepareImpact(sha, tree, cmdScript),
	}
	prepare, err := NewJobImpactPrepareCommandWithOptions(JobImpactPrepareOptions{
		Plane:          &fakeAttemptJobPlane{job: job},
		Materializer:   materializer,
		EnvAllow:       []string{"PATH"},
		ProbeTimeout:   time.Second,
		Sandbox:        reg,
		RequireSandbox: true,
	})
	if err != nil {
		t.Fatal(err)
	}

	node := &fakeNodePlane{
		attempt: Attempt{
			ID:               "att_sb",
			JobID:            "job_sb",
			FenceToken:       1,
			LeaseExpiresAtMs: time.Now().Add(30 * time.Second).UnixMilli(),
			IsolationClass:   string(domain.AdapterLinuxSandbox),
		},
	}
	policy := RuntimePolicy{
		HeartbeatIntervalMs:   100,
		AcceptTTLMs:           200,
		RunningLeaseTTLMs:     500,
		ReaperIntervalMs:      100,
		FailoverBudgetMs:      100,
		SelfFenceMarginMs:     50,
		OutputDrainTimeoutMs:  1000,
		OfflineLogBufferBytes: 1 << 20,
		NodeMaxResponseBytes:  1 << 20,
	}
	clock := &fixedClock{now: time.Now()}
	fence, err := NewSelfFence(policy, clock, func(FenceEvent) {})
	if err != nil {
		t.Fatal(err)
	}
	logbuf, err := NewLogBuffer(policy.OfflineLogBufferBytes)
	if err != nil {
		t.Fatal(err)
	}
	runner, err := NewAttemptRunner(node, RunnerConfig{
		Policy:         policy,
		Capacity:       Capacity{CPUMillis: 2000, MemoryBytes: 512 * 1024 * 1024},
		AvailableSlots: 1,
		Prepare:        prepare,
	}, fence, logbuf)
	if err != nil {
		t.Fatal(err)
	}

	code, runErr := runner.Run(context.Background(), "att_sb")
	if runErr != nil || code != 0 {
		t.Fatalf("runner.Run code=%d err=%v logs=%v", code, runErr, node.logs)
	}
	joined := strings.Join(node.logs, "\n")
	if !strings.Contains(joined, "PID=1") {
		t.Fatalf("expected workload PID=1 in PID namespace, logs=%q", joined)
	}
	if strings.Contains(joined, "SUPER_SECRET_RUNNER_JWT") || strings.Contains(joined, "SUPER_SECRET_OAUTH_PEM") {
		t.Fatalf("sandbox leaked host credential content: %q", joined)
	}
	if !strings.Contains(joined, "TOKEN=[]") || !strings.Contains(joined, "KEY=[]") {
		t.Fatalf("expected masked empty credential files, logs=%q", joined)
	}
	if !strings.Contains(joined, "TC=[go1.27.5]") || !strings.Contains(joined, "TC_WRITABLE=0") {
		t.Fatalf("expected read-only toolchain root, logs=%q", joined)
	}

	// Host credential files must remain completely intact.
	hostToken, err := os.ReadFile(tokenFile)
	if err != nil || string(hostToken) != "SUPER_SECRET_RUNNER_JWT" {
		t.Fatalf("host token modified: %q err=%v", string(hostToken), err)
	}
}

func TestLinuxSandboxUntrustedCannotReadOrPoisonTrustedCache(t *testing.T) {
	drv, err := NewLinuxSandboxDriver(LinuxSandboxConfig{})
	if err != nil {
		t.Fatal(err)
	}
	if err := drv.Probe(context.Background()); err != nil {
		t.Skipf("kernel does not allow unprivileged namespaces: %v", err)
	}
	reg, err := NewSandboxRegistry(drv)
	if err != nil {
		t.Fatal(err)
	}

	cacheRoot := filepath.Join(t.TempDir(), "tiered-cache")
	cacheMgr, err := NewLocalCacheManager(LocalCacheConfig{Root: cacheRoot, DefaultQuotaBytes: 10 << 20})
	if err != nil {
		t.Fatal(err)
	}
	// Seed a trusted cache file.
	trustedLease, err := cacheMgr.Acquire("trusted", "src_shared", "tiered", t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	trustedSecretFile := filepath.Join(trustedLease.GoBuildDir, "trusted-artifact.bin")
	if err := os.WriteFile(trustedSecretFile, []byte("TRUSTED_ONLY_CACHE"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := trustedLease.Release(); err != nil {
		t.Fatal(err)
	}

	remoteBase, sha, tree := createExactGitRemote(t)
	materializer, err := NewExactRepoMaterializer(ExactRepoMaterializerConfig{
		WorkspaceRoot:      filepath.Join(t.TempDir(), "ws"),
		RemoteBase:         remoteBase,
		MirrorRoot:         filepath.Join(t.TempDir(), "mirrors"),
		MaterializeTimeout: 30 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}

	cmdScript := "if cat " + trustedSecretFile + " 2>/dev/null; then echo LEAKED; else echo BLOCKED; fi; " +
		"if echo POISON > " + trustedSecretFile + " 2>/dev/null; then echo POISONED; else echo WRITE_BLOCKED; fi"
	job := AttemptJob{
		JobID:       "job_untrusted",
		SourceID:    "src_shared",
		TrustTier:   "untrusted",
		CachePolicy: "tiered",
		Impact:      validPrepareImpact(sha, tree, cmdScript),
	}
	prepare, err := NewJobImpactPrepareCommandWithOptions(JobImpactPrepareOptions{
		Plane:          &fakeAttemptJobPlane{job: job},
		Materializer:   materializer,
		EnvAllow:       []string{"PATH"},
		ProbeTimeout:   time.Second,
		Sandbox:        reg,
		RequireSandbox: true,
		Cache:          cacheMgr,
	})
	if err != nil {
		t.Fatal(err)
	}
	node := &fakeNodePlane{
		attempt: Attempt{
			ID:               "att_untrusted",
			JobID:            "job_untrusted",
			FenceToken:       1,
			LeaseExpiresAtMs: time.Now().Add(30 * time.Second).UnixMilli(),
			IsolationClass:   string(domain.AdapterLinuxSandbox),
		},
	}
	policy := RuntimePolicy{
		HeartbeatIntervalMs: 100, AcceptTTLMs: 200, RunningLeaseTTLMs: 500,
		ReaperIntervalMs: 100, FailoverBudgetMs: 100, SelfFenceMarginMs: 50,
		OutputDrainTimeoutMs: 1000, OfflineLogBufferBytes: 1 << 20, NodeMaxResponseBytes: 1 << 20,
	}
	fence, err := NewSelfFence(policy, &fixedClock{now: time.Now()}, func(FenceEvent) {})
	if err != nil {
		t.Fatal(err)
	}
	logbuf, err := NewLogBuffer(policy.OfflineLogBufferBytes)
	if err != nil {
		t.Fatal(err)
	}
	runner, err := NewAttemptRunner(node, RunnerConfig{
		Policy:         policy,
		Capacity:       Capacity{CPUMillis: 2000, MemoryBytes: 512 * 1024 * 1024},
		AvailableSlots: 1,
		Prepare:        prepare,
	}, fence, logbuf)
	if err != nil {
		t.Fatal(err)
	}
	code, runErr := runner.Run(context.Background(), "att_untrusted")
	if runErr != nil || code != 0 {
		t.Fatalf("runner.Run code=%d err=%v logs=%v", code, runErr, node.logs)
	}
	joined := strings.Join(node.logs, "\n")
	if strings.Contains(joined, "TRUSTED_ONLY_CACHE") || strings.Contains(joined, "LEAKED") || strings.Contains(joined, "POISONED") {
		t.Fatalf("untrusted sandbox accessed or poisoned trusted cache: %q", joined)
	}
	if !strings.Contains(joined, "BLOCKED") || !strings.Contains(joined, "WRITE_BLOCKED") {
		t.Fatalf("expected BLOCKED and WRITE_BLOCKED, got %q", joined)
	}
	// Verify trusted cache file is completely untouched on host.
	raw, err := os.ReadFile(trustedSecretFile)
	if err != nil || string(raw) != "TRUSTED_ONLY_CACHE" {
		t.Fatalf("trusted cache mutated: %q err=%v", string(raw), err)
	}
}
