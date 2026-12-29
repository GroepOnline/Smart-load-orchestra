//go:build linux

package runtime

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func TestValidateMaskedRootBinds(t *testing.T) {
	if _, err := validateMaskedRootBinds([]MaskedRootBind{{Root: ""}}); err == nil {
		t.Fatal("expected error for empty masked root")
	}
	if _, err := validateMaskedRootBinds([]MaskedRootBind{{Root: "relative/root"}}); err == nil {
		t.Fatal("expected error for relative masked root")
	}
	if _, err := validateMaskedRootBinds([]MaskedRootBind{{
		Root:         "/tmp/cache",
		AllowedPaths: []string{"/tmp/cache-other/src"},
	}}); err == nil {
		t.Fatal("expected error for allowed path outside masked root")
	}
	got, err := validateMaskedRootBinds([]MaskedRootBind{{
		Root:         "/tmp/cache",
		AllowedPaths: []string{"/tmp/cache/trusted/src_a"},
	}})
	if err != nil || len(got) != 1 || len(got[0].AllowedPaths) != 1 {
		t.Fatalf("validateMaskedRootBinds got=%+v err=%v", got, err)
	}
}

func TestLinuxSandboxIsolatesCacheRootAgainstPostAcquireSiblingAndEphemeral(t *testing.T) {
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

	lateSiblingFile := filepath.Join(cacheRoot, "trusted", "src_late_sibling", "go-build", "secret.txt")
	lateTierFile := filepath.Join(cacheRoot, "other_tier", "src_x", "secret.txt")
	ownCacheFile := filepath.Join(cacheRoot, "trusted", "src_a", "go-build", "own.txt")
	escapeFile := filepath.Join(cacheRoot, "trusted", "escape.txt")

	cmdScript := strings.Join([]string{
		"if cat " + lateSiblingFile + " 2>/dev/null; then echo LATE_SIB_LEAKED; else echo LATE_SIB_BLOCKED; fi",
		"if cat " + lateTierFile + " 2>/dev/null; then echo LATE_TIER_LEAKED; else echo LATE_TIER_BLOCKED; fi",
		"if echo OWN_OK > " + ownCacheFile + " && cat " + ownCacheFile + "; then echo OWN_CACHE_OK; else echo OWN_CACHE_FAIL; fi",
		"if touch " + escapeFile + " 2>/dev/null; then echo ROOT_WRITABLE; else echo ROOT_READONLY; fi",
	}, "; ")

	job := AttemptJob{
		JobID:       "job_late_sib",
		SourceID:    "src_a",
		TrustTier:   "trusted",
		CachePolicy: "tiered",
		Impact:      validPrepareImpact(sha, tree, cmdScript),
	}
	basePrepare, err := NewJobImpactPrepareCommandWithOptions(JobImpactPrepareOptions{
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

	// Wrap prepare to simulate a sibling partition and a new tier being created
	// AFTER Acquire and Prepare have already collected hidden paths and written
	// the sandbox config payload (the exact TOCTOU window).
	wrappedPrepare := func(ctx context.Context, attempt Attempt) (PreparedCommand, error) {
		prepared, prepErr := basePrepare(ctx, attempt)
		if prepErr != nil {
			return prepared, prepErr
		}
		for _, path := range []string{lateSiblingFile, lateTierFile} {
			if mkErr := os.MkdirAll(filepath.Dir(path), 0o700); mkErr != nil {
				_ = prepared.Cleanup()
				return PreparedCommand{}, mkErr
			}
			if wErr := os.WriteFile(path, []byte("POST_ACQUIRE_SECRET"), 0o600); wErr != nil {
				_ = prepared.Cleanup()
				return PreparedCommand{}, wErr
			}
		}
		return prepared, nil
	}

	logs := runSandboxTestAttempt(t, "att_late_sib", "job_late_sib", wrappedPrepare)
	if strings.Contains(logs, "POST_ACQUIRE_SECRET") || strings.Contains(logs, "LATE_SIB_LEAKED") || strings.Contains(logs, "LATE_TIER_LEAKED") || strings.Contains(logs, "ROOT_WRITABLE") {
		t.Fatalf("sandbox leaked post-Acquire cache partition or allowed root write: %q", logs)
	}
	for _, want := range []string{"LATE_SIB_BLOCKED", "LATE_TIER_BLOCKED", "OWN_CACHE_OK", "ROOT_READONLY"} {
		if !strings.Contains(logs, want) {
			t.Fatalf("expected %q in sandbox logs, got %q", want, logs)
		}
	}

	// Ephemeral/disabled cache lease must see zero persistent cache partitions.
	ephemeralScript := strings.Join([]string{
		"if cat " + ownCacheFile + " 2>/dev/null; then echo EPH_OWN_LEAKED; else echo EPH_OWN_BLOCKED; fi",
		"if cat " + lateSiblingFile + " 2>/dev/null; then echo EPH_SIB_LEAKED; else echo EPH_SIB_BLOCKED; fi",
	}, "; ")
	ephJob := AttemptJob{
		JobID:       "job_ephemeral",
		SourceID:    "src_a",
		TrustTier:   "trusted",
		CachePolicy: "disabled",
		Impact:      validPrepareImpact(sha, tree, ephemeralScript),
	}
	ephPrepare, err := NewJobImpactPrepareCommandWithOptions(JobImpactPrepareOptions{
		Plane:          &fakeAttemptJobPlane{job: ephJob},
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
	ephLogs := runSandboxTestAttempt(t, "att_ephemeral", "job_ephemeral", ephPrepare)
	if strings.Contains(ephLogs, "EPH_OWN_LEAKED") || strings.Contains(ephLogs, "EPH_SIB_LEAKED") || strings.Contains(ephLogs, "OWN_OK") || strings.Contains(ephLogs, "POST_ACQUIRE_SECRET") {
		t.Fatalf("ephemeral sandbox accessed persistent cache: %q", ephLogs)
	}
	if !strings.Contains(ephLogs, "EPH_OWN_BLOCKED") || !strings.Contains(ephLogs, "EPH_SIB_BLOCKED") {
		t.Fatalf("expected ephemeral cache isolation markers, got %q", ephLogs)
	}
}

func runSandboxTestAttempt(t *testing.T, attemptID, jobID string, prepare PrepareCommand) string {
	t.Helper()
	node := &fakeNodePlane{
		attempt: Attempt{
			ID:               attemptID,
			JobID:            jobID,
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
	code, runErr := runner.Run(context.Background(), attemptID)
	if runErr != nil || code != 0 {
		t.Fatalf("runner.Run(%s) code=%d err=%v logs=%v", attemptID, code, runErr, node.logs)
	}
	return strings.Join(node.logs, "\n")
}

func TestLocalCacheManagerEvictionDoesNotBlockConcurrentAcquireRelease(t *testing.T) {
	clk := &fixedClock{now: time.Unix(1700000000, 0).UTC()}
	cacheRoot := filepath.Join(t.TempDir(), "local-cache")
	mgr, err := NewLocalCacheManager(LocalCacheConfig{
		Root:           cacheRoot,
		TierQuotaBytes: map[string]int64{"trusted": 150},
		Clock:          clk,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.Acquire("trusted", cacheEvictingPrefix+"bad", "tiered", t.TempDir()); err == nil {
		t.Fatal("expected Acquire to reject reserved .evicting- prefix")
	}

	oldLease, err := mgr.Acquire("trusted", "src_old", "tiered", t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(oldLease.GoBuildDir, "old.bin"), []byte(strings.Repeat("O", 80)), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := oldLease.Release(); err != nil {
		t.Fatal(err)
	}

	deleteStarted := make(chan string, 1)
	allowDelete := make(chan struct{})
	mgr.removeDirFn = func(path string) error {
		deleteStarted <- path
		<-allowDelete
		return removeAllWritable(path)
	}

	clk.Advance(10 * time.Second)
	newLease, err := mgr.Acquire("trusted", "src_new", "tiered", t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(newLease.GoBuildDir, "new.bin"), []byte(strings.Repeat("N", 80)), 0o600); err != nil {
		t.Fatal(err)
	}

	releaseDone := make(chan error, 1)
	go func() {
		releaseDone <- newLease.Release()
	}()

	var stagedPath string
	select {
	case stagedPath = <-deleteStarted:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for eviction deletion to start")
	}
	if !strings.HasPrefix(filepath.Base(stagedPath), cacheEvictingPrefix) {
		t.Fatalf("expected atomic tombstone with prefix %q, got %q", cacheEvictingPrefix, stagedPath)
	}

	// While eviction deletion is blocked, concurrent Acquire/Release on another
	// partition must NOT block on m.mu.
	concurrentDone := make(chan error, 1)
	go func() {
		otherLease, acqErr := mgr.Acquire("untrusted", "src_other", "tiered", t.TempDir())
		if acqErr != nil {
			concurrentDone <- acqErr
			return
		}
		concurrentDone <- otherLease.Release()
	}()
	select {
	case err := <-concurrentDone:
		if err != nil {
			t.Fatalf("concurrent Acquire/Release failed during eviction: %v", err)
		}
	case <-time.After(2 * time.Second):
		close(allowDelete)
		t.Fatal("concurrent Acquire/Release blocked while eviction deletion was running")
	}

	// .evicting-* tombstone must be ignored by foreignCacheRoots.
	for _, foreign := range mgr.foreignCacheRoots("trusted", "src_new") {
		if strings.HasPrefix(filepath.Base(foreign), cacheEvictingPrefix) {
			t.Fatalf("foreignCacheRoots leaked tombstone dir %q", foreign)
		}
	}

	close(allowDelete)
	if err := <-releaseDone; err != nil {
		t.Fatalf("eviction Release failed: %v", err)
	}
	if _, err := os.Stat(stagedPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected tombstone %q to be deleted, stat err=%v", stagedPath, err)
	}
}

func TestCgroupV2ManagerEnforcesMountRootAndPidBelongsFailsClosed(t *testing.T) {
	if _, err := NewCgroupV2Manager(CgroupV2Config{Root: t.TempDir()}); err == nil {
		t.Fatal("expected NewCgroupV2Manager to reject root outside /sys/fs/cgroup")
	}
	if _, err := NewCgroupV2Manager(CgroupV2Config{Root: "/sys/fs/cgroup-spoof/leaf"}); err == nil {
		t.Fatal("expected NewCgroupV2Manager to reject prefix-spoofed cgroup root")
	}
	validMgr, err := NewCgroupV2Manager(CgroupV2Config{Root: "/sys/fs/cgroup/chef-runner-test"})
	if err != nil || validMgr.Root() != "/sys/fs/cgroup/chef-runner-test" {
		t.Fatalf("expected valid /sys/fs/cgroup subpath to succeed, mgr=%v err=%v", validMgr, err)
	}

	outsideLeaf := &CgroupLeaf{path: t.TempDir()}
	if outsideLeaf.pidBelongsToCgroup(os.Getpid()) {
		t.Fatal("expected pidBelongsToCgroup to fail closed for path outside /sys/fs/cgroup")
	}
	explicitOutside := &CgroupLeaf{path: "/tmp/outside-cgroup", mountRoot: cgroupMountPrefix}
	if explicitOutside.pidBelongsToCgroup(os.Getpid()) {
		t.Fatal("expected pidBelongsToCgroup to fail closed when leaf is outside mountRoot")
	}
}

func TestCgroupV2SignalPIDEnosysRequiresFreeze(t *testing.T) {
	// 1. Unfrozen ENOSYS must fail closed and never issue bare syscall.Kill.
	killCalled := false
	leafDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(leafDir, "cgroup.procs"), []byte(strconv.Itoa(os.Getpid())+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	unfrozenLeaf := &CgroupLeaf{
		path:      leafDir,
		mountRoot: cgroupMountPrefix,
		sys: &cgroupSyscalls{
			pidfdOpen: func(int, int) (int, error) { return -1, syscall.ENOSYS },
			killPID: func(int, syscall.Signal) error {
				killCalled = true
				return nil
			},
		},
	}
	if err := unfrozenLeaf.killProcsFallback(); err == nil || !strings.Contains(err.Error(), "ENOSYS") {
		t.Fatalf("expected unfrozen ENOSYS to fail closed, got err=%v", err)
	}
	if killCalled {
		t.Fatal("bare syscall.Kill must not be called on unfrozen ENOSYS fallback")
	}

	// 2. Frozen ENOSYS skips foreign PIDs without signaling them.
	foreignLeaf := &CgroupLeaf{
		path:      "/sys/fs/cgroup/nonexistent-chef-leaf",
		mountRoot: cgroupMountPrefix,
		sys: &cgroupSyscalls{
			pidfdOpen: func(int, int) (int, error) { return -1, syscall.ENOSYS },
			killPID: func(int, syscall.Signal) error {
				killCalled = true
				return nil
			},
		},
	}
	if err := foreignLeaf.signalCgroupPID(os.Getpid(), true); err != nil {
		t.Fatalf("expected frozen ENOSYS foreign PID to be skipped, got err=%v", err)
	}
	if killCalled {
		t.Fatal("bare syscall.Kill must not be called for foreign PID")
	}

	// 3. Frozen ENOSYS signals a verified member PID.
	selfCgroup, err := os.ReadFile("/proc/self/cgroup")
	if err != nil {
		t.Skipf("/proc/self/cgroup unavailable: %v", err)
	}
	var relPath string
	for line := range strings.SplitSeq(strings.TrimSpace(string(selfCgroup)), "\n") {
		if after, ok := strings.CutPrefix(line, "0::"); ok {
			relPath = after
			break
		}
	}
	if relPath == "" {
		t.Skip("no cgroup v2 unified hierarchy entry in /proc/self/cgroup")
	}
	memberPath := cgroupMountPrefix
	if relPath != "/" {
		memberPath = filepath.Join(cgroupMountPrefix, strings.TrimPrefix(relPath, "/"))
	}
	var killedPID int
	memberLeaf := &CgroupLeaf{
		path:      memberPath,
		mountRoot: cgroupMountPrefix,
		sys: &cgroupSyscalls{
			pidfdOpen: func(int, int) (int, error) { return -1, syscall.ENOSYS },
			killPID: func(pid int, sig syscall.Signal) error {
				if sig != syscall.SIGKILL {
					return errors.New("unexpected signal")
				}
				killedPID = pid
				return nil
			},
		},
	}
	if err := memberLeaf.signalCgroupPID(os.Getpid(), true); err != nil {
		t.Fatalf("expected frozen ENOSYS member PID kill to succeed, got err=%v", err)
	}
	if killedPID != os.Getpid() {
		t.Fatalf("killedPID=%d, want %d", killedPID, os.Getpid())
	}
}
