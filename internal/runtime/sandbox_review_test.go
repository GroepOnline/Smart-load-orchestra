//go:build linux

package runtime

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func TestCgroupV2ProbeRequiresSubtreeControllers(t *testing.T) {
	root := filepath.Join(t.TempDir(), "cg")
	if err := os.MkdirAll(root, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "cgroup.controllers"), []byte("cpu memory pids\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	mgr, err := newCgroupV2ManagerForTest(CgroupV2Config{Root: root})
	if err != nil {
		t.Fatal(err)
	}
	if err := mgr.Probe(); err == nil {
		t.Fatal("expected Probe error when cgroup.subtree_control is missing")
	}
	if err := os.WriteFile(filepath.Join(root, "cgroup.subtree_control"), []byte("cpu memory\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := mgr.Probe(); err == nil || !strings.Contains(err.Error(), "pids") {
		t.Fatalf("expected missing pids controller error, got %v", err)
	}
	if err := os.WriteFile(filepath.Join(root, "cgroup.subtree_control"), []byte("+cpu +memory +pids\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := mgr.Probe(); err != nil {
		t.Fatalf("expected Probe to succeed with +cpu +memory +pids, got %v", err)
	}
}

func TestCgroupV2KillProcsFallbackFreezeAndCgroupScope(t *testing.T) {
	leafDir := t.TempDir()
	freezePath := filepath.Join(leafDir, "cgroup.freeze")
	if err := os.WriteFile(freezePath, []byte("0\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(leafDir, "cgroup.procs"), []byte("99999999\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	leaf := &CgroupLeaf{path: leafDir}
	if err := leaf.killProcsFallback(); err != nil {
		t.Fatalf("killProcsFallback err=%v", err)
	}
	raw, err := os.ReadFile(freezePath)
	if err != nil || strings.TrimSpace(string(raw)) != "0" {
		t.Fatalf("expected cgroup.freeze thawed to 0, got %q err=%v", string(raw), err)
	}

	// A real-looking cgroup path under /sys/fs/cgroup must reject signaling an
	// unrelated host PID (such as the current test process).
	foreignLeaf := &CgroupLeaf{path: "/sys/fs/cgroup/nonexistent-chef-attempt-leaf"}
	if foreignLeaf.pidBelongsToCgroup(os.Getpid()) {
		t.Fatal("expected current process not to belong to nonexistent cgroup leaf")
	}
	if err := foreignLeaf.signalCgroupPID(os.Getpid(), false); err != nil {
		t.Fatalf("expected signalCgroupPID to skip foreign PID cleanly, got %v", err)
	}
}

func TestLookupBinaryInEnvDoesNotLeakHostPATH(t *testing.T) {
	emptyDir := t.TempDir()
	if _, err := lookupBinaryInEnv("sh", []string{"PATH=" + emptyDir}); !errors.Is(err, exec.ErrNotFound) {
		t.Fatalf("expected ErrNotFound when binary absent from payload PATH, got %v", err)
	}
	if _, err := lookupBinaryInEnv("sh", nil); !errors.Is(err, exec.ErrNotFound) {
		t.Fatalf("expected ErrNotFound when payload PATH is unset, got %v", err)
	}
}

func TestLinuxSandboxPrepareOptionalCgroupsOnFailure(t *testing.T) {
	missingRoot := filepath.Join(t.TempDir(), "does-not-exist")
	cgMgr, err := newCgroupV2ManagerForTest(CgroupV2Config{Root: missingRoot})
	if err != nil {
		t.Fatal(err)
	}

	optDrv, err := NewLinuxSandboxDriver(LinuxSandboxConfig{
		Cgroups:        cgMgr,
		RequireCgroups: false,
	})
	if err != nil {
		t.Fatal(err)
	}
	spec, err := optDrv.Prepare(context.Background(), SandboxRequest{
		AttemptID:      "att_opt",
		IsolationClass: string(domain.AdapterLinuxSandbox),
		Workspace:      t.TempDir(),
		Argv:           []string{"/bin/true"},
	})
	if err != nil {
		t.Fatalf("expected Prepare to succeed when RequireCgroups is false, got %v", err)
	}
	if spec.AttachProcess != nil {
		t.Fatal("expected nil AttachProcess when optional cgroup leaf creation fails")
	}
	_ = spec.Cleanup()

	reqDrv, err := NewLinuxSandboxDriver(LinuxSandboxConfig{
		Cgroups:        cgMgr,
		RequireCgroups: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := reqDrv.Prepare(context.Background(), SandboxRequest{
		AttemptID:      "att_req",
		IsolationClass: string(domain.AdapterLinuxSandbox),
		Workspace:      t.TempDir(),
		Argv:           []string{"/bin/true"},
	}); err == nil {
		t.Fatal("expected Prepare to fail when RequireCgroups is true and cgroup root is unusable")
	}
}

func TestGitMirrorStoreDepthZeroUnshallowsShallowMirror(t *testing.T) {
	remoteBase := t.TempDir()
	bareDir := filepath.Join(remoteBase, "GroepOnline", "unshallow-demo.git")
	workDir := filepath.Join(t.TempDir(), "work")
	if err := os.MkdirAll(filepath.Dir(bareDir), 0o700); err != nil {
		t.Fatal(err)
	}
	runGitCmd := func(dir string, args ...string) string {
		t.Helper()
		cmd := exec.Command("git", args...)
		cmd.Dir = dir
		cmd.Env = append(os.Environ(),
			"GIT_AUTHOR_NAME=Test",
			"GIT_AUTHOR_EMAIL=test@example.com",
			"GIT_COMMITTER_NAME=Test",
			"GIT_COMMITTER_EMAIL=test@example.com",
		)
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %v failed: %v\n%s", args, err, string(out))
		}
		return strings.TrimSpace(string(out))
	}
	runGitCmd(remoteBase, "init", "--bare", "--quiet", bareDir)
	runGitCmd(remoteBase, "init", "--quiet", workDir)
	if err := os.WriteFile(filepath.Join(workDir, "a.txt"), []byte("one\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	runGitCmd(workDir, "add", "a.txt")
	runGitCmd(workDir, "commit", "-q", "-m", "first")
	firstSHA := runGitCmd(workDir, "rev-parse", "HEAD")

	if err := os.WriteFile(filepath.Join(workDir, "b.txt"), []byte("two\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	runGitCmd(workDir, "add", "b.txt")
	runGitCmd(workDir, "commit", "-q", "-m", "second")
	secondSHA := runGitCmd(workDir, "rev-parse", "HEAD")
	runGitCmd(workDir, "push", "-q", bareDir, "HEAD:refs/heads/main")

	store, err := NewGitMirrorStore(filepath.Join(t.TempDir(), "mirrors"))
	if err != nil {
		t.Fatal(err)
	}
	mat, err := NewExactRepoMaterializer(ExactRepoMaterializerConfig{
		WorkspaceRoot:      filepath.Join(t.TempDir(), "ws"),
		RemoteBase:         remoteBase,
		MirrorRoot:         store.Root(),
		MaterializeTimeout: 10 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	remoteURL := "file://" + bareDir
	mirrorDir, _, err := store.EnsureCommit(ctx, mat, os.Environ(), "GroepOnline/unshallow-demo", remoteURL, secondSHA, 1)
	if err != nil {
		t.Fatalf("shallow EnsureCommit err=%v", err)
	}
	if _, err := os.Stat(filepath.Join(mirrorDir, "shallow")); err != nil {
		t.Fatalf("expected mirror to be shallow after depth=1 fetch: %v", err)
	}

	if _, _, err := store.EnsureCommit(ctx, mat, os.Environ(), "GroepOnline/unshallow-demo", remoteURL, secondSHA, 0); err != nil {
		t.Fatalf("depth=0 EnsureCommit err=%v", err)
	}
	if _, err := os.Stat(filepath.Join(mirrorDir, "shallow")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected shallow marker removed after depth=0 fetch, stat err=%v", err)
	}
	if !store.hasCommit(ctx, mat, os.Environ(), mirrorDir, firstSHA) {
		t.Fatalf("expected parent commit %s to be present after unshallow", firstSHA)
	}
}

func TestRunnerEnsureProcessGroupWhenApplyCmdWithoutKillProcess(t *testing.T) {
	r := &AttemptRunner{
		cfg: RunnerConfig{
			Policy: RuntimePolicy{OfflineLogBufferBytes: 1024},
		},
	}
	proc, err := r.newPreparedProcess(context.Background(), PreparedCommand{
		Argv: []string{"/bin/true"},
		Dir:  t.TempDir(),
		Sandbox: &SandboxSpec{
			Argv: []string{"/bin/true"},
			ApplyCmd: func(cmd *exec.Cmd) error {
				cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: false}
				return nil
			},
		},
	})
	if err != nil {
		t.Fatalf("newPreparedProcess err=%v", err)
	}
	defer proc.pipes.closeFiles()
	if proc.cmd.SysProcAttr == nil || !proc.cmd.SysProcAttr.Setpgid {
		t.Fatal("expected Setpgid=true when ApplyCmd is used without KillProcess")
	}
}

func TestLinuxSandboxMaskedRootAllowsRegularFileAndDirectory(t *testing.T) {
	// Unit-test createBindMountpoint for both directory and nested regular file targets.
	mpBase := t.TempDir()
	mpDir := filepath.Join(mpBase, "a", "dir")
	if err := createBindMountpoint(mpDir, true); err != nil {
		t.Fatalf("createBindMountpoint(dir): %v", err)
	}
	if info, err := os.Stat(mpDir); err != nil || !info.IsDir() {
		t.Fatalf("expected directory mountpoint, info=%v err=%v", info, err)
	}
	mpFile := filepath.Join(mpBase, "b", "c", "file.txt")
	if err := createBindMountpoint(mpFile, false); err != nil {
		t.Fatalf("createBindMountpoint(file): %v", err)
	}
	if info, err := os.Stat(mpFile); err != nil || info.IsDir() {
		t.Fatalf("expected regular-file mountpoint, info=%v err=%v", info, err)
	}

	drv, err := NewLinuxSandboxDriver(LinuxSandboxConfig{})
	if err != nil {
		t.Fatal(err)
	}
	if err := drv.Probe(context.Background()); err != nil {
		t.Skipf("kernel does not allow unprivileged namespaces: %v", err)
	}

	root := filepath.Join(t.TempDir(), "masked-root")
	allowedFile := filepath.Join(root, "sub", "allowed.txt")
	hiddenFile := filepath.Join(root, "sub", "hidden.txt")
	allowedDir := filepath.Join(root, "sub", "allowed-dir")
	allowedDirFile := filepath.Join(allowedDir, "entry.txt")
	for _, dir := range []string{filepath.Dir(allowedFile), allowedDir} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(allowedFile, []byte("ALLOWED_FILE_CONTENT"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(hiddenFile, []byte("HIDDEN_SIBLING_SECRET"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(allowedDirFile, []byte("ALLOWED_DIR_CONTENT"), 0o600); err != nil {
		t.Fatal(err)
	}

	script := strings.Join([]string{
		"printf 'FILE=[%s]\\n' \"$(cat " + allowedFile + ")\"",
		"printf 'UPDATED_FROM_SANDBOX' > " + allowedFile,
		"printf 'DIR=[%s]\\n' \"$(cat " + allowedDirFile + ")\"",
		"if cat " + hiddenFile + " 2>/dev/null; then echo HIDDEN_LEAKED; else echo HIDDEN_BLOCKED; fi",
		"if touch " + filepath.Join(root, "sub", "escape.txt") + " 2>/dev/null; then echo ROOT_WRITABLE; else echo ROOT_READONLY; fi",
	}, "; ")

	spec, err := drv.Prepare(context.Background(), SandboxRequest{
		AttemptID:      "att_masked_file",
		IsolationClass: string(domain.AdapterLinuxSandbox),
		Workspace:      t.TempDir(),
		Dir:            t.TempDir(),
		Argv:           []string{"sh", "-c", script},
		Env:            []string{"PATH=" + os.Getenv("PATH")},
		MaskedRoots: []MaskedRootBind{{
			Root:         root,
			AllowedPaths: []string{allowedFile, allowedDir},
		}},
	})
	if err != nil {
		t.Fatalf("Prepare failed: %v", err)
	}
	defer func() { _ = spec.Cleanup() }()

	cmd := exec.CommandContext(context.Background(), spec.Argv[0], spec.Argv[1:]...)
	cmd.Dir = spec.Dir
	cmd.Env = spec.Env
	if err := spec.ApplyCmd(cmd); err != nil {
		t.Fatalf("ApplyCmd failed: %v", err)
	}
	out, runErr := cmd.CombinedOutput()
	logs := string(out)
	if runErr != nil {
		t.Fatalf("sandbox command failed: %v (output=%q)", runErr, logs)
	}
	if strings.Contains(logs, "HIDDEN_SIBLING_SECRET") || strings.Contains(logs, "HIDDEN_LEAKED") || strings.Contains(logs, "ROOT_WRITABLE") {
		t.Fatalf("masked root leaked hidden sibling or allowed root write: %q", logs)
	}
	for _, want := range []string{"FILE=[ALLOWED_FILE_CONTENT]", "DIR=[ALLOWED_DIR_CONTENT]", "HIDDEN_BLOCKED", "ROOT_READONLY"} {
		if !strings.Contains(logs, want) {
			t.Fatalf("expected %q in sandbox output, got %q", want, logs)
		}
	}
	updated, err := os.ReadFile(allowedFile)
	if err != nil || string(updated) != "UPDATED_FROM_SANDBOX" {
		t.Fatalf("host allowedFile=%q err=%v, want UPDATED_FROM_SANDBOX", string(updated), err)
	}
}
