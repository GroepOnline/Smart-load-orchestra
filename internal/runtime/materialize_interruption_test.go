package runtime

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	goruntime "runtime"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

func TestMaterializeGitInterruptionCause(t *testing.T) {
	fakeDir := t.TempDir()
	if _, err := os.Stat("/bin/sh"); err != nil {
		t.Skip("requires POSIX shell")
	}
	// No network access: accept setup commands, then block until interrupted.
	script := "#!/bin/sh\ncase \" $* \" in\n *' fetch '*) exec sleep 10 ;;\nesac\nexit 0\n"
	if err := os.WriteFile(filepath.Join(fakeDir, "git"), []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", fakeDir+string(os.PathListSeparator)+os.Getenv("PATH"))
	root := t.TempDir()
	sha := strings.Repeat("a", 40)
	impact := testExactImpact("org/repo", sha, sha)
	for _, tc := range []struct {
		name          string
		parent, local time.Duration
		want          string
	}{
		{"local", 10 * time.Second, 200 * time.Millisecond, "repository materialization deadline"},
		{"parent", 200 * time.Millisecond, 10 * time.Second, "parent context"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m, err := NewExactRepoMaterializer(ExactRepoMaterializerConfig{WorkspaceRoot: root, RemoteBase: "file://" + t.TempDir(), MaterializeTimeout: tc.local})
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), tc.parent)
			defer cancel()
			_, err = m.Materialize(ctx, "safe-test", impact)
			if !errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), tc.want) || !strings.Contains(err.Error(), "git elapsed") {
				t.Fatalf("cause mismatch: %v", err)
			}
			files, readErr := os.ReadDir(root)
			if readErr != nil || len(files) != 0 {
				t.Fatalf("failed checkout leaked workspace: %v, %v", files, readErr)
			}
		})
	}
}

func TestGitOutputDistinguishesCallerCancellation(t *testing.T) {
	m := &ExactRepoMaterializer{}
	ctx, cancel := context.WithCancelCause(context.Background())
	cancel(errors.New("sensitive parent details"))
	_, err := m.gitOutput(ctx, nil, "ls-remote", "sensitive URL")
	if !errors.Is(err, context.Canceled) || !strings.Contains(err.Error(), "parent context") || strings.Contains(err.Error(), "sensitive") {
		t.Fatalf("unexpected cancellation: %v", err)
	}
}

func TestGitExitIsNotRelabelledOnLateCancellation(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git unavailable")
	}
	err := exec.Command("git", "-C", t.TempDir(), "rev-parse", "--verify", "HEAD").Run()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || !exit.Exited() {
		t.Fatalf("expected a Git exit error, got %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	// A kill request can be accepted for an already-exited, unreaped
	// process. Its recorded ordinary exit still takes precedence.
	for _, cancelAccepted := range []bool{false, true} {
		if got := gitInterruption(ctx, err, time.Second, cancelAccepted); got != nil {
			t.Fatalf("ordinary failure relabelled (kill accepted %t): %v", cancelAccepted, got)
		}
	}
}

func TestExternalGitSignalIsNotRelabelledOnLateCancellation(t *testing.T) {
	if _, err := os.Stat("/bin/sh"); err != nil {
		t.Skip("requires POSIX shell")
	}
	err := exec.Command("/bin/sh", "-c", "kill -KILL $$").Run()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.Exited() {
		t.Fatalf("expected a signal error, got %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if got := gitInterruption(ctx, err, time.Second, false); got != nil {
		t.Fatalf("external signal relabelled: %v", got)
	}
}

func waitForPIDFile(t *testing.T, pidFile string, timeout time.Duration) int {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		raw, err := os.ReadFile(pidFile)
		if err == nil {
			if pid, parseErr := strconv.Atoi(strings.TrimSpace(string(raw))); parseErr == nil && pid > 0 {
				return pid
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for child pid file %s", pidFile)
	return 0
}

func isProcStatZombie(stat string) bool {
	idx := strings.LastIndexByte(stat, ')')
	if idx < 0 || idx+1 >= len(stat) {
		return false
	}
	fields := strings.Fields(stat[idx+1:])
	return len(fields) > 0 && fields[0] == "Z"
}

func processIsGone(pid int) bool {
	err := syscall.Kill(pid, 0)
	if errors.Is(err, syscall.ESRCH) {
		return true
	}
	if goruntime.GOOS == "linux" {
		raw, readErr := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
		if errors.Is(readErr, os.ErrNotExist) {
			return true
		}
		if readErr == nil && isProcStatZombie(string(raw)) {
			return true
		}
	}
	return false
}

func assertProcessGone(t *testing.T, pid int) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if processIsGone(pid) {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	_ = syscall.Kill(pid, syscall.SIGKILL)
	t.Fatalf("child process %d still alive after process-group cancellation", pid)
}

func TestMaterializeCancellationKillsGitProcessGroupBeforeCleanup(t *testing.T) {
	if goruntime.GOOS == "windows" {
		t.Skip("requires Unix process groups")
	}
	if _, err := os.Stat("/bin/sh"); err != nil {
		t.Skip("requires POSIX shell")
	}
	fakeDir := t.TempDir()
	pidFile := filepath.Join(t.TempDir(), "child.pid")
	script := "#!/bin/sh\ncase \" $* \" in\n *' fetch '*)\n  sleep 30 &\n  printf '%s\\n' \"$!\" > '" + pidFile + "'\n  wait\n  ;;\nesac\nexit 0\n"
	if err := os.WriteFile(filepath.Join(fakeDir, "git"), []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", fakeDir+string(os.PathListSeparator)+os.Getenv("PATH"))
	root := t.TempDir()
	sha := strings.Repeat("b", 40)
	impact := testExactImpact("org/repo", sha, sha)
	m, err := NewExactRepoMaterializer(ExactRepoMaterializerConfig{
		WorkspaceRoot:      root,
		RemoteBase:         "file://" + t.TempDir(),
		MaterializeTimeout: 10 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	errCh := make(chan error, 1)
	go func() {
		_, materializeErr := m.Materialize(ctx, "att-pgid-git", impact)
		errCh <- materializeErr
	}()

	childPID := waitForPIDFile(t, pidFile, 3*time.Second)
	t.Cleanup(func() { _ = syscall.Kill(childPID, syscall.SIGKILL) })
	cancel()

	select {
	case err = <-errCh:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for cancelled Materialize to return")
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Materialize err=%v, want context.Canceled", err)
	}
	assertProcessGone(t, childPID)
	files, readErr := os.ReadDir(root)
	if readErr != nil || len(files) != 0 {
		t.Fatalf("cancelled materialize leaked workspace: %v, %v", files, readErr)
	}
}

func TestObservedGitCommandFallsBackToDirectKillWhenGroupKillFails(t *testing.T) {
	if goruntime.GOOS == "windows" {
		t.Skip("requires Unix process groups")
	}
	if _, err := os.Stat("/bin/sh"); err != nil {
		t.Skip("requires POSIX shell")
	}
	fakeDir := t.TempDir()
	readyFile := filepath.Join(t.TempDir(), "ready")
	script := "#!/bin/sh\nprintf 'ready\\n' > '" + readyFile + "'\nexec sleep 30\n"
	if err := os.WriteFile(filepath.Join(fakeDir, "git"), []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", fakeDir+string(os.PathListSeparator)+os.Getenv("PATH"))

	var groupKillCalls atomic.Int32
	origKill := killProcessGroupSignal
	killProcessGroupSignal = func(pid int, sig syscall.Signal) error {
		groupKillCalls.Add(1)
		return syscall.EPERM
	}
	t.Cleanup(func() { killProcessGroupSignal = origKill })

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	cmd, cancelAccepted := observedGitCommand(ctx, "fetch")
	if err := cmd.Start(); err != nil {
		t.Fatalf("cmd.Start: %v", err)
	}
	waitDeadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(waitDeadline) {
		if _, err := os.Stat(readyFile); err == nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if _, err := os.Stat(readyFile); err != nil {
		t.Fatalf("timed out waiting for fake git process to start: %v", err)
	}

	waitCh := make(chan error, 1)
	go func() { waitCh <- cmd.Wait() }()
	cancel()

	select {
	case err := <-waitCh:
		if err == nil {
			t.Fatal("expected cancelled command to return an error")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for direct-kill fallback to terminate git command")
	}
	if groupKillCalls.Load() == 0 {
		t.Fatal("expected killProcessGroupSignal to be attempted")
	}
	if !cancelAccepted.Load() {
		t.Fatal("expected cancelAccepted=true after direct-kill fallback succeeded")
	}

	// Verify killProcessGroup directly surfaces the group-kill error (EPERM)
	// rather than masking it as nil when the direct-child kill succeeds.
	directCmd := exec.Command("/bin/sh", "-c", "exec sleep 30")
	configureProcessGroup(directCmd)
	if err := directCmd.Start(); err != nil {
		t.Fatalf("directCmd.Start: %v", err)
	}
	t.Cleanup(func() {
		if directCmd.Process != nil {
			_ = directCmd.Process.Kill()
			_ = directCmd.Wait()
		}
	})
	killErr := killProcessGroup(directCmd)
	if !errors.Is(killErr, syscall.EPERM) {
		t.Fatalf("killProcessGroup err=%v, want wrapped syscall.EPERM", killErr)
	}
	if !cancelKillAccepted(killErr) {
		t.Fatalf("cancelKillAccepted(%v)=false, want true after direct-child fallback", killErr)
	}
	_ = directCmd.Wait()
}

func TestAssertProcessGoneTreatsZombieAsGone(t *testing.T) {
	if !isProcStatZombie("1234 (sleep (1)) Z 1 2 3 0") {
		t.Fatal("expected Z state with nested parens in comm to be recognized as zombie")
	}
	if isProcStatZombie("1234 (sleep) S 1 2 3 0") {
		t.Fatal("expected S state not to be recognized as zombie")
	}
	if goruntime.GOOS != "linux" {
		return
	}
	if _, err := os.Stat("/bin/sh"); err != nil {
		t.Skip("requires POSIX shell")
	}
	cmd := exec.Command("/bin/sh", "-c", "exit 0")
	if err := cmd.Start(); err != nil {
		t.Fatalf("cmd.Start: %v", err)
	}
	t.Cleanup(func() { _ = cmd.Wait() })

	pid := cmd.Process.Pid
	deadline := time.Now().Add(2 * time.Second)
	becameZombie := false
	for time.Now().Before(deadline) {
		raw, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
		if err == nil && isProcStatZombie(string(raw)) {
			becameZombie = true
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if !becameZombie {
		t.Fatalf("child pid %d did not reach zombie state before timeout", pid)
	}
	if err := syscall.Kill(pid, 0); err != nil {
		t.Fatalf("expected kill(pid, 0) to succeed for unreaped zombie %d, got %v", pid, err)
	}
	assertProcessGone(t, pid)
}
