package runtime

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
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
