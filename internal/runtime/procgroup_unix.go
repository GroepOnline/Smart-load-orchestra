//go:build unix

package runtime

import (
	"errors"
	"os"
	"os/exec"
	"syscall"
)

func configureProcessGroup(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
}

func ensureProcessGroup(cmd *exec.Cmd) {
	if cmd.SysProcAttr == nil {
		cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
		return
	}
	cmd.SysProcAttr.Setpgid = true
}

var killProcessGroupSignal = syscall.Kill

type processGroupKillError struct {
	groupErr    error
	childKilled bool
}

func (e *processGroupKillError) Error() string { return e.groupErr.Error() }
func (e *processGroupKillError) Unwrap() error { return e.groupErr }

func cancelKillAccepted(err error) bool {
	if err == nil {
		return true
	}
	var pgErr *processGroupKillError
	return errors.As(err, &pgErr) && pgErr.childKilled
}

func killProcessGroup(cmd *exec.Cmd) error {
	if cmd.Process == nil {
		return os.ErrProcessDone
	}
	err := killProcessGroupSignal(-cmd.Process.Pid, syscall.SIGKILL)
	if err == nil {
		return nil
	}
	if errors.Is(err, syscall.ESRCH) {
		return os.ErrProcessDone
	}
	// Fall back to signalling the direct child if group termination fails
	// (for example EPERM) so cancellation cannot leave the command hanging,
	// while still surfacing the process-group error to callers.
	killErr := cmd.Process.Kill()
	if killErr == nil {
		return &processGroupKillError{groupErr: err, childKilled: true}
	}
	if errors.Is(killErr, os.ErrProcessDone) {
		return &processGroupKillError{groupErr: err, childKilled: false}
	}
	return errors.Join(err, killErr)
}
