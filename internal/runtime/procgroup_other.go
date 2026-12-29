//go:build !unix

package runtime

import (
	"os"
	"os/exec"
)

func configureProcessGroup(*exec.Cmd) {}

func ensureProcessGroup(*exec.Cmd) {}

func killProcessGroup(cmd *exec.Cmd) error {
	if cmd.Process == nil {
		return os.ErrProcessDone
	}
	return cmd.Process.Kill()
}

func cancelKillAccepted(err error) bool {
	return err == nil
}
