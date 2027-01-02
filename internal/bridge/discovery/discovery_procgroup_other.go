//go:build !unix

package discovery

import (
	"os"
	"os/exec"
)

func configureDiscoveryProcessGroup(*exec.Cmd) {}

func killDiscoveryProcessGroup(cmd *exec.Cmd) error {
	if cmd.Process == nil {
		return os.ErrProcessDone
	}
	return cmd.Process.Kill()
}
