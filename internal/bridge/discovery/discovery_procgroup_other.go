//go:build !unix

package discovery

import (
	"os/exec"
)

func configureDiscoveryProcessGroup(*exec.Cmd) {}

func killDiscoveryProcessGroup(cmd *exec.Cmd) error {
	return cmd.Process.Kill()
}
