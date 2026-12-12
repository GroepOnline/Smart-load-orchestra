//go:build !unix

package main

import (
	"os/exec"
)

func configureDiscoveryProcessGroup(*exec.Cmd) {}

func killDiscoveryProcessGroup(cmd *exec.Cmd) error {
	return cmd.Process.Kill()
}
