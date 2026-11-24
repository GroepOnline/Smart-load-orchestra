//go:build unix

package auth

import (
	"os"
	"syscall"
)

const confinedSecretOpenSupported = true

func openSecretFile(root *os.Root, path string) (*os.File, error) {
	// Apply nonblocking at open time, before verifying the resulting descriptor.
	return root.OpenFile(path, os.O_RDONLY|syscall.O_NONBLOCK, 0)
}
