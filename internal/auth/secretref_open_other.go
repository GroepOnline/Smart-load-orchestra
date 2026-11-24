//go:build !unix

package auth

import (
	"errors"
	"os"
)

const confinedSecretOpenSupported = false

func openSecretFile(_ *os.Root, _ string) (*os.File, error) {
	return nil, errors.ErrUnsupported
}
