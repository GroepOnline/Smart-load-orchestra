//go:build !linux && !darwin && !windows

package credstore

import "fmt"

func newOSKeychainStore(_ string) (CredentialStore, error) {
	return nil, fmt.Errorf("%w: unsupported operating system", ErrKeychainUnavailable)
}
