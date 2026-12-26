//go:build !unix

package auth

import (
	"os"
	"sync"
)

var fallbackSessionLockMu sync.Mutex

func lockSessionFile(_ *os.File) error {
	fallbackSessionLockMu.Lock()
	return nil
}

func unlockSessionFile(_ *os.File) error {
	fallbackSessionLockMu.Unlock()
	return nil
}
