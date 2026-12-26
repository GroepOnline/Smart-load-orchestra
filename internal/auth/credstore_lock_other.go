//go:build !windows && !linux && !darwin && !freebsd && !openbsd && !netbsd && !dragonfly

package auth

import (
	"context"
	"os"
)

func acquireFileLock(ctx context.Context, file *os.File) (func(), error) {
	return acquireExclusiveFileLock(ctx, file.Name()+".excl")
}
