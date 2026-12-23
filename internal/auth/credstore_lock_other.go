//go:build !windows && !linux && !darwin && !freebsd && !openbsd && !netbsd && !dragonfly

package auth

import (
	"context"
	"os"
)

func acquireFileLock(ctx context.Context, _ *os.File) (func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return func() {}, nil
}
