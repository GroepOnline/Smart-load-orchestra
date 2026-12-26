//go:build !(darwin || dragonfly || freebsd || linux || netbsd || openbsd)

package auth

func acquireSessionLock(lockPath string) (func(), error) {
	return acquireExclusiveLockFile(lockPath, defaultLockWaitTimeout, defaultStaleLockAge)
}
