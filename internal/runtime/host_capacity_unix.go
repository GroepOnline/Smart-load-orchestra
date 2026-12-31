//go:build unix

package runtime

import (
	"math"
	"syscall"
)

func statfsAvailableBytes(path string) (int64, error) {
	var st syscall.Statfs_t
	if err := syscall.Statfs(path, &st); err != nil {
		return 0, err
	}
	if st.Bsize <= 0 || st.Bavail == 0 {
		return 0, nil
	}
	bsize := uint64(st.Bsize)
	bavail := uint64(st.Bavail)
	if bavail > math.MaxInt64/bsize {
		return math.MaxInt64, nil
	}
	return int64(bavail * bsize), nil //nolint:gosec // overflow guarded by bavail > math.MaxInt64/bsize check above
}
