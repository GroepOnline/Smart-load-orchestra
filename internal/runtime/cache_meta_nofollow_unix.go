//go:build unix

package runtime

import "syscall"

// Class A POSIX open(2) flag refusing to follow a trailing symbolic link when
// opening host-managed cache metadata files.
// source: https://pubs.opengroup.org/onlinepubs/9799919799/functions/open.html
// checked: 2026-12-30
const cacheMetaNoFollowFlag = syscall.O_NOFOLLOW
