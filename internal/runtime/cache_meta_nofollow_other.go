//go:build !unix

package runtime

// Class A non-Unix fallback open flag where O_NOFOLLOW is unavailable; regular
// file verification via os.Root.Lstat and os.SameFile still enforces no-follow.
// source: https://pkg.go.dev/os#Root
// checked: 2026-12-30
const cacheMetaNoFollowFlag = 0
