//go:build linux

package runtime

import (
	"errors"
	"os"
	"path"
	"path/filepath"
	"syscall"
)

// Linux openat(2) directory-only, no-follow, close-on-exec flags.
// source: https://man7.org/linux/man-pages/man2/openat.2.html
// checked: 2026-12-26
const dirOpenFlags = syscall.O_RDONLY | syscall.O_DIRECTORY | syscall.O_NOFOLLOW | syscall.O_CLOEXEC

func makeTreeWritable(root string) {
	rootFD, err := openRootDirForCleanup(root)
	if err != nil {
		return
	}
	ensureDirFDWritable(rootFD)

	rootGuard, err := os.OpenRoot(root)
	if err != nil {
		_ = syscall.Close(rootFD)
		return
	}
	defer func() { _ = rootGuard.Close() }()

	makeDirFDTreeWritable(rootFD, rootGuard, ".")
}

func openRootDirForCleanup(root string) (int, error) {
	cleanRoot := filepath.Clean(root)
	fd, err := syscall.Open(cleanRoot, dirOpenFlags, 0)
	if err == nil {
		return fd, nil
	}
	if !errors.Is(err, syscall.EACCES) {
		return -1, err
	}
	// Root directory itself may be 0000; restore owner rwx bounded to its parent.
	parentRoot, errParent := os.OpenRoot(filepath.Dir(cleanRoot))
	if errParent != nil {
		return -1, err
	}
	defer func() { _ = parentRoot.Close() }()

	base := filepath.Base(cleanRoot)
	info, errLstat := parentRoot.Lstat(base)
	if errLstat != nil || info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		return -1, err
	}
	if errChmod := parentRoot.Chmod(base, info.Mode().Perm()|0o700); errChmod != nil {
		return -1, errChmod
	}
	return syscall.Open(cleanRoot, dirOpenFlags, 0)
}

func ensureDirFDWritable(fd int) {
	var st syscall.Stat_t
	if err := syscall.Fstat(fd, &st); err != nil {
		return
	}
	if st.Mode&syscall.S_IFMT != syscall.S_IFDIR {
		return
	}
	perm := st.Mode & 0o7777
	if perm&0o700 == 0o700 {
		return
	}
	_ = syscall.Fchmod(fd, perm|0o700)
}

func openChildDirForCleanup(parentFD int, name string, rootGuard *os.Root, childRel string) (int, error) {
	childFD, err := syscall.Openat(parentFD, name, dirOpenFlags, 0)
	if err == nil {
		return childFD, nil
	}
	if !errors.Is(err, syscall.EACCES) {
		return -1, err
	}
	// Unreadable 0000 subdirectory: verify non-symlink directory and restore owner
	// rwx strictly inside rootGuard before opening with O_DIRECTORY|O_NOFOLLOW.
	info, errLstat := rootGuard.Lstat(childRel)
	if errLstat != nil || info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		return -1, err
	}
	if errChmod := rootGuard.Chmod(childRel, info.Mode().Perm()|0o700); errChmod != nil {
		return -1, errChmod
	}
	return syscall.Openat(parentFD, name, dirOpenFlags, 0)
}

func makeDirFDTreeWritable(dirFD int, rootGuard *os.Root, rel string) {
	dirFile := os.NewFile(uintptr(dirFD), rel)
	defer func() { _ = dirFile.Close() }()

	entries, err := dirFile.ReadDir(-1)
	if err != nil {
		return
	}
	for _, entry := range entries {
		// Regular files and symlinks are never chmodded: unlinking only requires
		// write+execute permissions on their parent directory, so hard-linked host
		// files and symlink targets cannot have their modes mutated.
		if entry.Type()&os.ModeSymlink != 0 || !entry.IsDir() {
			continue
		}
		childRel := entry.Name()
		if rel != "." {
			childRel = path.Join(rel, entry.Name())
		}
		childFD, errOpen := openChildDirForCleanup(dirFD, entry.Name(), rootGuard, childRel)
		if errOpen != nil {
			continue
		}
		ensureDirFDWritable(childFD)
		makeDirFDTreeWritable(childFD, rootGuard, childRel)
	}
}
