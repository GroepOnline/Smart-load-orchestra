//go:build !linux

package runtime

import (
	"io/fs"
	"os"
	"path/filepath"
)

func makeTreeWritable(root string) {
	cleanRoot := filepath.Clean(root)
	if parentRoot, err := os.OpenRoot(filepath.Dir(cleanRoot)); err == nil {
		base := filepath.Base(cleanRoot)
		if info, errLstat := parentRoot.Lstat(base); errLstat == nil && info.Mode()&os.ModeSymlink == 0 && info.IsDir() && info.Mode().Perm()&0o700 != 0o700 {
			_ = parentRoot.Chmod(base, info.Mode().Perm()|0o700)
		}
		_ = parentRoot.Close()
	}

	rootGuard, err := os.OpenRoot(cleanRoot)
	if err != nil {
		return
	}
	defer func() { _ = rootGuard.Close() }()

	for {
		progressed := false
		_ = fs.WalkDir(rootGuard.FS(), ".", func(rel string, d fs.DirEntry, errWalk error) error {
			if errWalk != nil {
				if recoverRootDirWritable(rootGuard, rel) {
					progressed = true
				}
				return nil
			}
			if rel == "." || d.Type()&os.ModeSymlink != 0 || !d.IsDir() {
				return nil
			}
			recoverRootDirWritable(rootGuard, rel)
			return nil
		})
		if !progressed {
			return
		}
	}
}

func recoverRootDirWritable(rootGuard *os.Root, rel string) bool {
	if rel == "" || rel == "." {
		return false
	}
	info, err := rootGuard.Lstat(rel)
	if err != nil || info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		return false
	}
	if info.Mode().Perm()&0o700 == 0o700 {
		return false
	}
	return rootGuard.Chmod(rel, info.Mode().Perm()|0o700) == nil
}
