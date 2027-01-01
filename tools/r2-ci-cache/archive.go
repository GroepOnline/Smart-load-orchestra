package main

import (
	"archive/tar"
	"compress/gzip"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
)

func packDirToArchive(srcDir, dstArchive string) (int64, int, error) {
	cleanSrc := filepath.Clean(srcDir)
	info, err := os.Stat(cleanSrc)
	if err != nil {
		return 0, 0, fmt.Errorf("stat source dir: %w", err)
	}
	if !info.IsDir() {
		return 0, 0, fmt.Errorf("source path %q is not a directory", cleanSrc)
	}

	out, err := os.Create(dstArchive) //nolint:gosec // temp archive path created by caller in os.TempDir
	if err != nil {
		return 0, 0, fmt.Errorf("create archive: %w", err)
	}

	gz, err := gzip.NewWriterLevel(out, gzip.BestSpeed)
	if err != nil {
		_ = out.Close()
		return 0, 0, fmt.Errorf("init gzip writer: %w", err)
	}
	tw := tar.NewWriter(gz)

	count, walkErr := writeDirToTar(tw, cleanSrc)
	closeTarErr := tw.Close()
	closeGzErr := gz.Close()
	closeOutErr := out.Close()
	if err := errors.Join(walkErr, closeTarErr, closeGzErr, closeOutErr); err != nil {
		return 0, count, err
	}
	stat, err := os.Stat(dstArchive)
	if err != nil {
		return 0, count, fmt.Errorf("stat archive: %w", err)
	}
	return stat.Size(), count, nil
}

func writeDirToTar(tw *tar.Writer, cleanSrc string) (int, error) {
	count := 0
	err := filepath.WalkDir(cleanSrc, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if path == cleanSrc {
			return nil
		}
		rel, err := filepath.Rel(cleanSrc, path)
		if err != nil {
			return err
		}
		info, err := d.Info()
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				return nil
			}
			return err
		}
		written, err := writeEntryToTar(tw, path, filepath.ToSlash(rel), info)
		if err != nil {
			return err
		}
		if written {
			count++
		}
		return nil
	})
	return count, err
}

func writeEntryToTar(tw *tar.Writer, fullPath, relSlash string, info fs.FileInfo) (bool, error) {
	mode := info.Mode()
	if !mode.IsDir() && !mode.IsRegular() && mode&os.ModeSymlink == 0 {
		return false, nil
	}
	linkTarget := ""
	if mode&os.ModeSymlink != 0 {
		var err error
		linkTarget, err = os.Readlink(fullPath)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				return false, nil
			}
			return false, err
		}
	}
	var f *os.File
	if mode.IsRegular() {
		var err error
		f, err = os.Open(fullPath) //nolint:gosec // walking caller-specified cache directory
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				return false, nil
			}
			return false, err
		}
		defer func() { _ = f.Close() }()
		if stat, statErr := f.Stat(); statErr == nil {
			info = stat
		}
	}
	hdr, err := tar.FileInfoHeader(info, linkTarget)
	if err != nil {
		return false, err
	}
	hdr.Name = relSlash
	if err := tw.WriteHeader(hdr); err != nil {
		return false, err
	}
	if f == nil {
		return true, nil
	}
	if _, err := io.Copy(tw, f); err != nil {
		return false, err
	}
	return true, nil
}

const defaultMaxExtractedBytes = int64(8) << 30 // 8 GiB uncompressed safety ceiling

func unpackArchiveToDir(r io.Reader, dstDir string) (int, error) {
	return unpackArchiveToDirWithLimit(r, dstDir, defaultMaxExtractedBytes)
}

func unpackArchiveToDirWithLimit(r io.Reader, dstDir string, maxBytes int64) (int, error) {
	if maxBytes <= 0 {
		return 0, fmt.Errorf("max extracted bytes must be positive: %d", maxBytes)
	}
	cleanDst, err := filepath.Abs(dstDir)
	if err != nil {
		return 0, fmt.Errorf("resolve destination dir: %w", err)
	}
	if err := os.MkdirAll(cleanDst, 0o755); err != nil { //nolint:gosec // Go cache directories use standard 0755 permissions
		return 0, fmt.Errorf("create destination dir: %w", err)
	}
	realBase, err := filepath.EvalSymlinks(cleanDst)
	if err != nil {
		return 0, fmt.Errorf("eval destination symlinks: %w", err)
	}
	root, err := os.OpenRoot(realBase)
	if err != nil {
		return 0, fmt.Errorf("open destination root: %w", err)
	}
	defer func() { _ = root.Close() }()

	gz, err := gzip.NewReader(r)
	if err != nil {
		return 0, fmt.Errorf("open gzip stream: %w", err)
	}
	defer func() { _ = gz.Close() }()

	tr := tar.NewReader(gz)
	remaining := maxBytes
	count := 0
	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			return count, nil
		}
		if err != nil {
			return count, fmt.Errorf("read tar entry: %w", err)
		}
		relPath, err := safeTarRelPath(realBase, hdr.Name)
		if err != nil {
			return count, err
		}
		written, err := extractTarEntry(root, tr, hdr, realBase, relPath, &remaining)
		if err != nil {
			return count, err
		}
		if written {
			count++
		}
	}
}

func safeTarRelPath(realBase, entryName string) (string, error) {
	cleaned := filepath.Clean(filepath.FromSlash(entryName))
	if cleaned == "." || cleaned == "" || !filepath.IsLocal(cleaned) {
		return "", fmt.Errorf("tar entry escapes destination: %q", entryName)
	}
	absTarget := filepath.Join(realBase, cleaned)
	if !strings.HasPrefix(absTarget, realBase+string(os.PathSeparator)) {
		return "", fmt.Errorf("tar entry escapes destination: %q", entryName)
	}
	return cleaned, nil
}

func extractTarEntry(root *os.Root, tr *tar.Reader, hdr *tar.Header, realBase, relPath string, remaining *int64) (bool, error) {
	switch hdr.Typeflag {
	case tar.TypeDir:
		if err := root.MkdirAll(relPath, 0o755); err != nil {
			return false, err
		}
		return true, nil
	case tar.TypeReg:
		if err := extractTarFile(root, tr, hdr, relPath, remaining); err != nil {
			return false, err
		}
		return true, nil
	case tar.TypeSymlink:
		if err := extractTarSymlink(root, hdr, realBase, relPath); err != nil {
			return false, err
		}
		return true, nil
	default:
		return false, nil
	}
}

func extractTarFile(root *os.Root, tr *tar.Reader, hdr *tar.Header, relPath string, remaining *int64) error {
	if hdr.Size < 0 || hdr.Size > *remaining {
		return fmt.Errorf("tar entry %q size %d exceeds remaining budget %d", relPath, hdr.Size, *remaining)
	}
	if parent := filepath.Dir(relPath); parent != "." {
		if err := root.MkdirAll(parent, 0o755); err != nil {
			return err
		}
	}
	_ = root.Remove(relPath)
	mode := fs.FileMode(hdr.Mode&0o777) | 0o600
	f, err := root.OpenFile(relPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, mode)
	if err != nil {
		return err
	}
	n, copyErr := io.CopyN(f, tr, *remaining+1)
	if copyErr != nil && !errors.Is(copyErr, io.EOF) {
		_ = f.Close()
		return copyErr
	}
	if n > *remaining {
		_ = f.Close()
		_ = root.Remove(relPath)
		return fmt.Errorf("tar entry %q exceeded remaining extraction budget", relPath)
	}
	*remaining -= n
	if err := f.Close(); err != nil {
		return err
	}
	if !hdr.ModTime.IsZero() {
		_ = root.Chtimes(relPath, hdr.ModTime, hdr.ModTime)
	}
	return nil
}

func isWithinBase(target, realBase, prefix string) bool {
	return target == realBase || strings.HasPrefix(target, prefix)
}

func extractTarSymlink(root *os.Root, hdr *tar.Header, realBase, relPath string) error {
	if hdr.Linkname == "" || filepath.IsAbs(hdr.Linkname) {
		return fmt.Errorf("tar symlink has invalid target: %q", hdr.Linkname)
	}
	parentRel := filepath.Dir(relPath)
	if parentRel != "." {
		if err := root.MkdirAll(parentRel, 0o755); err != nil {
			return err
		}
	}
	prefix := realBase + string(os.PathSeparator)
	parentAbs := filepath.Join(realBase, parentRel)
	if !isWithinBase(parentAbs, realBase, prefix) {
		return fmt.Errorf("tar symlink parent escapes destination: %q", relPath)
	}
	realParent, err := filepath.EvalSymlinks(parentAbs)
	if err != nil {
		return fmt.Errorf("resolve symlink parent: %w", err)
	}
	if !isWithinBase(realParent, realBase, prefix) {
		return fmt.Errorf("tar symlink parent escapes destination: %q", relPath)
	}
	resolvedTarget := filepath.Join(realParent, filepath.FromSlash(hdr.Linkname))
	if !isWithinBase(resolvedTarget, realBase, prefix) {
		return fmt.Errorf("tar symlink escapes destination: %q -> %q", relPath, hdr.Linkname)
	}
	cleanLink, err := filepath.Rel(realParent, resolvedTarget)
	if err != nil || filepath.IsAbs(cleanLink) || !isWithinBase(filepath.Join(realParent, cleanLink), realBase, prefix) {
		return fmt.Errorf("tar symlink escapes destination: %q -> %q", relPath, hdr.Linkname)
	}
	_ = root.Remove(relPath)
	return root.Symlink(cleanLink, relPath)
}
