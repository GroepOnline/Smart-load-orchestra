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
			return false, err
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
	if !mode.IsRegular() {
		return true, nil
	}
	f, err := os.Open(fullPath) //nolint:gosec // walking caller-specified cache directory
	if err != nil {
		return false, err
	}
	defer func() { _ = f.Close() }()
	if _, err := io.Copy(tw, f); err != nil {
		return false, err
	}
	return true, nil
}

func unpackArchiveToDir(r io.Reader, dstDir string) (int, error) {
	cleanDst, err := filepath.Abs(dstDir)
	if err != nil {
		return 0, fmt.Errorf("resolve destination dir: %w", err)
	}
	if err := os.MkdirAll(cleanDst, 0o755); err != nil { //nolint:gosec // Go cache directories use standard 0755 permissions
		return 0, fmt.Errorf("create destination dir: %w", err)
	}
	gz, err := gzip.NewReader(r)
	if err != nil {
		return 0, fmt.Errorf("open gzip stream: %w", err)
	}
	defer func() { _ = gz.Close() }()

	tr := tar.NewReader(gz)
	count := 0
	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			return count, nil
		}
		if err != nil {
			return count, fmt.Errorf("read tar entry: %w", err)
		}
		targetPath, err := safeTarTarget(cleanDst, hdr.Name)
		if err != nil {
			return count, err
		}
		if err := extractTarEntry(tr, hdr, cleanDst, targetPath); err != nil {
			return count, err
		}
		count++
	}
}

func safeTarTarget(baseDir, entryName string) (string, error) {
	cleaned := filepath.Clean(filepath.FromSlash(entryName))
	if cleaned == "." || cleaned == "" {
		return "", fmt.Errorf("invalid tar entry path %q", entryName)
	}
	if filepath.IsAbs(cleaned) || strings.HasPrefix(cleaned, ".."+string(filepath.Separator)) || cleaned == ".." {
		return "", fmt.Errorf("tar entry escapes destination: %q", entryName)
	}
	target := filepath.Join(baseDir, cleaned)
	rel, err := filepath.Rel(baseDir, target)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("tar entry escapes destination: %q", entryName)
	}
	return target, nil
}

func extractTarEntry(tr *tar.Reader, hdr *tar.Header, baseDir, targetPath string) error {
	switch hdr.Typeflag {
	case tar.TypeDir:
		return os.MkdirAll(targetPath, 0o755) //nolint:gosec // writable dir mode avoids GOMODCACHE read-only extraction EACCES
	case tar.TypeReg:
		return extractTarFile(tr, hdr, targetPath)
	case tar.TypeSymlink:
		return extractTarSymlink(hdr, baseDir, targetPath)
	default:
		return nil
	}
}

func extractTarFile(tr *tar.Reader, hdr *tar.Header, targetPath string) error {
	if err := os.MkdirAll(filepath.Dir(targetPath), 0o755); err != nil { //nolint:gosec // standard cache dir permissions
		return err
	}
	_ = os.Remove(targetPath)
	mode := fs.FileMode(hdr.Mode&0o777) | 0o600
	f, err := os.OpenFile(targetPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, mode) //nolint:gosec // targetPath validated by safeTarTarget
	if err != nil {
		return err
	}
	if _, err := io.Copy(f, tr); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if !hdr.ModTime.IsZero() {
		_ = os.Chtimes(targetPath, hdr.ModTime, hdr.ModTime)
	}
	return nil
}

func extractTarSymlink(hdr *tar.Header, baseDir, targetPath string) error {
	if filepath.IsAbs(hdr.Linkname) {
		return fmt.Errorf("tar symlink has absolute target: %q", hdr.Linkname)
	}
	resolved := filepath.Clean(filepath.Join(filepath.Dir(targetPath), hdr.Linkname)) //nolint:gosec // resolving relative symlink target solely to verify containment within baseDir
	rel, err := filepath.Rel(baseDir, resolved)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return fmt.Errorf("tar symlink escapes destination: %q -> %q", hdr.Name, hdr.Linkname)
	}
	if err := os.MkdirAll(filepath.Dir(targetPath), 0o755); err != nil { //nolint:gosec // standard cache dir permissions
		return err
	}
	_ = os.Remove(targetPath)
	return os.Symlink(hdr.Linkname, targetPath)
}
