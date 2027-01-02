package keyedcache

import (
	"archive/tar"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/storage"
)

var (
	DefaultMaxArchiveBytes int64 = 512 << 20
	DefaultMaxEntries            = 10000
	ErrDigestMismatch            = errors.New("keyedcache: archive SHA-256 digest mismatch")
	ErrArchiveLimit              = errors.New("keyedcache: archive limit exceeded")
	ErrUnsafeEntry               = errors.New("keyedcache: archive contains unsafe entry")
)

type archiveFile struct {
	relSlash string
	fullPath string
	mode     fs.FileMode
	size     int64
}

func canonicalRoot(dir string) (string, error) {
	abs, err := filepath.Abs(dir)
	if err != nil {
		return "", fmt.Errorf("keyedcache: resolve workspace: %w", err)
	}
	real, err := filepath.EvalSymlinks(abs)
	if err != nil {
		return "", fmt.Errorf("keyedcache: eval workspace symlinks: %w", err)
	}
	return real, nil
}

func verifyNoSymlinkEscape(rootDir, relSlash, fullPath string) error {
	resolved, err := filepath.EvalSymlinks(fullPath)
	if err != nil {
		return err
	}
	rel, err := filepath.Rel(rootDir, resolved)
	if err != nil {
		return err
	}
	if rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) || filepath.IsAbs(rel) {
		return fmt.Errorf("path %q escapes workspace root", relSlash)
	}
	return nil
}

// CreateArchive archives declared workspace-relative paths into a deterministic
// .tar.gz file at dstPath while enforcing symlink-escape, entry count, and byte
// limits, returning the archive SHA-256 hex digest, compressed size in bytes,
// and archived file count.
func CreateArchive(ctx context.Context, workspaceDir string, paths []string, dstPath string, maxEntries int, maxBytes int64) (string, int64, int, error) {
	if maxEntries <= 0 {
		maxEntries = DefaultMaxEntries
	}
	if maxBytes <= 0 {
		maxBytes = DefaultMaxArchiveBytes
	}
	rootDir, err := canonicalRoot(workspaceDir)
	if err != nil {
		return "", 0, 0, err
	}
	files, err := collectFiles(ctx, rootDir, paths, maxEntries, maxBytes)
	if err != nil {
		return "", 0, 0, err
	}
	if len(files) == 0 {
		return "", 0, 0, nil
	}
	shaHex, compressedBytes, err := writeTarGz(ctx, files, dstPath)
	if err != nil {
		return "", 0, 0, err
	}
	return shaHex, compressedBytes, len(files), nil
}

func collectFiles(ctx context.Context, rootDir string, paths []string, maxEntries int, maxBytes int64) ([]archiveFile, error) {
	seen := make(map[string]struct{})
	var files []archiveFile
	var totalBytes int64
	walked := 0

	for _, rawPath := range paths {
		if err := domain.ValidateCachePath(rawPath); err != nil {
			return nil, fmt.Errorf("%w: %w", ErrUnsafeEntry, err)
		}
		target := filepath.Join(rootDir, filepath.FromSlash(rawPath))
		linfo, err := os.Lstat(target)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("keyedcache: stat cache path %q: %w", rawPath, err)
		}
		if linfo.Mode()&os.ModeSymlink != 0 {
			return nil, fmt.Errorf("%w: symlink %q is not allowed", ErrUnsafeEntry, rawPath)
		}
		if err := verifyNoSymlinkEscape(rootDir, rawPath, target); err != nil {
			return nil, fmt.Errorf("%w: %q: %w", ErrUnsafeEntry, rawPath, err)
		}
		if err := filepath.WalkDir(target, func(walkPath string, entry fs.DirEntry, walkErr error) error {
			return walkArchiveEntry(ctx, rootDir, walkPath, entry, walkErr, maxEntries, maxBytes, &walked, &totalBytes, seen, &files)
		}); err != nil {
			return nil, err
		}
	}
	slices.SortFunc(files, func(a, b archiveFile) int {
		return strings.Compare(a.relSlash, b.relSlash)
	})
	return files, nil
}

func walkArchiveEntry(ctx context.Context, rootDir, walkPath string, entry fs.DirEntry, walkErr error, maxEntries int, maxBytes int64, walked *int, totalBytes *int64, seen map[string]struct{}, files *[]archiveFile) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if walkErr != nil {
		return walkErr
	}
	*walked++
	if *walked > maxEntries {
		return fmt.Errorf("%w: entry count exceeds %d", ErrArchiveLimit, maxEntries)
	}
	rel, err := filepath.Rel(rootDir, walkPath)
	if err != nil {
		return err
	}
	relSlash := filepath.ToSlash(rel)
	if err := storage.ValidateObjectPath(relSlash); err != nil {
		return fmt.Errorf("%w: %q: %w", ErrUnsafeEntry, relSlash, err)
	}
	if entry.Type()&os.ModeSymlink != 0 {
		return fmt.Errorf("%w: symlink %q is not allowed", ErrUnsafeEntry, relSlash)
	}
	if entry.IsDir() {
		return verifyNoSymlinkEscape(rootDir, relSlash, walkPath)
	}
	info, err := os.Lstat(walkPath)
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("%w: non-regular file %q is not allowed", ErrUnsafeEntry, relSlash)
	}
	if err := verifyNoSymlinkEscape(rootDir, relSlash, walkPath); err != nil {
		return fmt.Errorf("%w: %q: %w", ErrUnsafeEntry, relSlash, err)
	}
	if _, dup := seen[relSlash]; dup {
		return nil
	}
	*totalBytes += info.Size()
	if *totalBytes > maxBytes {
		return fmt.Errorf("%w: uncompressed size exceeds %d bytes", ErrArchiveLimit, maxBytes)
	}
	seen[relSlash] = struct{}{}
	*files = append(*files, archiveFile{
		relSlash: relSlash,
		fullPath: walkPath,
		mode:     info.Mode().Perm() & 0o755,
		size:     info.Size(),
	})
	return nil
}

func writeTarGz(ctx context.Context, files []archiveFile, dstPath string) (string, int64, error) {
	outFile, err := os.OpenFile(dstPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600) //nolint:gosec // runner-created temp file
	if err != nil {
		return "", 0, fmt.Errorf("keyedcache: create archive: %w", err)
	}
	hasher := sha256.New()
	cw := &countingWriter{w: io.MultiWriter(outFile, hasher)}
	gz := gzip.NewWriter(cw)
	tw := tar.NewWriter(gz)

	for _, f := range files {
		if err := ctx.Err(); err != nil {
			_ = tw.Close()
			_ = gz.Close()
			_ = outFile.Close()
			return "", 0, err
		}
		if err := appendFileToTar(tw, f); err != nil {
			_ = tw.Close()
			_ = gz.Close()
			_ = outFile.Close()
			return "", 0, err
		}
	}
	if err := tw.Close(); err != nil {
		_ = gz.Close()
		_ = outFile.Close()
		return "", 0, err
	}
	if err := gz.Close(); err != nil {
		_ = outFile.Close()
		return "", 0, err
	}
	if err := outFile.Close(); err != nil {
		return "", 0, err
	}
	return hex.EncodeToString(hasher.Sum(nil)), cw.n, nil
}

func appendFileToTar(tw *tar.Writer, f archiveFile) error {
	src, err := os.Open(f.fullPath)
	if err != nil {
		return err
	}
	defer func() { _ = src.Close() }()
	mode := f.mode
	if mode == 0 {
		mode = 0o644
	}
	hdr := &tar.Header{
		Name:     f.relSlash,
		Mode:     int64(mode),
		Size:     f.size,
		Typeflag: tar.TypeReg,
	}
	if err := tw.WriteHeader(hdr); err != nil {
		return err
	}
	written, err := io.Copy(tw, io.LimitReader(src, f.size))
	if err != nil {
		return err
	}
	if written != f.size {
		return fmt.Errorf("keyedcache: file %q size changed during archive", f.relSlash)
	}
	return nil
}

type countingWriter struct {
	w io.Writer
	n int64
}

func (c *countingWriter) Write(p []byte) (int, error) {
	n, err := c.w.Write(p)
	c.n += int64(n)
	return n, err
}

// ExtractArchive verifies archivePath against expectedSHA256 before extracting
// any files, streams decompression through a bounded reader to block zip bombs,
// and rejects traversal, absolute paths, symlinks, hardlinks, and device entries.
func ExtractArchive(ctx context.Context, workspaceDir, archivePath, expectedSHA256 string, maxEntries int, maxBytes int64) (int, error) {
	if maxEntries <= 0 {
		maxEntries = DefaultMaxEntries
	}
	if maxBytes <= 0 {
		maxBytes = DefaultMaxArchiveBytes
	}
	if err := verifyArchiveFileSHA256(archivePath, expectedSHA256); err != nil {
		return 0, err
	}
	rootDir, err := canonicalRoot(workspaceDir)
	if err != nil {
		return 0, err
	}
	root, err := os.OpenRoot(rootDir)
	if err != nil {
		return 0, fmt.Errorf("keyedcache: open workspace root: %w", err)
	}
	defer func() { _ = root.Close() }()
	f, err := os.Open(archivePath) //nolint:gosec // runner-owned downloaded temp file
	if err != nil {
		return 0, fmt.Errorf("keyedcache: open archive: %w", err)
	}
	defer func() { _ = f.Close() }()

	gz, err := gzip.NewReader(f)
	if err != nil {
		return 0, fmt.Errorf("keyedcache: open gzip archive: %w", err)
	}
	defer func() { _ = gz.Close() }()

	bounded := io.LimitReader(gz, maxBytes+1)
	tr := tar.NewReader(bounded)

	var extracted int
	var totalBytes int64
	for {
		if err := ctx.Err(); err != nil {
			return extracted, err
		}
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return extracted, fmt.Errorf("keyedcache: read tar entry: %w", err)
		}
		extracted++
		if extracted > maxEntries {
			return extracted, fmt.Errorf("%w: entry count exceeds %d", ErrArchiveLimit, maxEntries)
		}
		n, err := extractOneTarEntry(root, rootDir, hdr, tr, maxBytes-totalBytes)
		if err != nil {
			return extracted, err
		}
		totalBytes += n
		if totalBytes > maxBytes {
			return extracted, fmt.Errorf("%w: decompressed size exceeds %d bytes", ErrArchiveLimit, maxBytes)
		}
	}
	return extracted, nil
}

func verifyArchiveFileSHA256(archivePath, expectedSHA256 string) error {
	if len(expectedSHA256) != 64 {
		return fmt.Errorf("%w: missing or invalid expected sha256", ErrDigestMismatch)
	}
	f, err := os.Open(archivePath) //nolint:gosec // runner-owned temp file
	if err != nil {
		return fmt.Errorf("keyedcache: open archive for verification: %w", err)
	}
	defer func() { _ = f.Close() }()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return fmt.Errorf("keyedcache: hash archive: %w", err)
	}
	actual := hex.EncodeToString(h.Sum(nil))
	if actual != expectedSHA256 {
		return fmt.Errorf("%w: got %s, want %s", ErrDigestMismatch, actual, expectedSHA256)
	}
	return nil
}

func extractOneTarEntry(root *os.Root, rootDir string, hdr *tar.Header, r io.Reader, remainingBytes int64) (int64, error) {
	if hdr.Typeflag != tar.TypeReg && hdr.Typeflag != tar.TypeDir {
		return 0, fmt.Errorf("%w: unsupported tar entry type %q for %q", ErrUnsafeEntry, string(hdr.Typeflag), hdr.Name)
	}
	cleanName := strings.TrimSuffix(hdr.Name, "/")
	relPath, err := safeTarRelPath(rootDir, cleanName)
	if err != nil {
		return 0, err
	}
	if hdr.Typeflag == tar.TypeDir {
		return 0, extractTarDir(root, cleanName, relPath)
	}
	return extractTarFile(root, cleanName, relPath, hdr, r, remainingBytes)
}

func safeTarRelPath(rootDir, name string) (string, error) {
	if err := validateTarEntryPath(name); err != nil {
		return "", err
	}
	relPath := filepath.Clean(filepath.FromSlash(name))
	if relPath == "." || relPath == "" || !filepath.IsLocal(relPath) {
		return "", fmt.Errorf("%w: invalid tar entry path %q", ErrUnsafeEntry, name)
	}
	absTarget := filepath.Join(rootDir, relPath)
	if !strings.HasPrefix(absTarget, rootDir+string(os.PathSeparator)) {
		return "", fmt.Errorf("%w: path %q escapes workspace root", ErrUnsafeEntry, name)
	}
	return relPath, nil
}

func extractTarDir(root *os.Root, cleanName, relPath string) error {
	if err := ensureSafeParentDirs(root, cleanName); err != nil {
		return err
	}
	return root.MkdirAll(relPath, 0o750)
}

func extractTarFile(root *os.Root, cleanName, relPath string, hdr *tar.Header, r io.Reader, remainingBytes int64) (int64, error) {
	if hdr.Size < 0 || hdr.Size > remainingBytes {
		return 0, fmt.Errorf("%w: entry %q size %d exceeds remaining budget %d", ErrArchiveLimit, cleanName, hdr.Size, remainingBytes)
	}
	if err := prepareTarFileParent(root, relPath); err != nil {
		return 0, err
	}
	if linfo, err := root.Lstat(relPath); err == nil && linfo.Mode()&os.ModeSymlink != 0 {
		return 0, fmt.Errorf("%w: existing destination %q is a symlink", ErrUnsafeEntry, cleanName)
	}
	perm := fs.FileMode(hdr.Mode).Perm() & 0o755 //nolint:gosec // mode masked to 0o755
	if perm == 0 {
		perm = 0o644
	}
	return writeTarFile(root, relPath, cleanName, perm, r, remainingBytes)
}

func prepareTarFileParent(root *os.Root, relPath string) error {
	parentRel := filepath.Dir(relPath)
	if parentRel == "." || parentRel == "" {
		return nil
	}
	if err := ensureSafeParentDirs(root, filepath.ToSlash(parentRel)); err != nil {
		return err
	}
	return root.MkdirAll(parentRel, 0o750)
}

func writeTarFile(root *os.Root, relPath, cleanName string, perm fs.FileMode, r io.Reader, remainingBytes int64) (int64, error) {
	dst, err := root.OpenFile(relPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, perm)
	if err != nil {
		return 0, err
	}
	n, copyErr := io.Copy(dst, io.LimitReader(r, remainingBytes+1))
	closeErr := dst.Close()
	if copyErr != nil {
		return n, copyErr
	}
	if closeErr != nil {
		return n, closeErr
	}
	if n > remainingBytes {
		return n, fmt.Errorf("%w: decompressed entry %q exceeded byte cap", ErrArchiveLimit, cleanName)
	}
	return n, nil
}

func validateTarEntryPath(name string) error {
	if name == "" || strings.HasPrefix(name, "/") || strings.ContainsRune(name, '\\') {
		return fmt.Errorf("%w: invalid tar entry path %q", ErrUnsafeEntry, name)
	}
	if err := storage.ValidateObjectPath(name); err != nil {
		return fmt.Errorf("%w: %q: %w", ErrUnsafeEntry, name, err)
	}
	return nil
}

func ensureSafeParentDirs(root *os.Root, relSlash string) error {
	cur := ""
	for seg := range strings.SplitSeq(relSlash, "/") {
		if cur == "" {
			cur = seg
		} else {
			cur = filepath.Join(cur, seg)
		}
		linfo, err := root.Lstat(cur)
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		if err != nil {
			return err
		}
		if linfo.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("%w: parent %q is a symlink", ErrUnsafeEntry, relSlash)
		}
		if !linfo.IsDir() {
			return fmt.Errorf("%w: parent %q is not a directory", ErrUnsafeEntry, relSlash)
		}
	}
	return nil
}
