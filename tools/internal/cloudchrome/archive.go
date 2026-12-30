package cloudchrome

import (
	"archive/tar"
	"compress/gzip"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
)

var excludedNames = map[string]struct{}{
	"Cache":           {},
	"GPUCache":        {},
	"Code Cache":      {},
	"Crashpad":        {},
	"ShaderCache":     {},
	"GrShaderCache":   {},
	"BrowserMetrics":  {},
	"SingletonLock":   {},
	"SingletonSocket": {},
	"SingletonCookie": {},
}

func isExcludedName(name string) bool {
	if _, ok := excludedNames[name]; ok {
		return true
	}
	return strings.HasSuffix(name, ".log")
}

// ExportProfile writes a 0600 gzip tarball of profileDir to destPath, excluding caches and locks.
func ExportProfile(profileDir, destPath string) (int64, error) {
	if err := os.MkdirAll(filepath.Dir(destPath), 0o700); err != nil {
		return 0, fmt.Errorf("create export dir: %w", err)
	}
	outFile, err := os.OpenFile(destPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600) //nolint:gosec // internal tool reads workspace file path
	if err != nil {
		return 0, fmt.Errorf("create tarball: %w", err)
	}
	if err := writeProfileTarball(profileDir, outFile); err != nil {
		_ = outFile.Close()
		_ = os.Remove(destPath)
		return 0, err
	}
	if err := outFile.Chmod(0o600); err != nil {
		_ = outFile.Close()
		return 0, fmt.Errorf("chmod tarball: %w", err)
	}
	if err := outFile.Close(); err != nil {
		return 0, fmt.Errorf("close tarball: %w", err)
	}
	info, err := os.Stat(destPath)
	if err != nil {
		return 0, nil //nolint:nilerr // best-effort size stat after archive creation
	}
	return info.Size(), nil
}

func writeProfileTarball(profileDir string, w io.Writer) error {
	gz := gzip.NewWriter(w)
	tw := tar.NewWriter(gz)
	baseName := filepath.Base(filepath.Clean(profileDir))

	walkErr := filepath.WalkDir(profileDir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if path != profileDir && isExcludedName(d.Name()) {
			if d.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		return addTarEntry(tw, profileDir, baseName, path, d)
	})
	if walkErr != nil {
		_ = tw.Close()
		_ = gz.Close()
		return walkErr
	}
	if err := tw.Close(); err != nil {
		_ = gz.Close()
		return err
	}
	return gz.Close()
}

func addTarEntry(tw *tar.Writer, profileDir, baseName, path string, d fs.DirEntry) error {
	info, err := d.Info()
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() && !info.IsDir() {
		return nil
	}
	rel, err := filepath.Rel(profileDir, path)
	if err != nil {
		return err
	}
	tarName := baseName
	if rel != "." {
		tarName = filepath.ToSlash(filepath.Join(baseName, rel))
	}
	if info.IsDir() {
		tarName += "/"
	}
	hdr, err := tar.FileInfoHeader(info, "")
	if err != nil {
		return err
	}
	hdr.Name = tarName
	if err := tw.WriteHeader(hdr); err != nil {
		return err
	}
	if info.IsDir() {
		return nil
	}
	f, err := os.Open(path) //nolint:gosec // internal tool reads workspace file path
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	_, err = io.Copy(tw, f)
	return err
}

// VerifyArchiveMembers validates a gzip tarball before extracting with --strip-components=1.
func VerifyArchiveMembers(tarballPath, profileDir string) ([]string, error) {
	f, err := os.Open(tarballPath) //nolint:gosec // internal tool reads workspace file path
	if err != nil {
		return nil, fmt.Errorf("cannot read archive: %w", err)
	}
	defer func() { _ = f.Close() }()

	gz, err := gzip.NewReader(f)
	if err != nil {
		return nil, fmt.Errorf("cannot read archive: %w", err)
	}
	defer func() { _ = gz.Close() }()

	tr := tar.NewReader(gz)
	var problems []string
	remaining := maxArchiveTotalBytes
	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("cannot read archive: %w", err)
		}
		if prob := validateTarHeader(hdr, profileDir); prob != "" {
			problems = append(problems, prob)
			continue
		}
		if hdr.Typeflag == tar.TypeReg {
			if prob := verifyMemberSize(tr, hdr, &remaining); prob != "" {
				problems = append(problems, prob)
			}
		}
	}
	if len(problems) > 10 {
		problems = problems[:10]
	}
	return problems, nil
}

func verifyMemberSize(tr *tar.Reader, hdr *tar.Header, remaining *int64) string {
	if hdr.Size < 0 || hdr.Size > maxArchiveMemberBytes {
		return fmt.Sprintf("archive member %s exceeds maximum size of %d bytes", hdr.Name, maxArchiveMemberBytes)
	}
	if hdr.Size > *remaining {
		return fmt.Sprintf("archive member %s exceeds maximum size of %d bytes (total limit)", hdr.Name, *remaining)
	}
	limit := min(maxArchiveMemberBytes, *remaining)
	n, err := copyBounded(io.Discard, tr, limit)
	if err != nil {
		return fmt.Sprintf("%s: %v", hdr.Name, err)
	}
	*remaining -= n
	return ""
}

// Maximum extracted file size (256 MiB) and total profile size (1 GiB) to guard against decompression bombs.
var (
	maxArchiveMemberBytes int64 = 256 << 20
	maxArchiveTotalBytes  int64 = 1 << 30
)

func validateTarHeader(hdr *tar.Header, profileDir string) string {
	if strings.HasPrefix(hdr.Name, "/") || strings.Contains(hdr.Name, "\\") {
		return fmt.Sprintf("unsafe path: %s", hdr.Name)
	}
	parts := splitTarParts(hdr.Name)
	if containsDotDot(parts) {
		return fmt.Sprintf("unsafe path: %s", hdr.Name)
	}
	if hdr.Typeflag != tar.TypeReg && hdr.Typeflag != tar.TypeDir {
		return fmt.Sprintf("unsupported member type %q: %s", hdr.Typeflag, hdr.Name)
	}
	if len(parts) < 2 {
		return ""
	}
	rel := filepath.Join(parts[1:]...)
	if !filepath.IsLocal(rel) {
		return fmt.Sprintf("unsafe path: %s", hdr.Name)
	}
	if prob := checkProfileIntermediateDirs(profileDir, parts[1:len(parts)-1]); prob != "" {
		return prob
	}
	return checkProfileFinalTarget(profileDir, parts[1:], hdr.Typeflag)
}

func checkProfileFinalTarget(profileDir string, relParts []string, typeflag byte) string {
	cleanBase := filepath.Clean(profileDir)
	prefix := cleanBase + string(os.PathSeparator)
	dest := filepath.Clean(filepath.Join(append([]string{cleanBase}, relParts...)...))
	if !strings.HasPrefix(dest, prefix) {
		return fmt.Sprintf("unsafe path: %s", dest)
	}
	info, err := os.Lstat(dest)
	if err != nil {
		if os.IsNotExist(err) {
			return ""
		}
		return fmt.Sprintf("cannot inspect profile path %s: %v", dest, err)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		if typeflag == tar.TypeDir {
			return fmt.Sprintf("symlinked profile directory in the way: %s", dest)
		}
		return fmt.Sprintf("symlinked profile path in the way: %s", dest)
	}
	if typeflag == tar.TypeDir && !info.IsDir() {
		return fmt.Sprintf("profile path is not a directory: %s", dest)
	}
	if typeflag != tar.TypeDir && info.IsDir() {
		return fmt.Sprintf("profile path is a directory: %s", dest)
	}
	return ""
}

func checkProfileIntermediateDirs(profileDir string, intermediate []string) string {
	cleanBase := filepath.Clean(profileDir)
	prefix := cleanBase + string(os.PathSeparator)
	current := cleanBase
	for _, part := range intermediate {
		if part == ".." || !filepath.IsLocal(part) {
			return fmt.Sprintf("unsafe path: %s", part)
		}
		current = filepath.Clean(filepath.Join(current, part))
		if !strings.HasPrefix(current, prefix) {
			return fmt.Sprintf("unsafe path: %s", current)
		}
		info, err := os.Lstat(current)
		if err != nil {
			if os.IsNotExist(err) {
				return ""
			}
			return fmt.Sprintf("cannot inspect profile path %s: %v", current, err)
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return fmt.Sprintf("symlinked profile directory in the way: %s", current)
		}
		if !info.IsDir() {
			return fmt.Sprintf("profile path is not a directory: %s", current)
		}
	}
	return ""
}

// ImportProfile validates and extracts a gzip tarball into profileDir stripping the top component.
func ImportProfile(tarballPath, profileDir string) error {
	problems, err := VerifyArchiveMembers(tarballPath, profileDir)
	if err != nil {
		return err
	}
	if len(problems) > 0 {
		return errors.New(strings.Join(problems, "\n"))
	}
	if err := os.MkdirAll(profileDir, 0o700); err != nil {
		return fmt.Errorf("create profile dir: %w", err)
	}
	if err := extractStrippedTarball(tarballPath, profileDir); err != nil {
		return err
	}
	return os.Chmod(profileDir, 0o700) //nolint:gosec // directory requires owner execute bit
}

func extractStrippedTarball(tarballPath, profileDir string) error {
	f, err := os.Open(tarballPath) //nolint:gosec // internal tool reads workspace file path
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	gz, err := gzip.NewReader(f)
	if err != nil {
		return err
	}
	defer func() { _ = gz.Close() }()

	tr := tar.NewReader(gz)
	remaining := maxArchiveTotalBytes
	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		if err := extractOneMember(tr, hdr, profileDir, &remaining); err != nil {
			return err
		}
	}
}

func extractOneMember(tr *tar.Reader, hdr *tar.Header, profileDir string, remaining *int64) error {
	if prob := validateTarHeader(hdr, profileDir); prob != "" {
		return errors.New(prob)
	}
	parts := splitTarParts(hdr.Name)
	if len(parts) < 2 {
		return nil
	}
	rel := filepath.Join(parts[1:]...)
	if !filepath.IsLocal(rel) {
		return fmt.Errorf("unsafe path: %s", hdr.Name)
	}
	cleanBase := filepath.Clean(profileDir)
	prefix := cleanBase + string(os.PathSeparator)
	dest := filepath.Clean(filepath.Join(cleanBase, rel))
	if !strings.HasPrefix(dest, prefix) {
		return fmt.Errorf("unsafe path: %s", hdr.Name)
	}
	if hdr.Typeflag == tar.TypeDir {
		return os.MkdirAll(dest, 0o700)
	}
	parent := filepath.Dir(dest)
	if parent != cleanBase && !strings.HasPrefix(parent, prefix) {
		return fmt.Errorf("unsafe path: %s", hdr.Name)
	}
	if err := os.MkdirAll(parent, 0o700); err != nil {
		return err
	}
	return writeExtractedFile(tr, hdr, dest, remaining)
}

func writeExtractedFile(tr *tar.Reader, hdr *tar.Header, dest string, remaining *int64) error {
	mode := fs.FileMode(hdr.Mode & 0o777)
	if mode == 0 {
		mode = 0o600
	}
	if info, err := os.Lstat(dest); err == nil {
		if info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("symlinked profile path in the way: %s", dest)
		}
		if info.IsDir() {
			return fmt.Errorf("profile path is a directory: %s", dest)
		}
		if err := os.Remove(dest); err != nil {
			return err
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	out, err := os.OpenFile(dest, os.O_CREATE|os.O_EXCL|os.O_WRONLY, mode) //nolint:gosec // internal tool reads workspace file path
	if err != nil {
		return err
	}
	limit := min(maxArchiveMemberBytes, *remaining)
	written, err := copyBounded(out, tr, limit)
	if err != nil {
		_ = out.Close()
		_ = os.Remove(dest)
		return err
	}
	*remaining -= written
	return out.Close()
}

func copyBounded(dst io.Writer, src io.Reader, limit int64) (int64, error) {
	if limit < 0 {
		return 0, errors.New("archive exceeds maximum total extracted size")
	}
	n, err := io.CopyN(dst, src, limit+1)
	if err != nil && !errors.Is(err, io.EOF) {
		return n, err
	}
	if n > limit {
		return n, fmt.Errorf("archive member exceeds maximum size of %d bytes", limit)
	}
	return n, nil
}

func splitTarParts(name string) []string {
	raw := strings.Split(name, "/")
	parts := make([]string, 0, len(raw))
	for _, p := range raw {
		if p != "" && p != "." {
			parts = append(parts, p)
		}
	}
	return parts
}

func containsDotDot(parts []string) bool {
	return slices.Contains(parts, "..")
}
