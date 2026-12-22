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
	outFile, err := os.OpenFile(destPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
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
		return 0, nil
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
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	_, err = io.Copy(tw, f)
	return err
}

// VerifyArchiveMembers validates a gzip tarball before extracting with --strip-components=1.
func VerifyArchiveMembers(tarballPath, profileDir string) ([]string, error) {
	f, err := os.Open(tarballPath)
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
		}
	}
	if len(problems) > 10 {
		problems = problems[:10]
	}
	return problems, nil
}

func validateTarHeader(hdr *tar.Header, profileDir string) string {
	parts := splitTarParts(hdr.Name)
	if strings.HasPrefix(hdr.Name, "/") || containsDotDot(parts) {
		return fmt.Sprintf("unsafe path: %s", hdr.Name)
	}
	if hdr.Typeflag != tar.TypeReg && hdr.Typeflag != tar.TypeDir {
		return fmt.Sprintf("unsupported member type %q: %s", hdr.Typeflag, hdr.Name)
	}
	if len(parts) < 2 {
		return ""
	}
	return checkProfileIntermediateDirs(profileDir, parts[1:len(parts)-1])
}

func checkProfileIntermediateDirs(profileDir string, intermediate []string) string {
	current := profileDir
	for _, part := range intermediate {
		current = filepath.Join(current, part)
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
	return os.Chmod(profileDir, 0o700)
}

func extractStrippedTarball(tarballPath, profileDir string) error {
	f, err := os.Open(tarballPath)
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
	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		if err := extractOneMember(tr, hdr, profileDir); err != nil {
			return err
		}
	}
}

func extractOneMember(tr *tar.Reader, hdr *tar.Header, profileDir string) error {
	parts := splitTarParts(hdr.Name)
	if len(parts) < 2 {
		return nil
	}
	dest := filepath.Join(append([]string{profileDir}, parts[1:]...)...)
	if hdr.Typeflag == tar.TypeDir {
		return os.MkdirAll(dest, 0o700)
	}
	if err := os.MkdirAll(filepath.Dir(dest), 0o700); err != nil {
		return err
	}
	mode := fs.FileMode(hdr.Mode) & 0o777
	if mode == 0 {
		mode = 0o600
	}
	out, err := os.OpenFile(dest, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, mode)
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, tr); err != nil {
		_ = out.Close()
		return err
	}
	return out.Close()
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
	for _, p := range parts {
		if p == ".." {
			return true
		}
	}
	return false
}
