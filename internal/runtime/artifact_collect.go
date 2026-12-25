package runtime

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/storage"
)

type artifactCandidate struct {
	relPath  string
	rootDir  string
	relOS    string
	fullPath string
	size     int64
}

type artifactCollector struct {
	seen       map[string]string
	candidates []artifactCandidate
	skipped    int
	logs       []string
}

func (c *artifactCollector) recordSkip(target, reason string) {
	c.skipped++
	c.logs = append(c.logs, fmt.Sprintf("artifacts: skipped (%s): %s", reason, target))
}

func (c *artifactCollector) addRegularFile(rootResolved, relOS, relSlash, fullPath string, info fs.FileInfo) {
	if err := storage.ValidateObjectPath(relSlash); err != nil {
		c.recordSkip(relSlash, fmt.Sprintf("invalid artifact path: %v", err))
		return
	}
	if !info.Mode().IsRegular() {
		c.recordSkip(relSlash, "not a regular file")
		return
	}
	if err := verifyNoSymlinkEscape(rootResolved, relSlash, fullPath); err != nil {
		c.recordSkip(relSlash, err.Error())
		return
	}
	if prevPath, exists := c.seen[relSlash]; exists {
		if prevPath != fullPath {
			c.recordSkip(relSlash, "duplicate artifact path")
		}
		return
	}
	c.seen[relSlash] = fullPath
	c.candidates = append(c.candidates, artifactCandidate{
		relPath:  relSlash,
		rootDir:  rootResolved,
		relOS:    relOS,
		fullPath: fullPath,
		size:     info.Size(),
	})
}

func verifyNoSymlinkEscape(rootResolved, relSlash, fullPath string) error {
	cur := rootResolved
	for _, seg := range strings.Split(relSlash, "/") {
		cur = filepath.Join(cur, seg)
		linfo, err := os.Lstat(cur)
		if err != nil {
			return fmt.Errorf("stat path component: %v", err)
		}
		if linfo.Mode()&os.ModeSymlink != 0 {
			return errors.New("symlink is not allowed")
		}
	}
	resolved, err := filepath.EvalSymlinks(fullPath)
	if err != nil {
		return fmt.Errorf("resolve path: %v", err)
	}
	rel, err := filepath.Rel(rootResolved, resolved)
	if err != nil || rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) || filepath.IsAbs(rel) {
		return errors.New("path escapes workspace root")
	}
	return nil
}

func resolveExistingRoot(dir string) (string, bool, error) {
	if strings.TrimSpace(dir) == "" {
		return "", false, nil
	}
	info, err := os.Lstat(dir)
	if errors.Is(err, os.ErrNotExist) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	if !info.IsDir() {
		return "", false, errors.New("not a directory")
	}
	resolved, err := filepath.EvalSymlinks(dir)
	if err != nil {
		return "", false, err
	}
	return resolved, true, nil
}

func (c *artifactCollector) collectConventionDir(artifactDir string) {
	root, ok, err := resolveExistingRoot(artifactDir)
	if err != nil {
		c.recordSkip(artifactDir, fmt.Sprintf("artifact directory error: %v", err))
		return
	}
	if !ok {
		return
	}
	_ = filepath.WalkDir(root, func(walkPath string, entry fs.DirEntry, walkErr error) error {
		return c.walkConventionEntry(root, walkPath, entry, walkErr)
	})
}

func (c *artifactCollector) walkConventionEntry(root, walkPath string, entry fs.DirEntry, walkErr error) error {
	if walkErr != nil {
		c.recordSkip(walkPath, walkErr.Error())
		return nil
	}
	if walkPath == root {
		return nil
	}
	rel, err := filepath.Rel(root, walkPath)
	if err != nil {
		c.recordSkip(walkPath, err.Error())
		return nil
	}
	relSlash := filepath.ToSlash(rel)
	if entry.Type()&os.ModeSymlink != 0 {
		c.recordSkip(relSlash, "symlink")
		return nil
	}
	if entry.IsDir() {
		return nil
	}
	info, err := os.Lstat(walkPath)
	if err != nil {
		c.recordSkip(relSlash, err.Error())
		return nil
	}
	c.addRegularFile(root, rel, relSlash, walkPath, info)
	return nil
}

func validateDeclarativePattern(pattern string) error {
	if strings.TrimSpace(pattern) == "" {
		return errors.New("empty artifact path pattern")
	}
	if strings.HasPrefix(pattern, "/") || strings.ContainsRune(pattern, '\\') {
		return errors.New("artifact path must be slash-separated and workspace-relative")
	}
	for i := range len(pattern) {
		if ch := pattern[i]; ch < 0x20 || ch == 0x7f {
			return fmt.Errorf("artifact path contains control character 0x%02x", ch)
		}
	}
	for _, seg := range strings.Split(pattern, "/") {
		if seg == "" || seg == "." || seg == ".." {
			return fmt.Errorf("artifact path contains forbidden segment %q", seg)
		}
		if _, err := path.Match(seg, "x"); err != nil {
			return fmt.Errorf("invalid glob segment %q: %v", seg, err)
		}
	}
	return nil
}

func matchGlobSegments(patSegs, pathSegs []string) bool {
	if len(patSegs) == 0 {
		return len(pathSegs) == 0
	}
	if patSegs[0] == "**" {
		if matchGlobSegments(patSegs[1:], pathSegs) {
			return true
		}
		return len(pathSegs) > 0 && matchGlobSegments(patSegs, pathSegs[1:])
	}
	if len(pathSegs) == 0 {
		return false
	}
	ok, err := path.Match(patSegs[0], pathSegs[0])
	if err != nil || !ok {
		return false
	}
	return matchGlobSegments(patSegs[1:], pathSegs[1:])
}

func matchesAnyPattern(relSlash string, patterns [][]string) bool {
	pathSegs := strings.Split(relSlash, "/")
	for _, pat := range patterns {
		if matchGlobSegments(pat, pathSegs) {
			return true
		}
	}
	return false
}

func (c *artifactCollector) walkDeclarativeEntry(root, walkPath string, entry fs.DirEntry, walkErr error, patterns [][]string) error {
	if walkErr != nil {
		c.recordSkip(walkPath, walkErr.Error())
		return nil
	}
	if walkPath == root {
		return nil
	}
	rel, err := filepath.Rel(root, walkPath)
	if err != nil {
		return nil
	}
	relSlash := filepath.ToSlash(rel)
	if entry.Type()&os.ModeSymlink != 0 {
		if matchesAnyPattern(relSlash, patterns) {
			c.recordSkip(relSlash, "symlink")
		}
		return nil
	}
	if entry.IsDir() {
		if entry.Name() == ".git" {
			return filepath.SkipDir
		}
		return nil
	}
	if !matchesAnyPattern(relSlash, patterns) {
		return nil
	}
	info, err := os.Lstat(walkPath)
	if err != nil {
		c.recordSkip(relSlash, err.Error())
		return nil
	}
	c.addRegularFile(root, rel, relSlash, walkPath, info)
	return nil
}

func (c *artifactCollector) collectDeclarativePaths(workDir string, rawPatterns []string) {
	if len(rawPatterns) == 0 {
		return
	}
	validPatterns := make([][]string, 0, len(rawPatterns))
	for _, pat := range rawPatterns {
		if err := validateDeclarativePattern(pat); err != nil {
			c.recordSkip(pat, err.Error())
			continue
		}
		validPatterns = append(validPatterns, strings.Split(pat, "/"))
	}
	if len(validPatterns) == 0 {
		return
	}
	root, ok, err := resolveExistingRoot(workDir)
	if err != nil {
		c.recordSkip(workDir, fmt.Sprintf("workspace error: %v", err))
		return
	}
	if !ok {
		return
	}
	_ = filepath.WalkDir(root, func(walkPath string, entry fs.DirEntry, walkErr error) error {
		return c.walkDeclarativeEntry(root, walkPath, entry, walkErr, validPatterns)
	})
}
