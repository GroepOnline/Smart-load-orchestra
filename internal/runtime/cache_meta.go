package runtime

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
)

const (
	// Class A host-only metadata directory under the cache root storing per-partition
	// LRU timestamps outside sandbox-writable cache partitions.
	// source: https://specifications.freedesktop.org/basedir-spec/latest/
	// checked: 2026-12-30
	cacheMetaDirName = ".meta"

	// Class A file extension for per-partition LRU metadata JSON files stored under
	// the host-only cache metadata directory.
	// source: https://www.rfc-editor.org/rfc/rfc8259
	// checked: 2026-12-30
	cacheMetaFileExt = ".json"

	// Class A upper bound on cache metadata file reads to bound memory usage on
	// corrupted files.
	// source: https://www.rfc-editor.org/rfc/rfc8259
	// checked: 2026-12-30
	cacheMetaMaxBytes = 4096
)

func ensureRealDirInRoot(root *os.Root, name string, create bool) error {
	info, err := root.Lstat(name)
	if err == nil {
		if !info.IsDir() {
			return fmt.Errorf("runtime: cache metadata path %q is not a directory", name)
		}
		return nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if !create {
		return os.ErrNotExist
	}
	if mkErr := root.Mkdir(name, 0o700); mkErr != nil && !errors.Is(mkErr, os.ErrExist) {
		return mkErr
	}
	info, err = root.Lstat(name)
	if err != nil {
		return err
	}
	if !info.IsDir() {
		return fmt.Errorf("runtime: cache metadata path %q is not a directory", name)
	}
	return nil
}

func (m *LocalCacheManager) openMetaTierRoot(tier string, create bool) (*os.Root, error) {
	root, err := os.OpenRoot(m.root)
	if err != nil {
		return nil, err
	}
	defer func() { _ = root.Close() }()

	if err := ensureRealDirInRoot(root, cacheMetaDirName, create); err != nil {
		return nil, err
	}
	metaRoot, err := root.OpenRoot(cacheMetaDirName)
	if err != nil {
		return nil, err
	}
	defer func() { _ = metaRoot.Close() }()

	if err := ensureRealDirInRoot(metaRoot, tier, create); err != nil {
		return nil, err
	}
	return metaRoot.OpenRoot(tier)
}

func (m *LocalCacheManager) touchMeta(tier, source string) error {
	raw, err := json.Marshal(cachePartitionMeta{LastUsedUnixNano: m.now().UnixNano()})
	if err != nil {
		return err
	}
	tierRoot, err := m.openMetaTierRoot(tier, true)
	if err != nil {
		return err
	}
	defer func() { _ = tierRoot.Close() }()

	metaFile := source + cacheMetaFileExt
	if info, lstatErr := tierRoot.Lstat(metaFile); lstatErr == nil {
		if !info.Mode().IsRegular() {
			return fmt.Errorf("runtime: cache metadata %q is not a regular file", metaFile)
		}
	} else if !errors.Is(lstatErr, os.ErrNotExist) {
		return lstatErr
	}

	cleanupStaleMetaTemps(tierRoot, source)

	tmpName := fmt.Sprintf(".tmp-%s-%d-%d", source, os.Getpid(), m.metaSeq.Add(1))
	f, err := tierRoot.OpenFile(tmpName, os.O_WRONLY|os.O_CREATE|os.O_EXCL|cacheMetaNoFollowFlag, 0o600)
	if err != nil {
		return err
	}
	if _, writeErr := f.Write(raw); writeErr != nil {
		_ = f.Close()
		_ = tierRoot.Remove(tmpName)
		return writeErr
	}
	if closeErr := f.Close(); closeErr != nil {
		_ = tierRoot.Remove(tmpName)
		return closeErr
	}
	if renameErr := tierRoot.Rename(tmpName, metaFile); renameErr != nil {
		_ = tierRoot.Remove(tmpName)
		return renameErr
	}
	return nil
}

func (m *LocalCacheManager) removeMeta(tier, source string) error {
	tierRoot, err := m.openMetaTierRoot(tier, false)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	defer func() { _ = tierRoot.Close() }()

	cleanupStaleMetaTemps(tierRoot, source)
	if err := tierRoot.Remove(source + cacheMetaFileExt); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

func cleanupStaleMetaTemps(tierRoot *os.Root, source string) {
	dir, err := tierRoot.Open(".")
	if err != nil {
		return
	}
	defer func() { _ = dir.Close() }()

	entries, err := dir.ReadDir(-1)
	if err != nil {
		return
	}
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		if isMetaTempForSource(entry.Name(), source) {
			_ = tierRoot.Remove(entry.Name())
		}
	}
}

func isMetaTempForSource(name, source string) bool {
	prefix := ".tmp-" + source + "-"
	rest, ok := strings.CutPrefix(name, prefix)
	if !ok {
		return false
	}
	pidPart, seqPart, ok := strings.Cut(rest, "-")
	return ok && isAllASCIIWholeNumber(pidPart) && isAllASCIIWholeNumber(seqPart)
}

func isAllASCIIWholeNumber(s string) bool {
	if s == "" {
		return false
	}
	for i := range len(s) {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

func (m *LocalCacheManager) readPartitionLastUsed(tier, source, partPath string) int64 {
	if ts, ok := m.readMetaFileNoFollow(tier, source); ok {
		return ts
	}
	return readPartitionLastUsed(partPath)
}

func (m *LocalCacheManager) readMetaFileNoFollow(tier, source string) (int64, bool) {
	tierRoot, err := m.openMetaTierRoot(tier, false)
	if err != nil {
		return 0, false
	}
	defer func() { _ = tierRoot.Close() }()

	metaFile := source + cacheMetaFileExt
	linfo, err := tierRoot.Lstat(metaFile)
	if err != nil || !linfo.Mode().IsRegular() {
		return 0, false
	}
	f, err := tierRoot.OpenFile(metaFile, os.O_RDONLY|cacheMetaNoFollowFlag, 0)
	if err != nil {
		return 0, false
	}
	defer func() { _ = f.Close() }()

	finfo, err := f.Stat()
	if err != nil || !finfo.Mode().IsRegular() || !os.SameFile(linfo, finfo) {
		return 0, false
	}
	raw, err := io.ReadAll(io.LimitReader(f, cacheMetaMaxBytes))
	if err != nil {
		return 0, false
	}
	var meta cachePartitionMeta
	if json.Unmarshal(raw, &meta) != nil || meta.LastUsedUnixNano <= 0 {
		return 0, false
	}
	return meta.LastUsedUnixNano, true
}

func readPartitionLastUsed(partPath string) int64 {
	if info, err := os.Lstat(partPath); err == nil && info.IsDir() {
		return info.ModTime().UnixNano()
	}
	return 0
}
