package runtime

import (
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/GroepOnline/Smart-load-orchestra/internal/clock"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

const (
	// Class A metadata filename recording LRU last-access timestamp for a
	// trust-tiered local cache partition.
	// source: https://specifications.freedesktop.org/basedir-spec/latest/
	// checked: 2026-12-28
	cacheLRUMetaFile = ".lru-meta.json"

	// Class A directory prefix marking cache partitions atomically staged for
	// out-of-lock deletion during LRU eviction.
	// source: https://specifications.freedesktop.org/basedir-spec/latest/
	// checked: 2026-12-29
	cacheEvictingPrefix = ".evicting-"
)

// LocalCacheConfig configures the host-local trust-tiered cache manager.
type LocalCacheConfig struct {
	Root              string
	DefaultQuotaBytes int64
	TierQuotaBytes    map[string]int64
	Clock             domain.Clock
}

// LocalCacheManager manages persistent host-local GOCACHE, GOMODCACHE, and
// XDG_CACHE_HOME directories partitioned strictly by TrustTier and SourceID
// with per-tier disk quotas and LRU eviction.
type LocalCacheManager struct {
	root         string
	defaultQuota int64
	tierQuotas   map[string]int64
	clock        domain.Clock
	removeDirFn  func(string) error

	mu       sync.Mutex
	inUse    map[string]int
	leased   map[string]bool
	evictSeq uint64
}

// CacheLease binds one attempt to its GOCACHE, GOMODCACHE, and XDG_CACHE_HOME
// directories plus the shared cache root and leased partition path for mount
// namespace isolation.
type CacheLease struct {
	GoBuildDir       string
	GoModDir         string
	XDGDir           string
	Persistent       bool
	CacheRoot        string
	PartitionDir     string
	ForeignTierRoots []string
	release          func() error
}

// Release releases the cache partition lock and enforces per-tier LRU quota.
func (l *CacheLease) Release() error {
	if l == nil || l.release == nil {
		return nil
	}
	return l.release()
}

type cachePartitionMeta struct {
	LastUsedUnixNano int64 `json:"last_used_unix_nano"`
}

// NewLocalCacheManager validates cfg and returns a trust-tiered cache manager.
func NewLocalCacheManager(cfg LocalCacheConfig) (*LocalCacheManager, error) {
	if !filepath.IsAbs(cfg.Root) {
		return nil, errors.New("runtime: local cache root must be an absolute path")
	}
	if strings.ContainsAny(cfg.Root, "\x00\r\n") {
		return nil, errors.New("runtime: local cache root contains a control character")
	}
	if cfg.DefaultQuotaBytes < 0 {
		return nil, errors.New("runtime: local cache default quota must be non-negative")
	}
	quotas := make(map[string]int64, len(cfg.TierQuotaBytes))
	for tier, limit := range cfg.TierQuotaBytes {
		norm, err := normalizeCacheKey("trust tier", tier)
		if err != nil {
			return nil, err
		}
		if limit < 0 {
			return nil, fmt.Errorf("runtime: local cache quota for tier %q must be non-negative", tier)
		}
		quotas[norm] = limit
	}
	cleaned, err := filepath.Abs(filepath.Clean(cfg.Root))
	if err != nil {
		return nil, fmt.Errorf("runtime: normalize local cache root: %w", err)
	}
	return &LocalCacheManager{
		root:         cleaned,
		defaultQuota: cfg.DefaultQuotaBytes,
		tierQuotas:   quotas,
		clock:        cfg.Clock,
		inUse:        make(map[string]int),
		leased:       make(map[string]bool),
	}, nil
}

// Root returns the cleaned cache root directory.
func (m *LocalCacheManager) Root() string {
	if m == nil {
		return ""
	}
	return m.root
}

func (m *LocalCacheManager) now() time.Time {
	if m.clock != nil {
		return m.clock.Now().UTC()
	}
	return clock.NowUTC()
}

func (m *LocalCacheManager) quotaForTier(tier string) int64 {
	if limit, ok := m.tierQuotas[tier]; ok {
		return limit
	}
	return m.defaultQuota
}

func normalizeCacheKey(label, raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || trimmed == "." || trimmed == ".." || strings.HasPrefix(trimmed, cacheEvictingPrefix) {
		return "", fmt.Errorf("runtime: invalid cache %s %q", label, raw)
	}
	if strings.ContainsAny(trimmed, "/\\\x00\r\n") {
		return "", fmt.Errorf("runtime: cache %s %q contains invalid path character", label, raw)
	}
	return trimmed, nil
}

func cachePolicyDisablesReuse(policy string) bool {
	switch strings.ToLower(strings.TrimSpace(policy)) {
	case "none", "disabled", "ephemeral", "off":
		return true
	default:
		return false
	}
}

func ephemeralCacheLease(workspace, cacheRoot string, foreign []string) (*CacheLease, error) {
	base := filepath.Join(workspace, "cache")
	goBuild := filepath.Join(base, "go-build")
	goMod := filepath.Join(base, "go-mod")
	for _, dir := range []string{base, goBuild, goMod} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return nil, fmt.Errorf("runtime: create ephemeral cache dir: %w", err)
		}
	}
	return &CacheLease{
		GoBuildDir:       goBuild,
		GoModDir:         goMod,
		XDGDir:           base,
		Persistent:       false,
		CacheRoot:        cacheRoot,
		ForeignTierRoots: foreign,
	}, nil
}

// ForeignTierRoots returns existing cache tier directories under m.root other
// than trustTier so the sandbox mount namespace can hide them completely.
func (m *LocalCacheManager) ForeignTierRoots(trustTier string) []string {
	return m.foreignCacheRoots(trustTier, "")
}

func (m *LocalCacheManager) foreignCacheRoots(trustTier, sourceID string) []string {
	if m == nil {
		return nil
	}
	entries, err := os.ReadDir(m.root)
	if err != nil {
		return nil
	}
	out := make([]string, 0, len(entries))
	for _, entry := range entries {
		if !entry.IsDir() || strings.HasPrefix(entry.Name(), cacheEvictingPrefix) {
			continue
		}
		if entry.Name() != trustTier {
			out = append(out, filepath.Join(m.root, entry.Name()))
			continue
		}
		if sourceID == "" {
			continue
		}
		tierDir := filepath.Join(m.root, entry.Name())
		siblings, sibErr := os.ReadDir(tierDir)
		if sibErr != nil {
			continue
		}
		for _, sib := range siblings {
			if !sib.IsDir() || sib.Name() == sourceID || strings.HasPrefix(sib.Name(), cacheEvictingPrefix) {
				continue
			}
			out = append(out, filepath.Join(tierDir, sib.Name()))
		}
	}
	return out
}

// Acquire returns a CacheLease partitioned strictly by (trustTier, sourceID).
// If cachePolicy disables reuse, or if another concurrent attempt already holds
// the exclusive writable lease for the same partition, Acquire falls back to
// an isolated per-attempt ephemeral cache inside workspace so writable cache
// directories are never shared without lock isolation.
func (m *LocalCacheManager) Acquire(trustTier, sourceID, cachePolicy, workspace string) (*CacheLease, error) {
	if m == nil {
		return ephemeralCacheLease(workspace, "", nil)
	}
	tier, err := normalizeCacheKey("trust tier", trustTier)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(m.root, 0o700); err != nil {
		return nil, fmt.Errorf("runtime: ensure local cache root: %w", err)
	}
	if cachePolicyDisablesReuse(cachePolicy) {
		return ephemeralCacheLease(workspace, m.root, m.ForeignTierRoots(""))
	}
	source, err := normalizeCacheKey("source id", sourceID)
	if err != nil {
		return nil, err
	}
	partKey := tier + "/" + source
	partDir := filepath.Join(m.root, tier, source)

	m.mu.Lock()
	if m.leased[partKey] {
		foreign := m.ForeignTierRoots("")
		m.mu.Unlock()
		return ephemeralCacheLease(workspace, m.root, foreign)
	}
	m.leased[partKey] = true
	m.inUse[partKey]++
	m.mu.Unlock()

	goBuild := filepath.Join(partDir, "go-build")
	goMod := filepath.Join(partDir, "go-mod")
	xdg := filepath.Join(partDir, "xdg")
	for _, dir := range []string{partDir, goBuild, goMod, xdg} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			m.releasePartitionLock(partKey)
			return nil, fmt.Errorf("runtime: create tiered cache partition: %w", err)
		}
	}
	_ = m.touchMeta(partDir)

	var once sync.Once
	var relErr error
	return &CacheLease{
		GoBuildDir:       goBuild,
		GoModDir:         goMod,
		XDGDir:           xdg,
		Persistent:       true,
		CacheRoot:        m.root,
		PartitionDir:     partDir,
		ForeignTierRoots: m.foreignCacheRoots(tier, source),
		release: func() error {
			once.Do(func() {
				_ = m.touchMeta(partDir)
				m.releasePartitionLock(partKey)
				relErr = m.enforceTierQuota(tier)
			})
			return relErr
		},
	}, nil
}

func (m *LocalCacheManager) releasePartitionLock(partKey string) {
	m.mu.Lock()
	delete(m.leased, partKey)
	if m.inUse[partKey] > 0 {
		m.inUse[partKey]--
		if m.inUse[partKey] == 0 {
			delete(m.inUse, partKey)
		}
	}
	m.mu.Unlock()
}

func (m *LocalCacheManager) touchMeta(partDir string) error {
	raw, err := json.Marshal(cachePartitionMeta{LastUsedUnixNano: m.now().UnixNano()})
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(partDir, cacheLRUMetaFile), raw, 0o600)
}

type cachePartitionEntry struct {
	key      string
	path     string
	lastUsed int64
	size     int64
}

func (m *LocalCacheManager) enforceTierQuota(tier string) error {
	quota := m.quotaForTier(tier)
	if quota <= 0 {
		return nil
	}
	tierDir := filepath.Join(m.root, tier)
	entries, err := os.ReadDir(tierDir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	parts, total := m.collectTierPartitions(tier, tierDir, entries)
	if total <= quota {
		return nil
	}
	slices.SortFunc(parts, func(a, b cachePartitionEntry) int {
		if c := cmp.Compare(a.lastUsed, b.lastUsed); c != 0 {
			return c
		}
		return cmp.Compare(a.key, b.key)
	})
	return m.evictTierPartitions(parts, total, quota)
}

func (m *LocalCacheManager) collectTierPartitions(tier, tierDir string, entries []os.DirEntry) ([]cachePartitionEntry, int64) {
	parts := make([]cachePartitionEntry, 0, len(entries))
	var total int64
	for _, entry := range entries {
		if !entry.IsDir() || strings.HasPrefix(entry.Name(), cacheEvictingPrefix) {
			continue
		}
		partPath := filepath.Join(tierDir, entry.Name())
		size := dirSizeBytes(partPath)
		total += size
		parts = append(parts, cachePartitionEntry{
			key:      tier + "/" + entry.Name(),
			path:     partPath,
			lastUsed: readPartitionLastUsed(partPath),
			size:     size,
		})
	}
	return parts, total
}

func (m *LocalCacheManager) removePartitionDir(path string) error {
	if m.removeDirFn != nil {
		return m.removeDirFn(path)
	}
	return removeAllWritable(path)
}

func (m *LocalCacheManager) stageEviction(part cachePartitionEntry) (string, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.inUse[part.key] > 0 || m.leased[part.key] {
		return "", false, nil
	}
	m.evictSeq++
	tombstone := filepath.Join(filepath.Dir(part.path), fmt.Sprintf("%s%d-%d", cacheEvictingPrefix, os.Getpid(), m.evictSeq))
	if err := os.Rename(part.path, tombstone); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return "", false, nil
		}
		return "", false, fmt.Errorf("runtime: stage evict cache partition %q: %w", part.key, err)
	}
	return tombstone, true, nil
}

func (m *LocalCacheManager) evictTierPartitions(parts []cachePartitionEntry, total, quota int64) error {
	var errs []error
	for _, part := range parts {
		if total <= quota {
			break
		}
		tombstone, staged, err := m.stageEviction(part)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		if !staged {
			continue
		}
		total -= part.size
		if rmErr := m.removePartitionDir(tombstone); rmErr != nil {
			errs = append(errs, fmt.Errorf("runtime: evict cache partition %q: %w", part.key, rmErr))
		}
	}
	return errors.Join(errs...)
}

func readPartitionLastUsed(partPath string) int64 {
	raw, err := os.ReadFile(filepath.Join(partPath, cacheLRUMetaFile)) //nolint:gosec // reads metadata from managed cache partition
	if err == nil {
		var meta cachePartitionMeta
		if json.Unmarshal(raw, &meta) == nil && meta.LastUsedUnixNano > 0 {
			return meta.LastUsedUnixNano
		}
	}
	if info, err := os.Stat(partPath); err == nil {
		return info.ModTime().UnixNano()
	}
	return 0
}

func dirSizeBytes(root string) int64 {
	var total int64
	_ = filepath.WalkDir(root, func(_ string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil //nolint:nilerr // best-effort directory size calculation ignores walk errors
		}
		if info, statErr := d.Info(); statErr == nil {
			total += info.Size()
		}
		return nil
	})
	return total
}
