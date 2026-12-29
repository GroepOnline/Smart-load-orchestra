//go:build linux

package runtime

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"golang.org/x/sys/unix"
)

const (
	// Class A Linux cgroup v2 cpu.max period in microseconds.
	// source: https://docs.kernel.org/admin-guide/cgroup-v2.html#cpu-interface-files
	// checked: 2026-12-28
	cgroupCPUPeriodMicros int64 = 100_000

	// Class A Linux cgroup v2 minimum cpu.max quota in microseconds.
	// source: https://docs.kernel.org/admin-guide/cgroup-v2.html#cpu-interface-files
	// checked: 2026-12-28
	cgroupCPUMinQuotaMicros int64 = 1_000

	// Class A Linux cgroup v2 cleanup retry bound for kernel task reaping.
	// source: https://docs.kernel.org/admin-guide/cgroup-v2.html#core-interface-files
	// checked: 2026-12-28
	cgroupCleanupRetries = 10

	// Class A Linux cgroup v2 cleanup retry sleep step.
	// source: https://docs.kernel.org/admin-guide/cgroup-v2.html#core-interface-files
	// checked: 2026-12-28
	cgroupCleanupRetryDelay = 15 * time.Millisecond

	// Class A Linux cgroup v2 unified hierarchy mount point.
	// source: https://docs.kernel.org/admin-guide/cgroup-v2.html#mounting
	// checked: 2026-12-29
	cgroupMountPrefix = "/sys/fs/cgroup"
)

// CgroupV2Config configures per-attempt cgroup v2 resource enforcement.
type CgroupV2Config struct {
	Root           string
	DefaultPidsMax int64
}

// CgroupV2Manager creates and tears down dedicated per-attempt cgroup v2 leaf
// directories under a delegated cgroup root.
type CgroupV2Manager struct {
	root           string
	defaultPidsMax int64
	seq            atomic.Uint64
}

// NewCgroupV2Manager validates cfg and returns a cgroup v2 manager.
func NewCgroupV2Manager(cfg CgroupV2Config) (*CgroupV2Manager, error) {
	if !filepath.IsAbs(cfg.Root) {
		return nil, errors.New("runtime: cgroup v2 root must be an absolute path")
	}
	if strings.ContainsAny(cfg.Root, "\x00\r\n") {
		return nil, errors.New("runtime: cgroup v2 root contains a control character")
	}
	if cfg.DefaultPidsMax < 0 {
		return nil, errors.New("runtime: cgroup v2 default pids.max must be non-negative")
	}
	return &CgroupV2Manager{
		root:           filepath.Clean(cfg.Root),
		defaultPidsMax: cfg.DefaultPidsMax,
	}, nil
}

// Root returns the cleaned cgroup v2 root directory.
func (m *CgroupV2Manager) Root() string {
	if m == nil {
		return ""
	}
	return m.root
}

// Probe verifies that the configured cgroup v2 root exists, exposes cgroup v2
// control files, and allows creating and removing child leaf directories.
func (m *CgroupV2Manager) Probe() error {
	if m == nil {
		return errors.New("runtime: nil cgroup v2 manager")
	}
	info, err := os.Stat(m.root)
	if err != nil {
		return fmt.Errorf("runtime: stat cgroup v2 root %q: %w", m.root, err)
	}
	if !info.IsDir() {
		return fmt.Errorf("runtime: cgroup v2 root %q is not a directory", m.root)
	}
	if _, err := os.Stat(filepath.Join(m.root, "cgroup.controllers")); err != nil {
		return fmt.Errorf("runtime: cgroup v2 controllers file missing under %q: %w", m.root, err)
	}
	raw, err := os.ReadFile(filepath.Join(m.root, "cgroup.subtree_control"))
	if err != nil {
		return fmt.Errorf("runtime: read cgroup v2 subtree_control under %q: %w", m.root, err)
	}
	enabled := make(map[string]bool)
	for _, controller := range strings.Fields(string(raw)) {
		enabled[strings.TrimPrefix(controller, "+")] = true
	}
	for _, controller := range []string{"cpu", "memory", "pids"} {
		if !enabled[controller] {
			return fmt.Errorf("runtime: cgroup v2 controller %q is not enabled for children under %q", controller, m.root)
		}
	}
	probeDir := filepath.Join(m.root, fmt.Sprintf("probe-%d-%d", os.Getpid(), m.seq.Add(1)))
	if err := os.Mkdir(probeDir, 0o700); err != nil {
		return fmt.Errorf("runtime: cgroup v2 root %q is not writable: %w", m.root, err)
	}
	if err := os.Remove(probeDir); err != nil {
		return fmt.Errorf("runtime: cleanup cgroup v2 probe leaf: %w", err)
	}
	return nil
}

// CgroupLeaf represents one dedicated per-attempt cgroup v2 leaf directory.
type CgroupLeaf struct {
	path        string
	cleanupOnce sync.Once
	cleanupErr  error
}

// Path returns the filesystem path of the cgroup v2 leaf directory.
func (l *CgroupLeaf) Path() string {
	if l == nil {
		return ""
	}
	return l.path
}

// CreateLeaf creates a dedicated cgroup v2 leaf directory and writes cpu.max,
// memory.max, and pids.max limits from res. On any failure it cleans up the
// partial leaf directory and returns an error.
func (m *CgroupV2Manager) CreateLeaf(attemptID string, res *domain.Resources, pidsMax int64) (*CgroupLeaf, error) {
	if m == nil {
		return nil, errors.New("runtime: nil cgroup v2 manager")
	}
	if pidsMax <= 0 {
		pidsMax = m.defaultPidsMax
	}
	leafName := fmt.Sprintf("att-%s-%d-%d", sanitizePathToken(attemptID), os.Getpid(), m.seq.Add(1))
	leafPath := filepath.Join(m.root, leafName)
	if err := os.Mkdir(leafPath, 0o700); err != nil {
		return nil, fmt.Errorf("runtime: create cgroup v2 leaf: %w", err)
	}
	leaf := &CgroupLeaf{path: leafPath}
	if err := leaf.applyLimits(res, pidsMax); err != nil {
		_ = os.Remove(leafPath)
		return nil, err
	}
	return leaf, nil
}

func formatCPUMax(cpuMillis int64) string {
	quota := cpuMillis * (cgroupCPUPeriodMicros / 1000)
	if quota < cgroupCPUMinQuotaMicros {
		quota = cgroupCPUMinQuotaMicros
	}
	return fmt.Sprintf("%d %d", quota, cgroupCPUPeriodMicros)
}

func (l *CgroupLeaf) applyLimits(res *domain.Resources, pidsMax int64) error {
	if res != nil {
		if res.CPUMillis > 0 {
			if err := writeCgroupFile(filepath.Join(l.path, "cpu.max"), formatCPUMax(res.CPUMillis)); err != nil {
				return fmt.Errorf("runtime: configure cgroup cpu.max: %w", err)
			}
		}
		if res.MemoryBytes > 0 {
			if err := writeCgroupFile(filepath.Join(l.path, "memory.max"), strconv.FormatInt(res.MemoryBytes, 10)); err != nil {
				return fmt.Errorf("runtime: configure cgroup memory.max: %w", err)
			}
		}
	}
	if pidsMax > 0 {
		if err := writeCgroupFile(filepath.Join(l.path, "pids.max"), strconv.FormatInt(pidsMax, 10)); err != nil {
			return fmt.Errorf("runtime: configure cgroup pids.max: %w", err)
		}
	}
	return nil
}

func writeCgroupFile(path, value string) error {
	return os.WriteFile(path, []byte(value+"\n"), 0o600)
}

// Attach moves pid into this cgroup v2 leaf via cgroup.procs.
func (l *CgroupLeaf) Attach(pid int) error {
	if l == nil {
		return errors.New("runtime: nil cgroup v2 leaf")
	}
	if pid <= 0 {
		return fmt.Errorf("runtime: invalid pid %d for cgroup attach", pid)
	}
	if err := writeCgroupFile(filepath.Join(l.path, "cgroup.procs"), strconv.Itoa(pid)); err != nil {
		return fmt.Errorf("runtime: attach pid %d to cgroup leaf: %w", pid, err)
	}
	return nil
}

// Kill terminates every process currently inside this cgroup v2 leaf. It
// prefers cgroup.kill (Linux 5.14+) and falls back to signaling every PID
// listed in cgroup.procs with SIGKILL.
func (l *CgroupLeaf) Kill() error {
	if l == nil {
		return nil
	}
	killPath := filepath.Join(l.path, "cgroup.kill")
	if _, err := os.Stat(killPath); err == nil {
		if err := writeCgroupFile(killPath, "1"); err == nil {
			return nil
		}
	}
	return l.killProcsFallback()
}

func (l *CgroupLeaf) killProcsFallback() error {
	freezePath := filepath.Join(l.path, "cgroup.freeze")
	if _, statErr := os.Stat(freezePath); statErr == nil {
		if writeCgroupFile(freezePath, "1") == nil {
			defer func() { _ = writeCgroupFile(freezePath, "0") }()
		}
	}
	raw, err := os.ReadFile(filepath.Join(l.path, "cgroup.procs"))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	var errs []error
	for _, field := range strings.Fields(string(raw)) {
		pid, parseErr := strconv.Atoi(field)
		if parseErr != nil || pid <= 0 {
			continue
		}
		if sigErr := l.signalCgroupPID(pid); sigErr != nil {
			errs = append(errs, sigErr)
		}
	}
	return errors.Join(errs...)
}

func (l *CgroupLeaf) signalCgroupPID(pid int) error {
	pidfd, err := unix.PidfdOpen(pid, 0)
	if err != nil {
		if errors.Is(err, syscall.ESRCH) {
			return nil
		}
		if errors.Is(err, syscall.ENOSYS) {
			if !l.pidBelongsToCgroup(pid) {
				return nil
			}
			if sigErr := syscall.Kill(pid, syscall.SIGKILL); sigErr != nil && !errors.Is(sigErr, syscall.ESRCH) {
				return sigErr
			}
			return nil
		}
		return err
	}
	defer func() { _ = unix.Close(pidfd) }()
	if !l.pidBelongsToCgroup(pid) {
		return nil
	}
	if sigErr := unix.PidfdSendSignal(pidfd, unix.SIGKILL, nil, 0); sigErr != nil && !errors.Is(sigErr, syscall.ESRCH) {
		return sigErr
	}
	return nil
}

func (l *CgroupLeaf) pidBelongsToCgroup(pid int) bool {
	if l.path != cgroupMountPrefix && !strings.HasPrefix(l.path, cgroupMountPrefix+"/") {
		return true
	}
	rel := strings.TrimPrefix(l.path, cgroupMountPrefix)
	if rel == "" {
		rel = "/"
	}
	raw, err := os.ReadFile(fmt.Sprintf("/proc/%d/cgroup", pid))
	if err != nil {
		return false
	}
	for _, line := range strings.Split(strings.TrimSpace(string(raw)), "\n") {
		if after, ok := strings.CutPrefix(line, "0::"); ok {
			return after == rel || strings.HasPrefix(after, rel+"/")
		}
	}
	return false
}

// Cleanup kills any remaining processes in the leaf and removes the cgroup v2
// directory. It is safe and idempotent across concurrent or repeated calls.
func (l *CgroupLeaf) Cleanup() error {
	if l == nil {
		return nil
	}
	l.cleanupOnce.Do(func() {
		killErr := l.Kill()
		var rmErr error
		for attempt := 0; attempt < cgroupCleanupRetries; attempt++ {
			rmErr = os.Remove(l.path)
			if rmErr == nil || errors.Is(rmErr, os.ErrNotExist) {
				rmErr = nil
				break
			}
			_ = l.Kill()
			time.Sleep(cgroupCleanupRetryDelay)
		}
		if rmErr != nil {
			l.cleanupErr = errors.Join(killErr, fmt.Errorf("runtime: remove cgroup v2 leaf %q: %w", l.path, rmErr))
			return
		}
		l.cleanupErr = killErr
	})
	return l.cleanupErr
}

func sanitizePathToken(raw string) string {
	var b strings.Builder
	b.Grow(len(raw))
	for _, r := range raw {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' {
			b.WriteRune(r)
		} else {
			b.WriteByte('_')
		}
	}
	if b.Len() == 0 {
		return "unknown"
	}
	return b.String()
}
