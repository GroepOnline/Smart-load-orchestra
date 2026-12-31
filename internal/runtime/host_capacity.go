package runtime

import (
	"bufio"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	goruntime "runtime"
	"strconv"
	"strings"
)

const (
	// Class A Linux procfs memory information path.
	// source: https://docs.kernel.org/filesystems/proc.html#meminfo
	// checked: 2026-12-31
	defaultMeminfoPath = "/proc/meminfo"

	// Class A Linux cgroup v2 unified hierarchy mount point for host capacity probing.
	// source: https://docs.kernel.org/admin-guide/cgroup-v2.html#mounting
	// checked: 2026-12-31
	defaultCgroupRoot = "/sys/fs/cgroup"

	// Class A Kubernetes/POSIX millicore conversion factor (1 vCPU = 1000 millicores).
	// source: https://docs.kernel.org/admin-guide/cgroup-v2.html#cpu-interface-files
	// checked: 2026-12-31
	millicoresPerCPU int64 = 1000

	// Class A KiB-to-bytes multiplier used by /proc/meminfo kB fields.
	// source: https://docs.kernel.org/filesystems/proc.html#meminfo
	// checked: 2026-12-31
	kibibyteBytes int64 = 1024
)

// HostCapacityProber probes local host CPU, memory, and disk capacity using
// only the Go standard library so chef-runner stays CGO_ENABLED=0 compatible.
type HostCapacityProber struct {
	MeminfoPath string
	CgroupRoot  string
	NumCPU      func() int
	StatfsAvail func(path string) (int64, error)
}

// ProbeHostCapacity probes the local host's CPU (millicores), memory (bytes),
// and available disk capacity (bytes) for diskPath (falling back to "." when
// diskPath is empty).
func ProbeHostCapacity(diskPath string) (Capacity, error) {
	return (&HostCapacityProber{}).Probe(diskPath)
}

// FillProbedCapacity probes host hardware and populates only the capacity
// fields that were not explicitly supplied by the caller.
func FillProbedCapacity(cap *Capacity, hasCPU, hasMem, hasDisk bool, diskPath string) error {
	return (&HostCapacityProber{}).FillMissing(cap, hasCPU, hasMem, hasDisk, diskPath)
}

// FillMissing probes only the capacity fields not explicitly supplied by the
// caller and updates cap atomically once all required probes succeed.
func (p *HostCapacityProber) FillMissing(cap *Capacity, hasCPU, hasMem, hasDisk bool, diskPath string) error {
	if hasCPU && hasMem && hasDisk {
		return nil
	}
	var (
		cpuMillis int64
		memBytes  int64
		diskBytes int64
		err       error
	)
	if !hasCPU {
		if cpuMillis, err = p.probeCPUMillis(); err != nil {
			return fmt.Errorf("auto-probe host capacity: %w", err)
		}
	}
	if !hasMem {
		if memBytes, err = p.probeMemoryBytes(); err != nil {
			return fmt.Errorf("auto-probe host capacity: %w", err)
		}
	}
	if !hasDisk {
		if diskBytes, err = p.probeDiskBytes(diskPath); err != nil {
			return fmt.Errorf("auto-probe host capacity: %w", err)
		}
	}
	if !hasCPU {
		cap.CPUMillis = cpuMillis
	}
	if !hasMem {
		cap.MemoryBytes = memBytes
	}
	if !hasDisk {
		cap.DiskBytes = diskBytes
	}
	return nil
}

// Probe detects CPU, memory, and disk capacity for the host.
func (p *HostCapacityProber) Probe(diskPath string) (Capacity, error) {
	cpuMillis, err := p.probeCPUMillis()
	if err != nil {
		return Capacity{}, err
	}
	memBytes, err := p.probeMemoryBytes()
	if err != nil {
		return Capacity{}, err
	}
	diskBytes, err := p.probeDiskBytes(diskPath)
	if err != nil {
		return Capacity{}, err
	}
	return Capacity{
		CPUMillis:   cpuMillis,
		MemoryBytes: memBytes,
		DiskBytes:   diskBytes,
	}, nil
}

func (p *HostCapacityProber) cgroupRoot() string {
	if p != nil && strings.TrimSpace(p.CgroupRoot) != "" {
		return p.CgroupRoot
	}
	return defaultCgroupRoot
}

func (p *HostCapacityProber) meminfoPath() string {
	if p != nil && strings.TrimSpace(p.MeminfoPath) != "" {
		return p.MeminfoPath
	}
	return defaultMeminfoPath
}

func (p *HostCapacityProber) probeCPUMillis() (int64, error) {
	numCPUFn := goruntime.NumCPU
	if p != nil && p.NumCPU != nil {
		numCPUFn = p.NumCPU
	}
	cpus := numCPUFn()
	if cpus < 1 {
		return 0, errors.New("runtime: unable to detect host CPU count")
	}
	hostMillis := int64(cpus) * millicoresPerCPU
	if capped, ok := readCgroupCPUMillis(p.cgroupRoot()); ok && capped > 0 && capped < hostMillis {
		return capped, nil
	}
	return hostMillis, nil
}

func readCgroupCPUMillis(cgroupRoot string) (int64, bool) {
	if millis, ok := readCgroupV2CPUMillis(filepath.Join(cgroupRoot, "cpu.max")); ok {
		return millis, true
	}
	return readCgroupV1CPUMillis(
		filepath.Join(cgroupRoot, "cpu", "cpu.cfs_quota_us"),
		filepath.Join(cgroupRoot, "cpu", "cpu.cfs_period_us"),
	)
}

func readCgroupV2CPUMillis(path string) (int64, bool) {
	raw, err := os.ReadFile(path) //nolint:gosec // reads kernel cgroup v2 cpu.max interface file
	if err != nil {
		return 0, false
	}
	fields := strings.Fields(string(raw))
	if len(fields) < 2 || fields[0] == "max" {
		return 0, false
	}
	quota, err1 := strconv.ParseInt(fields[0], 10, 64)
	period, err2 := strconv.ParseInt(fields[1], 10, 64)
	return quotaPeriodToMillis(quota, period, err1 == nil && err2 == nil)
}

func readCgroupV1CPUMillis(quotaPath, periodPath string) (int64, bool) {
	qRaw, err1 := os.ReadFile(quotaPath)  //nolint:gosec // reads kernel cgroup v1 cpu.cfs_quota_us interface file
	pRaw, err2 := os.ReadFile(periodPath) //nolint:gosec // reads kernel cgroup v1 cpu.cfs_period_us interface file
	if err1 != nil || err2 != nil {
		return 0, false
	}
	quota, err1 := strconv.ParseInt(strings.TrimSpace(string(qRaw)), 10, 64)
	period, err2 := strconv.ParseInt(strings.TrimSpace(string(pRaw)), 10, 64)
	return quotaPeriodToMillis(quota, period, err1 == nil && err2 == nil)
}

func quotaPeriodToMillis(quota, period int64, ok bool) (int64, bool) {
	if !ok || quota <= 0 || period <= 0 {
		return 0, false
	}
	if quota > math.MaxInt64/millicoresPerCPU {
		return 0, false
	}
	millis := max((quota*millicoresPerCPU)/period, 1)
	return millis, true
}

func (p *HostCapacityProber) probeMemoryBytes() (int64, error) {
	hostBytes, err := readMeminfoTotalBytes(p.meminfoPath())
	if err != nil {
		return 0, err
	}
	if capped, ok := readCgroupMemoryBytes(p.cgroupRoot()); ok && capped > 0 && capped < hostBytes {
		return capped, nil
	}
	return hostBytes, nil
}

func readMeminfoTotalBytes(path string) (int64, error) {
	f, err := os.Open(path) //nolint:gosec // reads kernel /proc/meminfo or test fixture
	if err != nil {
		return 0, fmt.Errorf("runtime: read %s: %w", path, err)
	}
	defer func() { _ = f.Close() }()

	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if !strings.HasPrefix(line, "MemTotal:") {
			continue
		}
		fields := strings.Fields(strings.TrimPrefix(line, "MemTotal:"))
		if len(fields) == 0 {
			return 0, fmt.Errorf("runtime: parse MemTotal in %s: empty value", path)
		}
		kib, parseErr := strconv.ParseInt(fields[0], 10, 64)
		if parseErr != nil || kib <= 0 {
			return 0, fmt.Errorf("runtime: parse MemTotal in %s: invalid value %q", path, fields[0])
		}
		if kib > math.MaxInt64/kibibyteBytes {
			return math.MaxInt64, nil
		}
		return kib * kibibyteBytes, nil
	}
	if err := scanner.Err(); err != nil {
		return 0, fmt.Errorf("runtime: scan %s: %w", path, err)
	}
	return 0, fmt.Errorf("runtime: MemTotal not found in %s", path)
}

func readCgroupMemoryBytes(cgroupRoot string) (int64, bool) {
	if limit, ok := readPositiveInt64File(filepath.Join(cgroupRoot, "memory.max")); ok {
		return limit, true
	}
	return readPositiveInt64File(filepath.Join(cgroupRoot, "memory", "memory.limit_in_bytes"))
}

func readPositiveInt64File(path string) (int64, bool) {
	raw, err := os.ReadFile(path) //nolint:gosec // reads kernel cgroup memory limit file
	if err != nil {
		return 0, false
	}
	text := strings.TrimSpace(string(raw))
	if text == "" || text == "max" {
		return 0, false
	}
	val, err := strconv.ParseInt(text, 10, 64)
	if err != nil || val <= 0 {
		return 0, false
	}
	return val, true
}

func (p *HostCapacityProber) probeDiskBytes(diskPath string) (int64, error) {
	target := resolveExistingDiskProbePath(diskPath)
	statfsFn := statfsAvailableBytes
	if p != nil && p.StatfsAvail != nil {
		statfsFn = p.StatfsAvail
	}
	avail, err := statfsFn(target)
	if err != nil {
		return 0, fmt.Errorf("runtime: probe disk capacity for %q: %w", target, err)
	}
	if avail < 0 {
		return 0, fmt.Errorf("runtime: invalid negative disk capacity %d for %q", avail, target)
	}
	return avail, nil
}

func resolveExistingDiskProbePath(diskPath string) string {
	target := strings.TrimSpace(diskPath)
	if target == "" {
		return "."
	}
	cleaned := filepath.Clean(target)
	for {
		if _, err := os.Stat(cleaned); err == nil {
			return cleaned
		}
		parent := filepath.Dir(cleaned)
		if parent == cleaned {
			return "."
		}
		cleaned = parent
	}
}
