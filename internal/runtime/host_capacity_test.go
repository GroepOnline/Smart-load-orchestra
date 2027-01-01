package runtime

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestHostCapacityProberCgroupV2AndMeminfo(t *testing.T) {
	dir := t.TempDir()
	meminfo := filepath.Join(dir, "meminfo")
	if err := os.WriteFile(meminfo, []byte("MemTotal:       16777216 kB\nMemFree:        1000000 kB\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	cgRoot := filepath.Join(dir, "cgroup")
	if err := os.MkdirAll(cgRoot, 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(cgRoot, "cpu.max"), []byte("250000 100000\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(cgRoot, "memory.max"), []byte("4294967296\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	var probedDiskTarget string
	prober := &HostCapacityProber{
		MeminfoPath: meminfo,
		CgroupRoot:  cgRoot,
		NumCPU:      func() int { return 8 },
		StatfsAvail: func(path string) (int64, error) {
			probedDiskTarget = path
			return 53687091200, nil
		},
	}

	missingChild := filepath.Join(dir, "workspaces", "nested", "missing")
	got, err := prober.Probe(missingChild)
	if err != nil {
		t.Fatalf("Probe: %v", err)
	}
	if got.CPUMillis != 2500 {
		t.Errorf("CPUMillis = %d; want 2500", got.CPUMillis)
	}
	if got.MemoryBytes != 4294967296 {
		t.Errorf("MemoryBytes = %d; want 4294967296", got.MemoryBytes)
	}
	if got.DiskBytes != 53687091200 {
		t.Errorf("DiskBytes = %d; want 53687091200", got.DiskBytes)
	}
	if probedDiskTarget != dir {
		t.Errorf("probedDiskTarget = %q; want existing parent %q", probedDiskTarget, dir)
	}
}

func TestHostCapacityProberCgroupV1AndUnlimited(t *testing.T) {
	dir := t.TempDir()
	meminfo := filepath.Join(dir, "meminfo")
	if err := os.WriteFile(meminfo, []byte("MemTotal:        8388608 kB\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	// 1. cgroup v2 "max" falls through to host values.
	cgMax := filepath.Join(dir, "cg-max")
	if err := os.MkdirAll(cgMax, 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(cgMax, "cpu.max"), []byte("max 100000\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(cgMax, "memory.max"), []byte("max\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	prober := &HostCapacityProber{
		MeminfoPath: meminfo,
		CgroupRoot:  cgMax,
		NumCPU:      func() int { return 4 },
		StatfsAvail: func(string) (int64, error) { return 1024, nil },
	}
	got, err := prober.Probe("")
	if err != nil {
		t.Fatalf("Probe (max): %v", err)
	}
	if got.CPUMillis != 4000 || got.MemoryBytes != 8388608*1024 || got.DiskBytes != 1024 {
		t.Fatalf("got = %+v; want host values (4000, %d, 1024)", got, 8388608*1024)
	}

	// 2. cgroup v1 caps CPU and memory when smaller than host.
	cgV1 := filepath.Join(dir, "cg-v1")
	if err := os.MkdirAll(filepath.Join(cgV1, "cpu"), 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(cgV1, "memory"), 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(cgV1, "cpu", "cpu.cfs_quota_us"), []byte("150000\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(cgV1, "cpu", "cpu.cfs_period_us"), []byte("100000\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(cgV1, "memory", "memory.limit_in_bytes"), []byte("2147483648\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	prober.CgroupRoot = cgV1
	got, err = prober.Probe(dir)
	if err != nil {
		t.Fatalf("Probe (v1): %v", err)
	}
	if got.CPUMillis != 1500 || got.MemoryBytes != 2147483648 {
		t.Fatalf("got = %+v; want v1 capped (1500, 2147483648)", got)
	}
}

func TestHostCapacityProberErrors(t *testing.T) {
	dir := t.TempDir()
	validMem := filepath.Join(dir, "mem-ok")
	if err := os.WriteFile(validMem, []byte("MemTotal: 1024 kB\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	badMem := filepath.Join(dir, "mem-bad")
	if err := os.WriteFile(badMem, []byte("MemTotal: nope kB\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	emptyMem := filepath.Join(dir, "mem-empty")
	if err := os.WriteFile(emptyMem, []byte("MemFree: 1024 kB\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name   string
		prober *HostCapacityProber
		want   string
	}{
		{
			name:   "zero cpu",
			prober: &HostCapacityProber{MeminfoPath: validMem, CgroupRoot: dir, NumCPU: func() int { return 0 }},
			want:   "CPU count",
		},
		{
			name:   "missing meminfo",
			prober: &HostCapacityProber{MeminfoPath: filepath.Join(dir, "missing"), CgroupRoot: dir, NumCPU: func() int { return 2 }},
			want:   "read",
		},
		{
			name:   "invalid meminfo value",
			prober: &HostCapacityProber{MeminfoPath: badMem, CgroupRoot: dir, NumCPU: func() int { return 2 }},
			want:   "invalid value",
		},
		{
			name:   "missing MemTotal line",
			prober: &HostCapacityProber{MeminfoPath: emptyMem, CgroupRoot: dir, NumCPU: func() int { return 2 }},
			want:   "MemTotal not found",
		},
		{
			name: "statfs error",
			prober: &HostCapacityProber{
				MeminfoPath: validMem,
				CgroupRoot:  dir,
				NumCPU:      func() int { return 2 },
				StatfsAvail: func(string) (int64, error) { return 0, errors.New("boom") },
			},
			want: "boom",
		},
		{
			name: "negative disk",
			prober: &HostCapacityProber{
				MeminfoPath: validMem,
				CgroupRoot:  dir,
				NumCPU:      func() int { return 2 },
				StatfsAvail: func(string) (int64, error) { return -5, nil },
			},
			want: "negative disk capacity",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := tc.prober.Probe(dir)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("err = %v; want containing %q", err, tc.want)
			}
		})
	}
}

func TestProbeHostCapacityLive(t *testing.T) {
	got, err := ProbeHostCapacity(t.TempDir())
	if err != nil {
		t.Fatalf("ProbeHostCapacity: %v", err)
	}
	if got.CPUMillis < 1 {
		t.Errorf("CPUMillis = %d; want >= 1", got.CPUMillis)
	}
	if got.MemoryBytes < 1 {
		t.Errorf("MemoryBytes = %d; want >= 1", got.MemoryBytes)
	}
	if got.DiskBytes < 0 {
		t.Errorf("DiskBytes = %d; want >= 0", got.DiskBytes)
	}
}

func TestHostCapacityProberFillMissingProbesOnlyUnsetFields(t *testing.T) {
	dir := t.TempDir()

	t.Run("disk-only probe succeeds when cpu and mem probes would fail", func(t *testing.T) {
		prober := &HostCapacityProber{
			MeminfoPath: filepath.Join(dir, "missing-meminfo"),
			CgroupRoot:  dir,
			NumCPU:      func() int { return 0 },
			StatfsAvail: func(string) (int64, error) { return 99999, nil },
		}
		cap := Capacity{CPUMillis: 4000, MemoryBytes: 8192}
		if err := prober.FillMissing(&cap, true, true, false, dir); err != nil {
			t.Fatalf("FillMissing(disk only): %v", err)
		}
		if cap.CPUMillis != 4000 || cap.MemoryBytes != 8192 || cap.DiskBytes != 99999 {
			t.Fatalf("cap = %+v; want {4000 8192 99999}", cap)
		}
	})

	t.Run("cpu-only probe succeeds when mem and disk probes would fail", func(t *testing.T) {
		prober := &HostCapacityProber{
			MeminfoPath: filepath.Join(dir, "missing-meminfo"),
			CgroupRoot:  dir,
			NumCPU:      func() int { return 4 },
			StatfsAvail: func(string) (int64, error) { return 0, errors.New("statfs boom") },
		}
		cap := Capacity{MemoryBytes: 16384, DiskBytes: 32768}
		if err := prober.FillMissing(&cap, false, true, true, dir); err != nil {
			t.Fatalf("FillMissing(cpu only): %v", err)
		}
		if cap.CPUMillis != 4000 || cap.MemoryBytes != 16384 || cap.DiskBytes != 32768 {
			t.Fatalf("cap = %+v; want {4000 16384 32768}", cap)
		}
	})

	t.Run("error does not partially mutate capacity", func(t *testing.T) {
		prober := &HostCapacityProber{
			MeminfoPath: filepath.Join(dir, "missing-meminfo"),
			CgroupRoot:  dir,
			NumCPU:      func() int { return 4 },
			StatfsAvail: func(string) (int64, error) { return 1024, nil },
		}
		cap := Capacity{CPUMillis: 100, MemoryBytes: 200, DiskBytes: 300}
		if err := prober.FillMissing(&cap, false, false, true, dir); err == nil {
			t.Fatal("expected error for missing meminfo")
		}
		if cap.CPUMillis != 100 || cap.MemoryBytes != 200 || cap.DiskBytes != 300 {
			t.Fatalf("cap mutated on error: %+v", cap)
		}
	})
}

func TestFillProbedCapacityAllProvidedAndMissing(t *testing.T) {
	cap := Capacity{CPUMillis: 2000, MemoryBytes: 4096, DiskBytes: 8192}
	if err := FillProbedCapacity(&cap, true, true, true, t.TempDir()); err != nil {
		t.Fatalf("FillProbedCapacity all provided: %v", err)
	}
	if cap.CPUMillis != 2000 || cap.MemoryBytes != 4096 || cap.DiskBytes != 8192 {
		t.Fatalf("unexpected mutation: %+v", cap)
	}
	var probed Capacity
	if err := FillProbedCapacity(&probed, false, false, false, t.TempDir()); err != nil {
		t.Fatalf("FillProbedCapacity auto-probe: %v", err)
	}
	if probed.CPUMillis <= 0 || probed.MemoryBytes <= 0 || probed.DiskBytes <= 0 {
		t.Fatalf("expected positive probed capacity, got %+v", probed)
	}
}
