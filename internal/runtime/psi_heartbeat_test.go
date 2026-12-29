package runtime

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

type fixedPSIClock struct {
	now time.Time
}

func (c fixedPSIClock) Now() time.Time { return c.now }

func writeHeartbeatPSIFixture(t *testing.T, root, cpuAvg10, memAvg10, ioAvg10 string) {
	t.Helper()
	files := map[string]string{
		"cpu":    "some avg10=" + cpuAvg10 + " avg60=1.00 avg300=0.50 total=100\nfull avg10=0.00 avg60=0.00 avg300=0.00 total=0\n",
		"memory": "some avg10=" + memAvg10 + " avg60=1.00 avg300=0.50 total=100\nfull avg10=0.00 avg60=0.00 avg300=0.00 total=0\n",
		"io":     "some avg10=" + ioAvg10 + " avg60=1.00 avg300=0.50 total=100\nfull avg10=0.00 avg60=0.00 avg300=0.00 total=0\n",
	}
	for name, content := range files {
		if err := os.WriteFile(filepath.Join(root, name), []byte(content), 0o600); err != nil {
			t.Fatalf("write psi fixture %s: %v", name, err)
		}
	}
}

func TestAttachHeartbeatPSISamplesFixture(t *testing.T) {
	root := t.TempDir()
	writeHeartbeatPSIFixture(t, root, "12.34", "5.50", "0.25")
	now := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)

	hb := Heartbeat{AvailableSlots: 3, Capacity: Capacity{CPUMillis: 1000, MemoryBytes: 1024}}
	if err := attachHeartbeatPSI(&hb, NewPSIReader(root), fixedPSIClock{now: now}); err != nil {
		t.Fatalf("attachHeartbeatPSI unexpected error: %v", err)
	}

	if hb.CPUAvg10Micro == nil || *hb.CPUAvg10Micro != 12_340_000 {
		t.Fatalf("CPUAvg10Micro=%v, want 12340000", hb.CPUAvg10Micro)
	}
	if hb.MemoryAvg10Micro == nil || *hb.MemoryAvg10Micro != 5_500_000 {
		t.Fatalf("MemoryAvg10Micro=%v, want 5500000", hb.MemoryAvg10Micro)
	}
	if hb.IOAvg10Micro == nil || *hb.IOAvg10Micro != 250_000 {
		t.Fatalf("IOAvg10Micro=%v, want 250000", hb.IOAvg10Micro)
	}
	if hb.AsOfMs == nil || *hb.AsOfMs != now.UnixMilli() {
		t.Fatalf("AsOfMs=%v, want %d", hb.AsOfMs, now.UnixMilli())
	}
	if err := hb.validate(); err != nil {
		t.Fatalf("validate() unexpected error: %v", err)
	}
}

func TestAttachHeartbeatPSIOmitsWhenUnavailable(t *testing.T) {
	missingRoot := filepath.Join(t.TempDir(), "does-not-exist")
	now := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)

	hb := Heartbeat{AvailableSlots: 2, Capacity: Capacity{CPUMillis: 1000, MemoryBytes: 1024}}
	if err := attachHeartbeatPSI(&hb, NewPSIReader(missingRoot), fixedPSIClock{now: now}); err != nil {
		t.Fatalf("attachHeartbeatPSI unexpected error on unavailable PSI: %v", err)
	}

	if hb.CPUAvg10Micro != nil || hb.MemoryAvg10Micro != nil || hb.IOAvg10Micro != nil || hb.AsOfMs != nil {
		t.Fatalf("expected nil PSI fields when unavailable, got cpu=%v mem=%v io=%v as_of=%v",
			hb.CPUAvg10Micro, hb.MemoryAvg10Micro, hb.IOAvg10Micro, hb.AsOfMs)
	}
	if err := hb.validate(); err != nil {
		t.Fatalf("validate() without PSI failed: %v", err)
	}
}

func TestHeartbeatValidatePSI(t *testing.T) {
	int64Ptr := func(v int64) *int64 { return &v }
	validCap := Capacity{CPUMillis: 1000, MemoryBytes: 1024}

	cases := []struct {
		name    string
		hb      Heartbeat
		wantErr bool
	}{
		{
			name: "no_psi",
			hb:   Heartbeat{AvailableSlots: 1, Capacity: validCap},
		},
		{
			name: "valid_psi",
			hb: Heartbeat{
				AvailableSlots:   1,
				Capacity:         validCap,
				CPUAvg10Micro:    int64Ptr(0),
				MemoryAvg10Micro: int64Ptr(50_000_000),
				IOAvg10Micro:     int64Ptr(100_000_000),
				AsOfMs:           int64Ptr(1700000000000),
			},
		},
		{
			name: "partial_psi_rejected",
			hb: Heartbeat{
				AvailableSlots: 1,
				Capacity:       validCap,
				CPUAvg10Micro:  int64Ptr(1_000_000),
			},
			wantErr: true,
		},
		{
			name: "negative_cpu_rejected",
			hb: Heartbeat{
				AvailableSlots:   1,
				Capacity:         validCap,
				CPUAvg10Micro:    int64Ptr(-1),
				MemoryAvg10Micro: int64Ptr(0),
				IOAvg10Micro:     int64Ptr(0),
				AsOfMs:           int64Ptr(1700000000000),
			},
			wantErr: true,
		},
		{
			name: "above_100pct_rejected",
			hb: Heartbeat{
				AvailableSlots:   1,
				Capacity:         validCap,
				CPUAvg10Micro:    int64Ptr(100_000_001),
				MemoryAvg10Micro: int64Ptr(0),
				IOAvg10Micro:     int64Ptr(0),
				AsOfMs:           int64Ptr(1700000000000),
			},
			wantErr: true,
		},
		{
			name: "zero_as_of_rejected",
			hb: Heartbeat{
				AvailableSlots:   1,
				Capacity:         validCap,
				CPUAvg10Micro:    int64Ptr(0),
				MemoryAvg10Micro: int64Ptr(0),
				IOAvg10Micro:     int64Ptr(0),
				AsOfMs:           int64Ptr(0),
			},
			wantErr: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.hb.validate()
			if tc.wantErr && err == nil {
				t.Fatalf("expected error, got nil")
			}
			if !tc.wantErr && err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
		})
	}
}

func TestAttemptRunnerBuildHeartbeatReportsPSIReadError(t *testing.T) {
	now := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)

	// 1. Malformed PSI file -> non-ErrPSIUnavailable error must be reported via OnPSIError.
	badRoot := t.TempDir()
	if err := os.WriteFile(filepath.Join(badRoot, "cpu"), []byte("malformed psi line\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	var reported []error
	r := &AttemptRunner{
		cfg: RunnerConfig{
			Capacity:       Capacity{CPUMillis: 1000, MemoryBytes: 1024},
			AvailableSlots: 1,
			PSI:            NewPSIReader(badRoot),
			Clock:          fixedPSIClock{now: now},
			OnPSIError:     func(err error) { reported = append(reported, err) },
		},
	}
	hb := r.buildHeartbeat()
	if len(reported) != 1 {
		t.Fatalf("reported PSI errors=%d, want 1", len(reported))
	}
	if hb.CPUAvg10Micro != nil || hb.MemoryAvg10Micro != nil || hb.IOAvg10Micro != nil || hb.AsOfMs != nil {
		t.Fatalf("expected nil PSI fields on read failure, got %+v", hb)
	}

	// 2. Missing PSI directory -> ErrPSIUnavailable must remain silent omit.
	reported = nil
	r.cfg.PSI = NewPSIReader(filepath.Join(t.TempDir(), "missing"))
	hb = r.buildHeartbeat()
	if len(reported) != 0 {
		t.Fatalf("reported PSI errors on ErrPSIUnavailable=%v, want none", reported)
	}
	if hb.CPUAvg10Micro != nil || hb.AsOfMs != nil {
		t.Fatalf("expected nil PSI fields when unavailable, got %+v", hb)
	}
}
