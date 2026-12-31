package runtime

import (
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	goruntime "runtime"
)

// PSIResource identifies one /proc/pressure/<resource> file.
type PSIResource string

// Kernel pressure-stall information resources.
// source: https://docs.kernel.org/accounting/psi.html
// checked: 2026-11-24
const (
	PSIResourceCPU    PSIResource = "cpu"
	PSIResourceMemory PSIResource = "memory"
	PSIResourceIO     PSIResource = "io"
)

// ErrPSIUnavailable marks graceful degradation: non-Linux hosts or missing /
// unreadable procfs pressure files. errors.Is(err, ErrPSIUnavailable) is the
// supported probe.
var ErrPSIUnavailable = errors.New("runtime: psi pressure data unavailable")

// PSIError describes a malformed pressure file. It never matches
// ErrPSIUnavailable: corrupt data is a different failure class than a missing
// facility.
type PSIError struct {
	Path string
	Err  error
}

func (e *PSIError) Error() string { return fmt.Sprintf("runtime: psi %s: %v", e.Path, e.Err) }
func (e *PSIError) Unwrap() error { return e.Err }

// PSIWindow is one PSI record line ("some" or "full"). Avg* are percentages
// of wall time (0-100); TotalMicros is cumulative stall time in microseconds.
type PSIWindow struct {
	Avg10       float64 `json:"avg10"`
	Avg60       float64 `json:"avg60"`
	Avg300      float64 `json:"avg300"`
	TotalMicros uint64  `json:"total_micros"`
}

// PSIStats holds the parsed content of a single pressure file. Full is nil
// for resources that have no "full" line (cpu).
type PSIStats struct {
	Some PSIWindow  `json:"some"`
	Full *PSIWindow `json:"full,omitempty"`
}

// PSISnapshot is the structured pressure reading consumed by the ILB PSI
// filter.
type PSISnapshot struct {
	CPU    PSIStats `json:"cpu"`
	Memory PSIStats `json:"memory"`
	IO     PSIStats `json:"io"`
}

// PSIReader reads Linux PSI pressure files. root may point at a fixture
// directory for tests; the zero value reads the live procfs on the build
// target's OS.
type PSIReader struct {
	root string
	goos string
}

// defaultPSIRoot is the Linux kernel PSI procfs mount point.
// source: https://docs.kernel.org/accounting/psi.html
// checked: 2026-11-24
const defaultPSIRoot = "/proc/pressure"

// NewPSIReader returns a reader for root, or the live /proc/pressure tree when
// root is empty.
func NewPSIReader(root string) *PSIReader {
	if root == "" {
		root = defaultPSIRoot
	}
	return &PSIReader{root: root, goos: goruntime.GOOS}
}

// ReadResource parses one pressure resource.
func (r *PSIReader) ReadResource(res PSIResource) (PSIStats, error) {
	root, goos := r.root, r.goos
	if root == "" {
		root = defaultPSIRoot
	}
	if goos == "" {
		goos = goruntime.GOOS
	}
	// Only the three documented resources are joined into a path: an unknown
	// name is a programming error, not unavailable procfs, and must never
	// escape the pressure directory.
	if !res.valid() {
		return PSIStats{}, fmt.Errorf("runtime: unknown psi resource %q", res)
	}
	path := filepath.Join(root, string(res))
	if goos != "linux" {
		return PSIStats{}, fmt.Errorf("%w: %s is not Linux", ErrPSIUnavailable, goos)
	}
	data, err := os.ReadFile(path) //nolint:gosec // reads Linux procfs/cgroup PSI metrics path
	if err != nil {
		return PSIStats{}, fmt.Errorf("%w: %s: %w", ErrPSIUnavailable, path, err)
	}
	stats, err := parsePSI(data)
	if err != nil {
		return PSIStats{}, &PSIError{Path: path, Err: err}
	}
	return stats, nil
}

// valid reports whether res is one of the three kernel pressure resources.
func (res PSIResource) valid() bool {
	switch res {
	case PSIResourceCPU, PSIResourceMemory, PSIResourceIO:
		return true
	}
	return false
}

// Read returns cpu, memory and io pressure stats. The first failing resource
// aborts the read; callers should probe with errors.Is(err, ErrPSIUnavailable).
func (r *PSIReader) Read() (PSISnapshot, error) {
	var snap PSISnapshot
	var err error
	if snap.CPU, err = r.ReadResource(PSIResourceCPU); err != nil {
		return PSISnapshot{}, err
	}
	if snap.Memory, err = r.ReadResource(PSIResourceMemory); err != nil {
		return PSISnapshot{}, err
	}
	if snap.IO, err = r.ReadResource(PSIResourceIO); err != nil {
		return PSISnapshot{}, err
	}
	return snap, nil
}

// Available reports whether live pressure data can be read right now.
func (r *PSIReader) Available() bool {
	_, err := r.ReadResource(PSIResourceCPU)
	return err == nil
}

// parsePSI parses the content of one /proc/pressure/<resource> file. Each
// non-empty line is "<some|full> avg10=<f> avg60=<f> avg300=<f> total=<us>".
// The parser pins the documented kernel ABI strictly: unknown records or
// fields, duplicates and missing required fields fail closed as PSIError, so
// a kernel format change surfaces as an explicit error instead of silently
// producing wrong data for the ILB PSI filter.
func parsePSI(data []byte) (PSIStats, error) {
	var stats PSIStats
	seenSome, seenFull := false, false
	for lineNo, raw := range strings.Split(string(data), "\n") {
		line := strings.TrimSpace(raw)
		if line == "" {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) == 0 {
			continue
		}
		var window PSIWindow
		switch fields[0] {
		case "some":
			if seenSome {
				return PSIStats{}, fmt.Errorf("line %d: duplicate some record", lineNo+1)
			}
			seenSome = true
		case "full":
			if seenFull {
				return PSIStats{}, fmt.Errorf("line %d: duplicate full record", lineNo+1)
			}
			seenFull = true
		default:
			return PSIStats{}, fmt.Errorf("line %d: unknown record %q", lineNo+1, fields[0])
		}
		if err := parsePSIFields(fields[1:], &window); err != nil {
			return PSIStats{}, fmt.Errorf("line %d: %w", lineNo+1, err)
		}
		if fields[0] == "some" {
			stats.Some = window
		} else {
			stats.Full = &window
		}
	}
	if !seenSome {
		return PSIStats{}, errors.New("missing some record")
	}
	return stats, nil
}

func parsePSIFields(fields []string, w *PSIWindow) error {
	seen := map[string]bool{}
	for _, field := range fields {
		key, value, ok := strings.Cut(field, "=")
		if !ok || key == "" || value == "" {
			return fmt.Errorf("malformed field %q", field)
		}
		if seen[key] {
			return fmt.Errorf("duplicate field %q", key)
		}
		seen[key] = true
		switch key {
		case "avg10", "avg60", "avg300":
			if err := parsePSIAverage(key, value, w); err != nil {
				return err
			}
		case "total":
			v, err := strconv.ParseUint(value, 10, 64)
			if err != nil {
				return fmt.Errorf("invalid total value %q", value)
			}
			w.TotalMicros = v
		default:
			return fmt.Errorf("unknown field %q", key)
		}
	}
	for _, key := range []string{"avg10", "avg60", "avg300", "total"} {
		if !seen[key] {
			return fmt.Errorf("missing field %q", key)
		}
	}
	return nil
}

func parsePSIAverage(key, value string, w *PSIWindow) error {
	v, ok := parsePSIPercent(value)
	if !ok {
		return fmt.Errorf("invalid %s value %q", key, value)
	}
	switch key {
	case "avg10":
		w.Avg10 = v
	case "avg60":
		w.Avg60 = v
	case "avg300":
		w.Avg300 = v
	}
	return nil
}

// parsePSIPercent accepts exactly the grammar the kernel prints for the
// averages ("%0.2f": unsigned digits with an optional fractional part) and
// rejects signs, exponents, hex floats and NaN/Inf spellings that
// strconv.ParseFloat would otherwise accept.
func parsePSIPercent(value string) (float64, bool) {
	if !decimalLiteral(value) {
		return 0, false
	}
	v, err := strconv.ParseFloat(value, 64)
	if err != nil || math.IsNaN(v) || math.IsInf(v, 0) || v < 0 || v > 100 {
		return 0, false
	}
	return v, true
}

// decimalLiteral reports whether value is an unsigned decimal literal with an
// optional fractional part.
func decimalLiteral(value string) bool {
	if value == "" || value[len(value)-1] == '.' {
		return false
	}
	digits, dot := 0, false
	for i, r := range value {
		switch {
		case r >= '0' && r <= '9':
			digits++
		case r == '.' && !dot && i > 0:
			dot = true
		default:
			return false
		}
	}
	return digits > 0
}
