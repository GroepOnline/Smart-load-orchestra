package runtime

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const cpuFixture = "some avg10=1.50 avg60=0.25 avg300=0.10 total=123456\n"
const memFixture = "some avg10=2.00 avg60=1.00 avg300=0.50 total=42\n" +
	"full avg10=0.50 avg60=0.25 avg300=0.10 total=7\n"

func TestParsePSICPU(t *testing.T) {
	stats, err := parsePSI([]byte(cpuFixture))
	if err != nil {
		t.Fatal(err)
	}
	if stats.Some.Avg10 != 1.5 || stats.Some.Avg60 != 0.25 || stats.Some.Avg300 != 0.10 {
		t.Fatalf("avg values wrong: %+v", stats.Some)
	}
	if stats.Some.TotalMicros != 123456 {
		t.Fatalf("total = %d", stats.Some.TotalMicros)
	}
	if stats.Full != nil {
		t.Fatal("cpu fixture should have no full line")
	}
}

func TestParsePSIFullLine(t *testing.T) {
	stats, err := parsePSI([]byte(memFixture))
	if err != nil {
		t.Fatal(err)
	}
	if stats.Full == nil {
		t.Fatal("missing full record")
	}
	if stats.Full.Avg10 != 0.5 || stats.Full.TotalMicros != 7 {
		t.Fatalf("full values wrong: %+v", stats.Full)
	}
}

func TestParsePSIErrors(t *testing.T) {
	for _, tt := range []struct {
		name string
		data string
	}{
		{"empty", ""},
		{"blank lines", "\n\n  \n"},
		{"unknown record", "bogus avg10=1 avg60=1 avg300=1 total=1\n"},
		{"duplicate some", "some avg10=1 avg60=1 avg300=1 total=1\nsome avg10=1 avg60=1 avg300=1 total=1\n"},
		{"duplicate full", memFixture + "full avg10=1 avg60=1 avg300=1 total=1\n"},
		{"missing some", "full avg10=1 avg60=1 avg300=1 total=1\n"},
		{"bad float", "some avg10=abc avg60=1 avg300=1 total=1\n"},
		{"nan", "some avg10=NaN avg60=1 avg300=1 total=1\n"},
		{"inf", "some avg10=+Inf avg60=1 avg300=1 total=1\n"},
		{"negative avg", "some avg10=-1 avg60=1 avg300=1 total=1\n"},
		{"over hundred", "some avg10=101 avg60=1 avg300=1 total=1\n"},
		{"bad total", "some avg10=1 avg60=1 avg300=1 total=-5\n"},
		{"missing total", "some avg10=1 avg60=1 avg300=1\n"},
		{"missing avg300", "some avg10=1 avg60=1 total=1\n"},
		{"malformed field", "some avg10 avg60=1 avg300=1 total=1\n"},
		{"duplicate field", "some avg10=1 avg10=2 avg60=1 avg300=1 total=1\n"},
		{"unknown field", "some avg10=1 avg60=1 avg300=1 total=1 bogus=2\n"},
		{"empty value", "some avg10= avg60=1 avg300=1 total=1\n"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := parsePSI([]byte(tt.data)); err == nil {
				t.Fatal("expected parse error")
			}
		})
	}
}

func writePSIFixture(t *testing.T, dir string, cpu, mem, ioData string) {
	t.Helper()
	for name, data := range map[string]string{"cpu": cpu, "memory": mem, "io": ioData} {
		if data == "" {
			continue
		}
		if err := os.WriteFile(filepath.Join(dir, name), []byte(data), 0o600); err != nil {
			t.Fatal(err)
		}
	}
}

func TestPSIReaderRead(t *testing.T) {
	dir := t.TempDir()
	writePSIFixture(t, dir, cpuFixture, memFixture, memFixture)
	snap, err := NewPSIReader(dir).Read()
	if err != nil {
		t.Fatal(err)
	}
	if snap.CPU.Some.Avg10 != 1.5 || snap.Memory.Full == nil || snap.IO.Some.TotalMicros != 42 {
		t.Fatalf("unexpected snapshot: %+v", snap)
	}
}

func TestPSIReaderMissingProcfs(t *testing.T) {
	r := NewPSIReader(filepath.Join(t.TempDir(), "does-not-exist"))
	_, err := r.Read()
	if !errors.Is(err, ErrPSIUnavailable) {
		t.Fatalf("err = %v; want ErrPSIUnavailable", err)
	}
}

func TestPSIReaderPartialMissing(t *testing.T) {
	dir := t.TempDir()
	writePSIFixture(t, dir, cpuFixture, "", memFixture) // memory missing
	_, err := NewPSIReader(dir).Read()
	if !errors.Is(err, ErrPSIUnavailable) {
		t.Fatalf("err = %v; want ErrPSIUnavailable", err)
	}
}

func TestPSIReaderMalformed(t *testing.T) {
	dir := t.TempDir()
	writePSIFixture(t, dir, "garbage\n", memFixture, memFixture)
	_, err := NewPSIReader(dir).Read()
	if err == nil {
		t.Fatal("expected error")
	}
	if errors.Is(err, ErrPSIUnavailable) {
		t.Fatalf("malformed data misreported as unavailable: %v", err)
	}
	if _, ok := errors.AsType[*PSIError](err); !ok {
		t.Fatalf("error type %T; want *PSIError", err)
	}
}

func TestPSIReaderNonLinux(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	writePSIFixture(t, dir, cpuFixture, memFixture, memFixture)
	r := NewPSIReader(dir)
	r.goos = "darwin"
	_, err := r.Read()
	if !errors.Is(err, ErrPSIUnavailable) {
		t.Fatalf("err = %v; want ErrPSIUnavailable", err)
	}
	if !strings.Contains(err.Error(), "darwin") {
		t.Fatalf("err = %v; want the injected OS named", err)
	}
}

func TestPSIReaderZeroValueDefaults(t *testing.T) {
	t.Parallel()
	_, err := (&PSIReader{goos: "plan9"}).Read()
	if !errors.Is(err, ErrPSIUnavailable) {
		t.Fatalf("err = %v; want ErrPSIUnavailable", err)
	}
	var zero PSIReader
	if _, err := zero.ReadResource(PSIResourceCPU); err != nil &&
		!errors.Is(err, ErrPSIUnavailable) && !strings.Contains(err.Error(), defaultPSIRoot) {
		t.Fatalf("zero-value reader did not read %s: %v", defaultPSIRoot, err)
	}
}

func TestPSIReaderAvailableAndDefaultRoot(t *testing.T) {
	dir := t.TempDir()
	writePSIFixture(t, dir, cpuFixture, memFixture, memFixture)
	r := NewPSIReader(dir)
	if !r.Available() {
		t.Fatal("Available() = false on valid fixture")
	}
	if NewPSIReader("").root != defaultPSIRoot {
		t.Fatal("empty root did not default to /proc/pressure")
	}
	if NewPSIReader(filepath.Join(t.TempDir(), "none")).Available() {
		t.Fatal("Available() = true on missing procfs")
	}
}

func TestPSIErrorString(t *testing.T) {
	e := &PSIError{Path: "/x", Err: errors.New("boom")}
	if !strings.Contains(e.Error(), "/x") || !strings.Contains(e.Error(), "boom") {
		t.Fatalf("bad error string: %v", e)
	}
}

// TestPSIReaderUnknownResource pins that only the three documented resources
// are joined into a path: an unknown name must not escape the pressure root
// and must not be reported as unavailable procfs.
func TestPSIReaderUnknownResource(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "secret"), []byte(cpuFixture), 0o600); err != nil {
		t.Fatal(err)
	}
	r := NewPSIReader(dir)
	for _, res := range []PSIResource{"", "secret", "../secret", "cpu/../secret", "CPU"} {
		_, err := r.ReadResource(res)
		if err == nil {
			t.Fatalf("resource %q accepted", res)
		}
		if errors.Is(err, ErrPSIUnavailable) {
			t.Fatalf("resource %q misreported as unavailable: %v", res, err)
		}
	}
}

// TestParsePSIPercentGrammar pins the strict decimal grammar: the parser
// accepts only what the kernel prints and refuses the other spellings
// strconv.ParseFloat tolerates.
func TestParsePSIPercentGrammar(t *testing.T) {
	for _, tt := range []struct {
		value string
		want  float64
		ok    bool
	}{
		{"0.00", 0, true},
		{"1.5", 1.5, true},
		{"100", 100, true},
		{"100.00", 100, true},
		{"0", 0, true},
		{"", 0, false},
		{"1.", 0, false},
		{".5", 0, false},
		{"+1", 0, false},
		{"-1", 0, false},
		{"1e1", 0, false},
		{"0x1p-2", 0, false},
		{"NaN", 0, false},
		{"Inf", 0, false},
		{"1_0", 0, false},
		{"100.01", 0, false},
		{"1..2", 0, false},
	} {
		got, ok := parsePSIPercent(tt.value)
		if ok != tt.ok || (ok && got != tt.want) {
			t.Fatalf("parsePSIPercent(%q) = %v, %v; want %v, %v", tt.value, got, ok, tt.want, tt.ok)
		}
	}
}
