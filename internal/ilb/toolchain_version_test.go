package ilb

import "testing"

func TestToolchainVersionSatisfiesEdgeCases(t *testing.T) {
	cases := []struct {
		name    string
		spec    string
		version string
		want    bool
	}{
		// Valid 1-, 2-, and 3-part specs.
		{name: "major match", spec: "22", version: "22.14.0", want: true},
		{name: "major minor match", spec: "1.27", version: "1.27.5", want: true},
		{name: "exact match", spec: "1.85.0", version: "1.85.0", want: true},
		{name: "zero parts", spec: "0", version: "0.0.0", want: true},
		{name: "zero exact", spec: "0.0.0", version: "0.0.0", want: true},
		{name: "four digit parts", spec: "9999.9999.9999", version: "9999.9999.9999", want: true},
		{name: "four digit major prefix", spec: "2026", version: "2026.12.1", want: true},

		// Valid inputs that do not satisfy.
		{name: "major mismatch", spec: "22", version: "24.22.3", want: false},
		{name: "prefix digit boundary", spec: "2", version: "22.0.0", want: false},
		{name: "minor prefix digit boundary", spec: "1.2", version: "1.27.0", want: false},
		{name: "minor mismatch", spec: "1.27", version: "1.26.2", want: false},
		{name: "patch mismatch", spec: "1.85.0", version: "1.85.1", want: false},

		// Invalid specs.
		{name: "empty spec", spec: "", version: "1.2.3", want: false},
		{name: "dot spec", spec: ".", version: "1.2.3", want: false},
		{name: "leading dot spec", spec: ".1", version: "1.2.3", want: false},
		{name: "trailing dot 1-part spec", spec: "1.", version: "1.2.3", want: false},
		{name: "trailing dot 2-part spec", spec: "1.2.", version: "1.2.3", want: false},
		{name: "trailing dot 3-part spec", spec: "1.2.3.", version: "1.2.3", want: false},
		{name: "empty middle part spec", spec: "1..3", version: "1.2.3", want: false},
		{name: "four part spec", spec: "1.2.3.4", version: "1.2.3", want: false},
		{name: "leading zero major spec", spec: "01", version: "1.2.3", want: false},
		{name: "double zero spec", spec: "00", version: "0.0.0", want: false},
		{name: "leading zero minor spec", spec: "1.02", version: "1.2.3", want: false},
		{name: "leading zero patch spec", spec: "1.2.03", version: "1.2.3", want: false},
		{name: "five digit major spec", spec: "10000", version: "10000.0.0", want: false},
		{name: "five digit minor spec", spec: "1.10000", version: "1.10000.0", want: false},
		{name: "v prefix spec", spec: "v1.2.3", version: "1.2.3", want: false},
		{name: "range spec", spec: ">=1.2.3", version: "1.2.3", want: false},
		{name: "prerelease spec", spec: "1.2.3-rc1", version: "1.2.3", want: false},
		{name: "whitespace spec", spec: "1.2.3 ", version: "1.2.3", want: false},
		{name: "non-ascii digit spec", spec: "1.٢", version: "1.2.3", want: false},

		// Invalid versions (must be exact 3 parts).
		{name: "empty version", spec: "1", version: "", want: false},
		{name: "1-part version", spec: "1", version: "1", want: false},
		{name: "2-part version", spec: "1.2", version: "1.2", want: false},
		{name: "trailing dot version", spec: "1.2.3", version: "1.2.3.", want: false},
		{name: "leading dot version", spec: "1.2.3", version: ".1.2.3", want: false},
		{name: "four part version", spec: "1.2.3", version: "1.2.3.4", want: false},
		{name: "leading zero major version", spec: "1", version: "01.2.3", want: false},
		{name: "leading zero minor version", spec: "1.2", version: "1.02.3", want: false},
		{name: "leading zero patch version", spec: "1.2.3", version: "1.2.03", want: false},
		{name: "double zero patch version", spec: "1.2.0", version: "1.2.00", want: false},
		{name: "five digit version", spec: "1", version: "1.2.10000", want: false},
		{name: "prerelease version", spec: "1.2.3", version: "1.2.3-alpha", want: false},
		{name: "v prefix version", spec: "1.2.3", version: "v1.2.3", want: false},
	}

	for _, tc := range cases {
		if got := ToolchainVersionSatisfies(tc.spec, tc.version); got != tc.want {
			t.Errorf("%s: ToolchainVersionSatisfies(%q, %q) = %v, want %v", tc.name, tc.spec, tc.version, got, tc.want)
		}
	}
}

func TestToolchainVersionSatisfiesZeroAllocs(t *testing.T) {
	allocs := testing.AllocsPerRun(100, func() {
		if !ToolchainVersionSatisfies("1.27", "1.27.5") {
			t.Fatal("expected match")
		}
		if ToolchainVersionSatisfies("1.27", "1.26.2") {
			t.Fatal("expected mismatch")
		}
		if ToolchainVersionSatisfies("01.2", "1.2.3") {
			t.Fatal("expected invalid spec rejection")
		}
	})
	if allocs != 0 {
		t.Fatalf("ToolchainVersionSatisfies allocated %.2f allocs/run, want 0", allocs)
	}
}
