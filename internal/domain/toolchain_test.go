package domain

import (
	"testing"
	"time"
)

func TestToolchainProbeCommandAndExactOutput(t *testing.T) {
	for _, tc := range []struct {
		toolchain string
		want      []string
	}{
		{ToolchainNode, []string{"node", "--version"}},
		{ToolchainPython, []string{"python", "--version"}},
		{ToolchainRust, []string{"rustc", "--version"}},
	} {
		got, err := ToolchainProbeCommand(tc.toolchain)
		if err != nil {
			t.Fatal(err)
		}
		if len(got) != len(tc.want) || got[0] != tc.want[0] || got[1] != tc.want[1] {
			t.Errorf("ToolchainProbeCommand(%q)=%q; want %q", tc.toolchain, got, tc.want)
		}
	}
	if _, err := ToolchainProbeCommand("ruby"); err == nil {
		t.Fatal("unsupported toolchain probe command accepted")
	}
	if got := ExactToolchainProbeOutput([]byte("v22.23.5\r\n")); got != "v22.23.5" {
		t.Errorf("ExactToolchainProbeOutput newline normalization = %q", got)
	}
	if got := ExactToolchainProbeOutput([]byte("v22.23.5\nextra")); got != "v22.23.5\nextra" {
		t.Errorf("ExactToolchainProbeOutput hid nonterminal output: %q", got)
	}
}

func TestToolchainComponentProbeCommand(t *testing.T) {
	for _, tc := range []struct {
		component string
		want      []string
	}{
		{ToolchainComponentRustfmt, []string{"rustfmt", "--version"}},
		{ToolchainComponentClippy, []string{"cargo", "clippy", "--version"}},
	} {
		got, err := ToolchainComponentProbeCommand(tc.component)
		if err != nil {
			t.Fatal(err)
		}
		if len(got) != len(tc.want) {
			t.Fatalf("ToolchainComponentProbeCommand(%q)=%q; want %q", tc.component, got, tc.want)
		}
		for index := range got {
			if got[index] != tc.want[index] {
				t.Fatalf("ToolchainComponentProbeCommand(%q)=%q; want %q", tc.component, got, tc.want)
			}
		}
	}
	if _, err := ToolchainComponentProbeCommand("miri"); err == nil {
		t.Fatal("unsupported toolchain component probe command accepted")
	}
}

func TestBindToolchainCapabilitiesExactAndFailClosed(t *testing.T) {
	requirements := []ImpactToolchainRequirement{{Toolchain: ToolchainNode, VersionSpec: "22", Action: "actions/setup-node@49933ea5288caeca8642d1e84afbd3f7d6820020"}}
	capabilities := []ToolchainCapability{{Toolchain: ToolchainNode, Version: "22.23.2", ProbeOutput: "v22.23.2", ProbedAt: time.Unix(1700000000, 0).UTC()}}
	bindings, err := BindToolchainCapabilities(requirements, capabilities)
	if err != nil {
		t.Fatal(err)
	}
	if len(bindings) != 1 || bindings[0].Version != "22.23.2" || bindings[0].ProbeOutput != "v22.23.2" {
		t.Fatalf("bindings=%+v", bindings)
	}
	capabilities[0].Version = "24.22.3"
	capabilities[0].ProbeOutput = "v24.22.3"
	if _, err := BindToolchainCapabilities(requirements, capabilities); err == nil {
		t.Fatal("mismatched toolchain version accepted")
	}
	if _, err := BindToolchainCapabilities(requirements, nil); err == nil {
		t.Fatal("missing toolchain capability accepted")
	}
}

func TestSystemToolchainCapabilityValidationFailClosed(t *testing.T) {
	system := validSystem()
	probedAt := system.CreatedAt
	system.ToolchainCapabilities = []ToolchainCapability{{Toolchain: ToolchainNode, Version: "22.23.2", ProbeOutput: "v22.23.2", ProbedAt: probedAt}}
	if err := system.Validate(); err != nil {
		t.Fatalf("exact probed system capability rejected: %v", err)
	}
	system.ToolchainCapabilities[0].ProbeOutput = "v22.23.3"
	if err := system.Validate(); err == nil {
		t.Fatal("probe output inconsistent with declared exact version accepted")
	}
	system.ToolchainCapabilities[0].Version = "022.23.2"
	system.ToolchainCapabilities[0].ProbeOutput = "v022.23.2"
	if err := system.Validate(); err == nil {
		t.Fatal("leading-zero exact toolchain version accepted")
	}
}

func TestImpactToolchainRequirementRejectsMismatchedSetupAction(t *testing.T) {
	impact := testJobImpact()
	impact.ToolchainRequirements = []ImpactToolchainRequirement{{Toolchain: ToolchainNode, VersionSpec: "22", Action: "actions/setup-python@a26af69be951a213d495a4c3e4e4022e16d87065"}}
	if err := ValidateJobImpact(impact); err == nil {
		t.Fatal("mismatched setup action accepted as node toolchain evidence")
	}
}

func TestGoToolchainRequirementAndProbeAreExact(t *testing.T) {
	impact := testJobImpact()
	impact.ToolchainRequirements = []ImpactToolchainRequirement{{Toolchain: "go", VersionSpec: "1.23.0", Action: "actions/setup-go@40f1582b2485089dde7abd97c1529aa768e1baff"}}
	if err := ValidateJobImpact(impact); err != nil {
		t.Fatalf("exact pinned go toolchain requirement rejected: %v", err)
	}
	impact.ToolchainRequirements[0].VersionSpec = "1.23"
	if err := ValidateJobImpact(impact); err == nil {
		t.Fatal("partial go toolchain requirement accepted")
	}
	argv, err := ToolchainProbeCommand("go")
	if err != nil {
		t.Fatal(err)
	}
	if len(argv) != 2 || argv[0] != "go" || argv[1] != "version" {
		t.Fatalf("go probe argv=%q", argv)
	}
	system := validSystem()
	system.ToolchainCapabilities = []ToolchainCapability{{Toolchain: "go", Version: "1.23.0", ProbeOutput: "go version go1.23.0 linux/amd64", ProbedAt: system.CreatedAt}}
	if err := system.Validate(); err != nil {
		t.Fatalf("exact go system capability rejected: %v", err)
	}
	for _, output := range []string{"go version go1.23.0 linux", "go version go1.23.0 linux/amd64 extra", "go version go1.23.0 linux//amd64"} {
		system.ToolchainCapabilities[0].ProbeOutput = output
		if err := system.Validate(); err == nil {
			t.Fatalf("malformed go probe target %q accepted", output)
		}
	}
	system.ToolchainCapabilities[0].ProbeOutput = "go version go1.23.1 linux/amd64"
	if err := system.Validate(); err == nil {
		t.Fatal("mismatched go probe readback accepted")
	}
	system.ToolchainCapabilities[0].ProbeOutput = "go version go1.23.0 linux/amd64 extra"
	if err := system.Validate(); err == nil {
		t.Fatal("polluted go probe readback accepted")
	}
}

func TestUVToolchainRequirementAndProbeAreExact(t *testing.T) {
	impact := testJobImpact()
	impact.ToolchainRequirements = []ImpactToolchainRequirement{{Toolchain: ToolchainUV, VersionSpec: "0.13.15", Action: "astral-sh/setup-uv@36300bab3f61b84e19f32b6bd26b7897f3c7e951"}}
	if err := ValidateJobImpact(impact); err != nil {
		t.Fatalf("exact pinned uv toolchain requirement rejected: %v", err)
	}
	for _, version := range []string{"0.13", "latest", ">=0.13.7", "v0.13.15"} {
		impact.ToolchainRequirements[0].VersionSpec = version
		if err := ValidateJobImpact(impact); err == nil {
			t.Fatalf("non-exact uv toolchain requirement %q accepted", version)
		}
	}
	argv, err := ToolchainProbeCommand(ToolchainUV)
	if err != nil {
		t.Fatal(err)
	}
	if len(argv) != 2 || argv[0] != "uv" || argv[1] != "--version" {
		t.Fatalf("uv probe argv=%q", argv)
	}
	system := validSystem()
	system.ToolchainCapabilities = []ToolchainCapability{{Toolchain: ToolchainUV, Version: "0.13.15", ProbeOutput: "uv 0.13.15 (x86_64-unknown-linux-gnu)", ProbedAt: system.CreatedAt}}
	if err := system.Validate(); err != nil {
		t.Fatalf("exact uv system capability rejected: %v", err)
	}
	system.ToolchainCapabilities[0].ProbeOutput = "uv 0.13.15 (012345678 2026-12-12 x86_64-unknown-linux-gnu)"
	if err := system.Validate(); err != nil {
		t.Fatalf("exact uv commit-metadata capability rejected: %v", err)
	}
	for _, output := range []string{
		"uv 0.13.15",
		"uv 0.13.15 ",
		"uv 0.13.15 x86_64-unknown-linux-gnu",
		"uv 0.13.15 (x86_64-unknown-linux-gnu) extra",
		"uv 0.13.15 (012345678 2026-12-12)",
		"uv 0.13.15 (0123456 2026-12-12 x86_64-unknown-linux-gnu)",
		"uv 0.13.15 (not hex 2026-12-12 x86_64-unknown-linux-gnu)",
		"uv 0.13.15 (012345678 12-12-2026 x86_64-unknown-linux-gnu)",
		"uv 0.13.15 (x86_64-unknown-linux-gnu",
	} {
		system.ToolchainCapabilities[0].ProbeOutput = output
		if err := system.Validate(); err == nil {
			t.Fatalf("malformed uv probe output %q accepted", output)
		}
	}
	system.ToolchainCapabilities[0].ProbeOutput = "uv 0.13.16 (x86_64-unknown-linux-gnu)"
	if err := system.Validate(); err == nil {
		t.Fatal("mismatched uv probe readback accepted")
	}
}

func TestRustToolchainComponentsBindExactProbeEvidence(t *testing.T) {
	probedAt := time.Unix(1700000000, 0).UTC()
	requirements := []ImpactToolchainRequirement{{
		Toolchain:   ToolchainRust,
		VersionSpec: "1.98.0",
		Action:      "dtolnay/rust-toolchain@39008827e6b4319a349e9a42dfc90579dd25f1ca",
		Components:  []string{ToolchainComponentClippy, ToolchainComponentRustfmt},
	}}
	capabilities := []ToolchainCapability{{
		Toolchain:   ToolchainRust,
		Version:     "1.98.0",
		ProbeOutput: "rustc 1.98.0 (012345678 2026-01-01)",
		ProbedAt:    probedAt,
		ComponentProbes: []ToolchainComponentProbe{
			{Component: ToolchainComponentClippy, ProbeOutput: "clippy 0.1.98 (0123456789 2026-01-01)"},
			{Component: ToolchainComponentRustfmt, ProbeOutput: "rustfmt 1.8.0-stable (0123456789 2026-01-01)"},
		},
	}}
	bindings, err := BindToolchainCapabilities(requirements, capabilities)
	if err != nil {
		t.Fatalf("exact rust capability rejected: %v", err)
	}
	if len(bindings) != 1 || len(bindings[0].ComponentProbes) != 2 {
		t.Fatalf("bindings=%+v", bindings)
	}
	if err := ToolchainBindingsMatchRequirements(requirements, bindings); err != nil {
		t.Fatalf("exact rust bindings do not match requirements: %v", err)
	}
	capabilities[0].ComponentProbes = capabilities[0].ComponentProbes[:1]
	if _, err := BindToolchainCapabilities(requirements, capabilities); err == nil {
		t.Fatal("missing required rustfmt component probe accepted")
	}
}

func TestRustToolchainRequirementRejectsPartialVersion(t *testing.T) {
	impact := testJobImpact()
	impact.ToolchainRequirements = []ImpactToolchainRequirement{{Toolchain: ToolchainRust, VersionSpec: "1.98", Action: "dtolnay/rust-toolchain@39008827e6b4319a349e9a42dfc90579dd25f1ca"}}
	if err := ValidateJobImpact(impact); err == nil {
		t.Fatal("partial rust toolchain version accepted")
	}
}

func TestRustToolchainValidationFailClosed(t *testing.T) {
	impact := testJobImpact()
	impact.ToolchainRequirements = []ImpactToolchainRequirement{{Toolchain: ToolchainRust, VersionSpec: "1.98.0", Action: "actions/setup-rust@39008827e6b4319a349e9a42dfc90579dd25f1ca"}}
	if err := ValidateJobImpact(impact); err == nil {
		t.Fatal("non-dtolnay rust setup action accepted")
	}
	impact.ToolchainRequirements[0].Action = "dtolnay/rust-toolchain@39008827e6b4319a349e9a42dfc90579dd25f1ca"
	impact.ToolchainRequirements[0].Components = []string{"miri"}
	if err := ValidateJobImpact(impact); err == nil {
		t.Fatal("unknown rust component accepted")
	}
	impact.ToolchainRequirements[0].Components = []string{ToolchainComponentRustfmt, ToolchainComponentRustfmt}
	if err := ValidateJobImpact(impact); err == nil {
		t.Fatal("duplicate rust component accepted")
	}
	impact.ToolchainRequirements[0].Toolchain = ToolchainNode
	impact.ToolchainRequirements[0].Action = "actions/setup-node@49933ea5288caeca8642d1e84afbd3f7d6820020"
	impact.ToolchainRequirements[0].Components = []string{ToolchainComponentRustfmt}
	if err := ValidateJobImpact(impact); err == nil {
		t.Fatal("component evidence accepted for non-rust toolchain")
	}
}

func TestToolchainVersionSatisfiesEdgeCases(t *testing.T) {
	cases := []struct {
		name    string
		spec    string
		version string
		want    bool
	}{
		{name: "major match", spec: "22", version: "22.14.0", want: true},
		{name: "major minor match", spec: "1.27", version: "1.27.5", want: true},
		{name: "exact match", spec: "1.85.0", version: "1.85.0", want: true},
		{name: "zero exact", spec: "0.0.0", version: "0.0.0", want: true},
		{name: "four digit parts", spec: "9999.9999.9999", version: "9999.9999.9999", want: true},
		{name: "prefix digit boundary", spec: "2", version: "22.0.0", want: false},
		{name: "minor mismatch", spec: "1.27", version: "1.26.2", want: false},
		{name: "patch mismatch", spec: "1.85.0", version: "1.85.1", want: false},
		{name: "empty spec", spec: "", version: "1.2.3", want: false},
		{name: "leading dot spec", spec: ".1", version: "1.2.3", want: false},
		{name: "trailing dot spec", spec: "1.2.", version: "1.2.3", want: false},
		{name: "trailing dot 3-part spec", spec: "1.2.3.", version: "1.2.3", want: false},
		{name: "empty middle part spec", spec: "1..3", version: "1.2.3", want: false},
		{name: "four part spec", spec: "1.2.3.4", version: "1.2.3", want: false},
		{name: "leading zero spec", spec: "01.2", version: "1.2.3", want: false},
		{name: "double zero spec", spec: "00", version: "0.0.0", want: false},
		{name: "five digit spec", spec: "10000", version: "10000.0.0", want: false},
		{name: "v prefix spec", spec: "v1.2.3", version: "1.2.3", want: false},
		{name: "non-exact 2-part version", spec: "1.2", version: "1.2", want: false},
		{name: "four part version", spec: "1.2.3", version: "1.2.3.4", want: false},
		{name: "leading zero version", spec: "1.2.3", version: "1.02.3", want: false},
		{name: "five digit version", spec: "1", version: "1.2.10000", want: false},
		{name: "non-ascii digit", spec: "1.٢", version: "1.2.3", want: false},
	}

	for _, tc := range cases {
		if got := ToolchainVersionSatisfies(tc.spec, tc.version); got != tc.want {
			t.Errorf("%s: ToolchainVersionSatisfies(%q, %q) = %v, want %v", tc.name, tc.spec, tc.version, got, tc.want)
		}
	}

	allocs := testing.AllocsPerRun(100, func() {
		if !ToolchainVersionSatisfies("1.27", "1.27.5") {
			t.Fatal("expected match")
		}
		if ToolchainVersionSatisfies("1.27", "1.26.2") {
			t.Fatal("expected mismatch")
		}
	})
	if allocs != 0 {
		t.Fatalf("ToolchainVersionSatisfies allocated %.2f allocs/run, want 0", allocs)
	}
}
