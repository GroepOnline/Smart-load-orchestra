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
