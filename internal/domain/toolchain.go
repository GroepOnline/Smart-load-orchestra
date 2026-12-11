package domain

import (
	"fmt"
	"strconv"
	"strings"
)

const (
	ToolchainNode   = "node"
	ToolchainPython = "python"
)

func validToolchainName(name string) bool {
	return name == ToolchainNode || name == ToolchainPython
}

// ToolchainProbeCommand is the exact version probe shape shared by system
// capability registration and runtime readback verification.
func ToolchainProbeCommand(toolchain string) ([]string, error) {
	switch toolchain {
	case ToolchainNode:
		return []string{"node", "--version"}, nil
	case ToolchainPython:
		return []string{"python", "--version"}, nil
	default:
		return nil, fmt.Errorf("unsupported toolchain %q", toolchain)
	}
}

// ExactToolchainProbeOutput normalizes only the terminal newline sequence of
// a successful version probe. Any other output remains part of the exact
// readback evidence.
func ExactToolchainProbeOutput(raw []byte) string {
	text := string(raw)
	text = strings.TrimSuffix(text, "\n")
	text = strings.TrimSuffix(text, "\r")
	return text
}

func validToolchainVersionPart(part string) bool {
	if part == "" || len(part) > 4 {
		return false
	}
	for _, char := range part {
		if char < '0' || char > '9' {
			return false
		}
	}
	value, err := strconv.ParseUint(part, 10, 16)
	return err == nil && strconv.FormatUint(value, 10) == part
}

func validToolchainVersionSpec(spec string) bool {
	parts := strings.Split(spec, ".")
	if len(parts) < 1 || len(parts) > 3 {
		return false
	}
	for _, part := range parts {
		if !validToolchainVersionPart(part) {
			return false
		}
	}
	return true
}

func validExactToolchainVersion(version string) bool {
	parts := strings.Split(version, ".")
	if len(parts) != 3 {
		return false
	}
	for _, part := range parts {
		if !validToolchainVersionPart(part) {
			return false
		}
	}
	return true
}

// ToolchainVersionSatisfies reports whether an exact semantic toolchain
// version satisfies the exact literal numeric prefix accepted by the portable
// setup-action subset. Ranges, expressions and files are deliberately not
// supported.
func ToolchainVersionSatisfies(spec, version string) bool {
	if !validToolchainVersionSpec(spec) || !validExactToolchainVersion(version) {
		return false
	}
	specParts := strings.Split(spec, ".")
	versionParts := strings.Split(version, ".")
	for index := range specParts {
		if specParts[index] != versionParts[index] {
			return false
		}
	}
	return true
}

func toolchainProbeOutput(toolchain, version string) string {
	switch toolchain {
	case ToolchainNode:
		return "v" + version
	case ToolchainPython:
		return "Python " + version
	default:
		return ""
	}
}

func validToolchainProbeOutput(toolchain, version, output string) bool {
	return output != "" && output == toolchainProbeOutput(toolchain, version)
}

func validPinnedToolchainAction(toolchain, action string) bool {
	if !validToolchainName(toolchain) {
		return false
	}
	prefix := "actions/setup-" + toolchain + "@"
	if !strings.HasPrefix(action, prefix) {
		return false
	}
	sha := strings.TrimPrefix(action, prefix)
	return validGitSHA(sha)
}

func validateToolchainCapability(kind EntityKind, field string, capability ToolchainCapability, seen map[string]bool) error {
	if !validToolchainName(capability.Toolchain) {
		return invalid(kind, field+".toolchain", "must be node or python")
	}
	if seen[capability.Toolchain] {
		return invalid(kind, field+".toolchain", "must be unique per system")
	}
	seen[capability.Toolchain] = true
	if !validExactToolchainVersion(capability.Version) {
		return invalid(kind, field+".version", "must be an exact numeric major.minor.patch version")
	}
	if !validToolchainProbeOutput(capability.Toolchain, capability.Version, capability.ProbeOutput) {
		return invalid(kind, field+".probe_output", "must be the exact first-line version probe readback for the declared exact version")
	}
	if err := checkUTC(capability.ProbedAt); err != nil {
		return invalid(kind, field+".probed_at", err.Error())
	}
	return nil
}

func validateToolchainCapabilities(kind EntityKind, field string, capabilities []ToolchainCapability) error {
	seen := map[string]bool{}
	for index, capability := range capabilities {
		if err := validateToolchainCapability(kind, fmt.Sprintf("%s[%d]", field, index), capability, seen); err != nil {
			return err
		}
	}
	return nil
}

func validateToolchainRequirements(kind EntityKind, field string, requirements []ImpactToolchainRequirement) error {
	seen := map[string]bool{}
	for index, requirement := range requirements {
		itemField := fmt.Sprintf("%s[%d]", field, index)
		if !validToolchainName(requirement.Toolchain) {
			return invalid(kind, itemField+".toolchain", "must be node or python")
		}
		if seen[requirement.Toolchain] {
			return invalid(kind, itemField+".toolchain", "must be unique per job")
		}
		seen[requirement.Toolchain] = true
		if !validToolchainVersionSpec(requirement.VersionSpec) {
			return invalid(kind, itemField+".version_spec", "must be an exact numeric major, major.minor or major.minor.patch version spec")
		}
		if !validPinnedToolchainAction(requirement.Toolchain, requirement.Action) {
			return invalid(kind, itemField+".action", "must be the matching setup action pinned to a full lowercase commit SHA")
		}
	}
	return nil
}

// ValidateToolchainBindings validates exact system-to-job toolchain bindings
// when they cross the node/runtime service boundary.
func ValidateToolchainBindings(bindings []ToolchainBinding) error {
	seen := map[string]bool{}
	for index, binding := range bindings {
		field := fmt.Sprintf("toolchain_bindings[%d]", index)
		if !validToolchainName(binding.Toolchain) || seen[binding.Toolchain] {
			return fmt.Errorf("%s.toolchain must be unique node or python", field)
		}
		seen[binding.Toolchain] = true
		if !validToolchainVersionSpec(binding.VersionSpec) || !ToolchainVersionSatisfies(binding.VersionSpec, binding.Version) {
			return fmt.Errorf("%s.version does not exactly satisfy version_spec", field)
		}
		if !validToolchainProbeOutput(binding.Toolchain, binding.Version, binding.ProbeOutput) {
			return fmt.Errorf("%s.probe_output is not the exact version probe readback", field)
		}
		if err := checkUTC(binding.ProbedAt); err != nil {
			return fmt.Errorf("%s.probed_at: %v", field, err)
		}
	}
	return nil
}

// BindToolchainCapabilities resolves toolchain requirements against one
// system's declarative probed capabilities. It returns bindings in requirement
// order and fails closed on the first missing or mismatched capability.
func BindToolchainCapabilities(requirements []ImpactToolchainRequirement, capabilities []ToolchainCapability) ([]ToolchainBinding, error) {
	if len(requirements) == 0 {
		return nil, nil
	}
	bindings := make([]ToolchainBinding, 0, len(requirements))
	for _, requirement := range requirements {
		matched := false
		for _, capability := range capabilities {
			if capability.Toolchain != requirement.Toolchain {
				continue
			}
			if !ToolchainVersionSatisfies(requirement.VersionSpec, capability.Version) {
				return nil, fmt.Errorf("system %s toolchain version %q does not satisfy required spec %q", requirement.Toolchain, capability.Version, requirement.VersionSpec)
			}
			bindings = append(bindings, ToolchainBinding{
				Toolchain:   requirement.Toolchain,
				VersionSpec: requirement.VersionSpec,
				Version:     capability.Version,
				ProbeOutput: capability.ProbeOutput,
				ProbedAt:    capability.ProbedAt.UTC(),
			})
			matched = true
			break
		}
		if !matched {
			return nil, fmt.Errorf("system misses required %s toolchain spec %q", requirement.Toolchain, requirement.VersionSpec)
		}
	}
	if err := ValidateToolchainBindings(bindings); err != nil {
		return nil, err
	}
	return bindings, nil
}

// ToolchainBindingsMatchRequirements verifies that the bindings exposed for an
// attempt exactly cover the canonical impact requirements, without extras or
// reordering-sensitive ambiguity.
func ToolchainBindingsMatchRequirements(requirements []ImpactToolchainRequirement, bindings []ToolchainBinding) error {
	if len(requirements) != len(bindings) {
		return fmt.Errorf("toolchain binding count %d does not match requirement count %d", len(bindings), len(requirements))
	}
	byToolchain := make(map[string]ToolchainBinding, len(bindings))
	for _, binding := range bindings {
		if _, exists := byToolchain[binding.Toolchain]; exists {
			return fmt.Errorf("duplicate %s toolchain binding", binding.Toolchain)
		}
		byToolchain[binding.Toolchain] = binding
	}
	for _, requirement := range requirements {
		binding, ok := byToolchain[requirement.Toolchain]
		if !ok {
			return fmt.Errorf("missing %s toolchain binding", requirement.Toolchain)
		}
		if binding.VersionSpec != requirement.VersionSpec || !ToolchainVersionSatisfies(requirement.VersionSpec, binding.Version) {
			return fmt.Errorf("%s toolchain binding does not exactly satisfy required spec %q", requirement.Toolchain, requirement.VersionSpec)
		}
	}
	return ValidateToolchainBindings(bindings)
}
