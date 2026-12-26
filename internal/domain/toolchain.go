package domain

import (
	"fmt"
	"strings"
	"time"
)

const (
	ToolchainNode   = "node"
	ToolchainPython = "python"
	ToolchainRust   = "rust"
	ToolchainGo     = "go"
	ToolchainUV     = "uv"

	ToolchainComponentClippy  = "clippy"
	ToolchainComponentRustfmt = "rustfmt"
)

func validToolchainName(name string) bool {
	return name == ToolchainNode || name == ToolchainPython || name == ToolchainRust || name == ToolchainGo || name == ToolchainUV
}

// ToolchainProbeCommand is the exact version probe shape shared by system
// capability registration and runtime readback verification.
func ToolchainProbeCommand(toolchain string) ([]string, error) {
	switch toolchain {
	case ToolchainNode:
		return []string{"node", "--version"}, nil
	case ToolchainPython:
		return []string{"python", "--version"}, nil
	case ToolchainRust:
		return []string{"rustc", "--version"}, nil
	case ToolchainGo:
		return []string{"go", "version"}, nil
	case ToolchainUV:
		return []string{"uv", "--version"}, nil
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
	if len(part) == 0 || len(part) > 4 || (len(part) > 1 && part[0] == '0') {
		return false
	}
	for i := 0; i < len(part); i++ {
		if part[i] < '0' || part[i] > '9' {
			return false
		}
	}
	return true
}

func parseToolchainVersion(value string, exact bool) ([3]string, int, bool) {
	var parts [3]string
	rest := value
	count := 0
	for {
		if count == 3 {
			return [3]string{}, 0, false
		}
		dot := strings.IndexByte(rest, '.')
		part := rest
		if dot >= 0 {
			part = rest[:dot]
		}
		if !validToolchainVersionPart(part) {
			return [3]string{}, 0, false
		}
		parts[count] = part
		count++
		if dot < 0 {
			break
		}
		rest = rest[dot+1:]
	}
	if exact && count != 3 {
		return [3]string{}, 0, false
	}
	return parts, count, true
}

func validToolchainVersionSpec(spec string) bool {
	_, _, ok := parseToolchainVersion(spec, false)
	return ok
}

func validExactToolchainVersion(version string) bool {
	_, _, ok := parseToolchainVersion(version, true)
	return ok
}

// ToolchainVersionSatisfies reports whether an exact semantic toolchain
// version satisfies the exact literal numeric prefix accepted by the portable
// setup-action subset. Ranges, expressions and files are deliberately not
// supported.
func ToolchainVersionSatisfies(spec, version string) bool {
	specParts, specCount, ok := parseToolchainVersion(spec, false)
	if !ok {
		return false
	}
	versionParts, _, ok := parseToolchainVersion(version, true)
	if !ok {
		return false
	}
	for i := 0; i < specCount; i++ {
		if specParts[i] != versionParts[i] {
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

func validSingleLineProbeOutput(output string) bool {
	return output != "" && !strings.ContainsAny(output, "\r\n\x00")
}

// ValidGoToolchainTarget is the exact GOOS/GOARCH pair shape printed by
// `go version` as its fourth field.
func ValidGoToolchainTarget(target string) bool {
	parts := strings.Split(target, "/")
	if len(parts) != 2 {
		return false
	}
	for _, part := range parts {
		if part == "" {
			return false
		}
		for _, char := range part {
			if (char < 'a' || char > 'z') && (char < '0' || char > '9') {
				return false
			}
		}
	}
	return true
}

func validToolchainProbeOutput(toolchain, version, output string) bool {
	if !validSingleLineProbeOutput(output) {
		return false
	}
	if toolchain == ToolchainRust {
		prefix := "rustc " + version
		return output == prefix || strings.HasPrefix(output, prefix+" ")
	}
	if toolchain == ToolchainGo {
		fields := strings.Fields(output)
		return len(fields) == 4 && fields[0] == "go" && fields[1] == "version" && fields[2] == "go"+version && ValidGoToolchainTarget(fields[3])
	}
	if toolchain == ToolchainUV {
		return ValidUVProbeOutput(version, output)
	}
	return output == toolchainProbeOutput(toolchain, version)
}

// ValidUVProbeOutput validates the exact `uv --version` first-line shape
// documented by upstream uv: `uv <version> (<target>)` or
// `uv <version> (<short commit> <date> <target>)`.
func ValidUVProbeOutput(version, output string) bool {
	prefix := "uv " + version + " ("
	if !strings.HasPrefix(output, prefix) || !strings.HasSuffix(output, ")") {
		return false
	}
	return validUVProbeMetadata(strings.TrimSuffix(strings.TrimPrefix(output, prefix), ")"))
}

func validUVProbeMetadata(metadata string) bool {
	if validUVTargetTriple(metadata) {
		return true
	}
	fields := strings.Split(metadata, " ")
	if len(fields) != 3 || !validUVCommitHash(fields[0]) || !validUVCommitDate(fields[1]) {
		return false
	}
	return validUVTargetTriple(fields[2])
}

func validUVTargetTriple(target string) bool {
	if target == "" {
		return false
	}
	for _, char := range target {
		if (char < 'a' || char > 'z') && (char < '0' || char > '9') && char != '_' && char != '-' {
			return false
		}
	}
	return true
}

func validUVCommitHash(hash string) bool {
	if len(hash) < 9 || len(hash) > 40 {
		return false
	}
	for _, char := range hash {
		if (char < '0' || char > '9') && (char < 'a' || char > 'f') {
			return false
		}
	}
	return true
}

func validUVCommitDate(date string) bool {
	if len(date) != len("2006-01-02") {
		return false
	}
	_, err := time.Parse("2006-01-02", date)
	return err == nil
}

func validToolchainComponent(component string) bool {
	return component == ToolchainComponentClippy || component == ToolchainComponentRustfmt
}

// ToolchainComponentProbeCommand is the exact probe shape for one supported
// optional Rust component.
func ToolchainComponentProbeCommand(component string) ([]string, error) {
	switch component {
	case ToolchainComponentRustfmt:
		return []string{"rustfmt", "--version"}, nil
	case ToolchainComponentClippy:
		return []string{"cargo", "clippy", "--version"}, nil
	default:
		return nil, fmt.Errorf("unsupported toolchain component %q", component)
	}
}

func validToolchainComponentProbeOutput(component, output string) bool {
	if !validToolchainComponent(component) || !validSingleLineProbeOutput(output) {
		return false
	}
	return strings.HasPrefix(output, component+" ")
}

func validateToolchainComponentNames(kind EntityKind, field, toolchain string, components []string) error {
	if len(components) == 0 {
		return nil
	}
	if toolchain != ToolchainRust {
		return invalid(kind, field, "components are only defined for rust")
	}
	seen := map[string]bool{}
	for index, component := range components {
		if !validToolchainComponent(component) {
			return invalid(kind, fmt.Sprintf("%s[%d]", field, index), "must be clippy or rustfmt")
		}
		if seen[component] {
			return invalid(kind, fmt.Sprintf("%s[%d]", field, index), "must be unique")
		}
		seen[component] = true
	}
	return nil
}

func validateToolchainComponentProbes(kind EntityKind, field, toolchain string, probes []ToolchainComponentProbe) error {
	if len(probes) == 0 {
		return nil
	}
	if toolchain != ToolchainRust {
		return invalid(kind, field, "component probes are only defined for rust")
	}
	seen := map[string]bool{}
	for index, probe := range probes {
		itemField := fmt.Sprintf("%s[%d]", field, index)
		if !validToolchainComponent(probe.Component) {
			return invalid(kind, itemField+".component", "must be clippy or rustfmt")
		}
		if seen[probe.Component] {
			return invalid(kind, itemField+".component", "must be unique")
		}
		seen[probe.Component] = true
		if !validToolchainComponentProbeOutput(probe.Component, probe.ProbeOutput) {
			return invalid(kind, itemField+".probe_output", "must be the exact first-line component probe readback")
		}
	}
	return nil
}

func validPinnedToolchainAction(toolchain, action string) bool {
	if !validToolchainName(toolchain) {
		return false
	}
	prefix := "actions/setup-" + toolchain + "@"
	if toolchain == ToolchainRust {
		prefix = "dtolnay/rust-toolchain@"
	}
	if toolchain == ToolchainUV {
		prefix = "astral-sh/setup-uv@"
	}
	if !strings.HasPrefix(action, prefix) {
		return false
	}
	sha := strings.TrimPrefix(action, prefix)
	return validGitSHA(sha)
}

func validateToolchainCapability(kind EntityKind, field string, capability ToolchainCapability, seen map[string]bool) error {
	if !validToolchainName(capability.Toolchain) {
		return invalid(kind, field+".toolchain", "must be node, python, rust, go or uv")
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
	if err := validateToolchainComponentProbes(kind, field+".component_probes", capability.Toolchain, capability.ComponentProbes); err != nil {
		return err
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
			return invalid(kind, itemField+".toolchain", "must be node, python, rust, go or uv")
		}
		if seen[requirement.Toolchain] {
			return invalid(kind, itemField+".toolchain", "must be unique per job")
		}
		seen[requirement.Toolchain] = true
		if !validToolchainVersionSpec(requirement.VersionSpec) {
			return invalid(kind, itemField+".version_spec", "must be an exact numeric major, major.minor or major.minor.patch version spec")
		}
		if (requirement.Toolchain == ToolchainRust || requirement.Toolchain == ToolchainGo || requirement.Toolchain == ToolchainUV) && !validExactToolchainVersion(requirement.VersionSpec) {
			return invalid(kind, itemField+".version_spec", requirement.Toolchain+" toolchain requirements must be exact major.minor.patch versions")
		}
		if !validPinnedToolchainAction(requirement.Toolchain, requirement.Action) {
			return invalid(kind, itemField+".action", "must be the matching setup action pinned to a full lowercase commit SHA")
		}
		if err := validateToolchainComponentNames(kind, itemField+".components", requirement.Toolchain, requirement.Components); err != nil {
			return err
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
			return fmt.Errorf("%s.toolchain must be unique node, python, rust, go or uv", field)
		}
		seen[binding.Toolchain] = true
		if !validToolchainVersionSpec(binding.VersionSpec) || !ToolchainVersionSatisfies(binding.VersionSpec, binding.Version) {
			return fmt.Errorf("%s.version does not exactly satisfy version_spec", field)
		}
		if (binding.Toolchain == ToolchainRust || binding.Toolchain == ToolchainGo || binding.Toolchain == ToolchainUV) && !validExactToolchainVersion(binding.VersionSpec) {
			return fmt.Errorf("%s.version_spec must be an exact %s major.minor.patch version", field, binding.Toolchain)
		}
		if !validToolchainProbeOutput(binding.Toolchain, binding.Version, binding.ProbeOutput) {
			return fmt.Errorf("%s.probe_output is not the exact version probe readback", field)
		}
		if err := validateToolchainComponentProbes(KindSystem, field+".component_probes", binding.Toolchain, binding.ComponentProbes); err != nil {
			return err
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
			if err := requiredComponentsPresent(requirement.Components, capability.ComponentProbes); err != nil {
				return nil, err
			}
			bindings = append(bindings, ToolchainBinding{
				Toolchain:       requirement.Toolchain,
				VersionSpec:     requirement.VersionSpec,
				Version:         capability.Version,
				ProbeOutput:     capability.ProbeOutput,
				ProbedAt:        capability.ProbedAt.UTC(),
				ComponentProbes: append([]ToolchainComponentProbe(nil), capability.ComponentProbes...),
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

func requiredComponentsPresent(required []string, probes []ToolchainComponentProbe) error {
	present := map[string]bool{}
	for _, probe := range probes {
		present[probe.Component] = true
	}
	for _, component := range required {
		if !present[component] {
			return fmt.Errorf("system misses required rust component %q probe evidence", component)
		}
	}
	return nil
}

func bindingComponentsPresent(required []string, binding ToolchainBinding) error {
	return requiredComponentsPresent(required, binding.ComponentProbes)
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
		if err := bindingComponentsPresent(requirement.Components, binding); err != nil {
			return err
		}
	}
	return ValidateToolchainBindings(bindings)
}
