package workflow

import (
	"fmt"
	"slices"
	"strconv"
	"strings"

	"go.yaml.in/yaml/v3"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func portableWorkflowToolchainStep(index int, step *yaml.Node, uses string) (*domain.ImpactToolchainRequirement, string, bool, error) {
	if strings.HasPrefix(uses, "dtolnay/rust-toolchain@") {
		requirement, matched, err := portableWorkflowRustToolchainStep(index, step, uses)
		return requirement, "", matched, err
	}
	if strings.HasPrefix(uses, "actions/setup-go@") {
		return portableWorkflowGoToolchainStep(index, step, uses)
	}
	if strings.HasPrefix(uses, "astral-sh/setup-uv@") {
		return portableWorkflowUVToolchainStep(index, step, uses)
	}
	toolchain := ""
	inputName := ""
	for _, candidate := range []struct {
		name  string
		input string
	}{
		{name: domain.ToolchainNode, input: "node-version"},
		{name: domain.ToolchainPython, input: "python-version"},
	} {
		if strings.HasPrefix(uses, "actions/setup-"+candidate.name+"@") {
			toolchain = candidate.name
			inputName = candidate.input
			break
		}
	}
	if toolchain == "" {
		return nil, "", false, nil
	}
	sha := strings.TrimPrefix(uses, "actions/setup-"+toolchain+"@")
	if !validSHA1Hex(sha) {
		return nil, "", true, fmt.Errorf("workflow toolchain setup step %d is not pinned to a full commit SHA", index)
	}
	with, validShape := portableWorkflowToolchainStepShape(step, inputName)
	if !validShape {
		return nil, "", true, fmt.Errorf("workflow toolchain setup step %d has unsupported modifiers or inputs", index)
	}
	version := portableWorkflowToolchainVersion(with, inputName)
	if version == "" {
		return nil, "", true, fmt.Errorf("workflow toolchain setup step %d does not declare an exact numeric %s", index, inputName)
	}
	return &domain.ImpactToolchainRequirement{Toolchain: toolchain, VersionSpec: version, Action: uses}, "", true, nil
}

func portableWorkflowUVToolchainStep(index int, step *yaml.Node, uses string) (*domain.ImpactToolchainRequirement, string, bool, error) {
	sha := strings.TrimPrefix(uses, "astral-sh/setup-uv@")
	if !validSHA1Hex(sha) {
		return nil, "", true, fmt.Errorf("workflow uv toolchain step %d is not pinned to a full commit SHA", index)
	}
	with, validShape := portableWorkflowUVToolchainStepShape(step)
	if !validShape {
		return nil, "", true, fmt.Errorf("workflow uv toolchain step %d has unsupported modifiers or inputs", index)
	}
	version := portableWorkflowExactScalarValue(with, "version")
	if !validExactPortableVersion(version) {
		return nil, "", true, fmt.Errorf("workflow uv toolchain step %d does not declare an exact numeric major.minor.patch version", index)
	}
	return &domain.ImpactToolchainRequirement{Toolchain: domain.ToolchainUV, VersionSpec: version, Action: uses}, "", true, nil
}

func portableWorkflowUVToolchainStepShape(step *yaml.Node) (*yaml.Node, bool) {
	var with *yaml.Node
	for i := 0; i+1 < len(step.Content); i += 2 {
		key := step.Content[i].Value
		switch key {
		case "name", "uses":
		case "with":
			with = step.Content[i+1]
		default:
			return nil, false
		}
	}
	if with == nil || with.Kind != yaml.MappingNode || len(with.Content) != 4 {
		return nil, false
	}
	return with, portableWorkflowUVToolchainInputsExact(with)
}

func portableWorkflowUVToolchainInputsExact(with *yaml.Node) bool {
	versionInputs := 0
	cacheDisabled := false
	for i := 0; i+1 < len(with.Content); i += 2 {
		key := with.Content[i]
		value := with.Content[i+1]
		if key.Kind != yaml.ScalarNode || key.Tag != "!!str" {
			return false
		}
		switch key.Value {
		case "version":
			versionInputs++
		case "enable-cache":
			if value.Kind != yaml.ScalarNode || value.Tag != "!!bool" || value.Value != "false" {
				return false
			}
			cacheDisabled = true
		default:
			return false
		}
	}
	return versionInputs == 1 && cacheDisabled
}

func portableWorkflowGoToolchainStep(index int, step *yaml.Node, uses string) (*domain.ImpactToolchainRequirement, string, bool, error) {
	sha := strings.TrimPrefix(uses, "actions/setup-go@")
	if !validSHA1Hex(sha) {
		return nil, "", true, fmt.Errorf("workflow go toolchain step %d is not pinned to a full commit SHA", index)
	}
	with, validShape := portableWorkflowGoToolchainStepShape(step)
	if !validShape {
		return nil, "", true, fmt.Errorf("workflow go toolchain step %d has unsupported modifiers or inputs", index)
	}
	version := portableWorkflowToolchainVersion(with, "go-version")
	versionFile := portableWorkflowExactScalarValue(with, "go-version-file")
	if (version == "") == (versionFile == "") {
		return nil, "", true, fmt.Errorf("workflow go toolchain step %d must declare exactly one exact go-version or go-version-file input", index)
	}
	requirement := &domain.ImpactToolchainRequirement{Toolchain: domain.ToolchainGo, Action: uses}
	if version != "" {
		if !validExactPortableVersion(version) {
			return nil, "", true, fmt.Errorf("workflow go toolchain step %d does not declare an exact numeric major.minor.patch go-version", index)
		}
		requirement.VersionSpec = version
		return requirement, "", true, nil
	}
	if versionFile != "go.mod" {
		return nil, "", true, fmt.Errorf("workflow go toolchain step %d go-version-file is not the supported exact root go.mod path", index)
	}
	return requirement, versionFile, true, nil
}

func portableWorkflowExactScalarValue(with *yaml.Node, inputName string) string {
	value := yamlMappingValue(with, inputName)
	if value == nil || value.Kind != yaml.ScalarNode || value.Tag != "!!str" || strings.Contains(value.Value, "${{") || strings.TrimSpace(value.Value) != value.Value {
		return ""
	}
	return value.Value
}

func portableWorkflowGoToolchainStepShape(step *yaml.Node) (*yaml.Node, bool) {
	var with *yaml.Node
	for i := 0; i+1 < len(step.Content); i += 2 {
		key := step.Content[i].Value
		switch key {
		case "name", "uses":
		case "with":
			with = step.Content[i+1]
		default:
			return nil, false
		}
	}
	if with == nil || with.Kind != yaml.MappingNode || len(with.Content) != 4 {
		return nil, false
	}
	return with, portableWorkflowGoToolchainInputsExact(with)
}

func portableWorkflowGoToolchainInputsExact(with *yaml.Node) bool {
	versionInputs := 0
	cacheDisabled := false
	for i := 0; i+1 < len(with.Content); i += 2 {
		key := with.Content[i]
		value := with.Content[i+1]
		if key.Kind != yaml.ScalarNode || key.Tag != "!!str" {
			return false
		}
		switch key.Value {
		case "go-version", "go-version-file":
			versionInputs++
		case "cache":
			if value.Kind != yaml.ScalarNode || value.Tag != "!!bool" || value.Value != "false" {
				return false
			}
			cacheDisabled = true
		default:
			return false
		}
	}
	return versionInputs == 1 && cacheDisabled
}

func portableWorkflowRustToolchainStep(index int, step *yaml.Node, uses string) (*domain.ImpactToolchainRequirement, bool, error) {
	sha := strings.TrimPrefix(uses, "dtolnay/rust-toolchain@")
	if !validSHA1Hex(sha) {
		return nil, true, fmt.Errorf("workflow rust toolchain step %d is not pinned to a full commit SHA", index)
	}
	with, validShape := portableWorkflowRustToolchainStepShape(step)
	if !validShape {
		return nil, true, fmt.Errorf("workflow rust toolchain step %d has unsupported modifiers or inputs", index)
	}
	version := portableWorkflowToolchainVersion(with, "toolchain")
	if version == "" || len(strings.Split(version, ".")) != 3 {
		return nil, true, fmt.Errorf("workflow rust toolchain step %d does not declare an exact numeric major.minor.patch toolchain", index)
	}
	components, validComponents := portableWorkflowRustComponents(yamlMappingValue(with, "components"))
	if !validComponents {
		return nil, true, fmt.Errorf("workflow rust toolchain step %d declares unsupported components", index)
	}
	return &domain.ImpactToolchainRequirement{Toolchain: domain.ToolchainRust, VersionSpec: version, Action: uses, Components: components}, true, nil
}

func portableWorkflowRustToolchainStepShape(step *yaml.Node) (*yaml.Node, bool) {
	var with *yaml.Node
	for i := 0; i+1 < len(step.Content); i += 2 {
		key := step.Content[i].Value
		switch key {
		case "name", "uses":
		case "with":
			with = step.Content[i+1]
		default:
			return nil, false
		}
	}
	if with == nil || with.Kind != yaml.MappingNode || (len(with.Content) != 2 && len(with.Content) != 4) {
		return nil, false
	}
	hasToolchain := false
	for i := 0; i+1 < len(with.Content); i += 2 {
		key := with.Content[i]
		if key.Kind != yaml.ScalarNode || key.Tag != "!!str" {
			return nil, false
		}
		switch key.Value {
		case "toolchain":
			hasToolchain = true
		case "components":
		default:
			return nil, false
		}
	}
	return with, hasToolchain
}

func portableWorkflowRustComponents(value *yaml.Node) ([]string, bool) {
	if value == nil {
		return nil, true
	}
	if value.Kind != yaml.ScalarNode || value.Tag != "!!str" || strings.Contains(value.Value, "${{") || strings.TrimSpace(value.Value) != value.Value {
		return nil, false
	}
	seen := map[string]bool{}
	components := []string{}
	for _, raw := range strings.Split(value.Value, ",") {
		component := strings.TrimSpace(raw)
		if component == "" {
			return nil, false
		}
		if component != domain.ToolchainComponentClippy && component != domain.ToolchainComponentRustfmt {
			return nil, false
		}
		if seen[component] {
			return nil, false
		}
		seen[component] = true
		components = append(components, component)
	}
	slices.Sort(components)
	return components, true
}

func portableWorkflowToolchainStepShape(step *yaml.Node, inputName string) (*yaml.Node, bool) {
	var with *yaml.Node
	for i := 0; i+1 < len(step.Content); i += 2 {
		key := step.Content[i].Value
		switch key {
		case "name", "uses":
		case "with":
			with = step.Content[i+1]
		default:
			return nil, false
		}
	}
	if with == nil || with.Kind != yaml.MappingNode || len(with.Content) != 2 {
		return nil, false
	}
	for i := 0; i+1 < len(with.Content); i += 2 {
		key := with.Content[i]
		if key.Kind != yaml.ScalarNode || key.Tag != "!!str" || key.Value != inputName {
			return nil, false
		}
	}
	return with, true
}

func portableWorkflowToolchainVersion(with *yaml.Node, inputName string) string {
	value := yamlMappingValue(with, inputName)
	if value == nil || value.Kind != yaml.ScalarNode || strings.Contains(value.Value, "${{") || strings.TrimSpace(value.Value) != value.Value {
		return ""
	}
	if value.Tag != "!!str" && value.Tag != "!!int" && value.Tag != "!!float" {
		return ""
	}
	if !portableWorkflowToolchainVersionSpec(value.Value) {
		return ""
	}
	return value.Value
}

func portableWorkflowToolchainVersionSpec(value string) bool {
	parts := strings.Split(value, ".")
	if len(parts) < 1 || len(parts) > 3 {
		return false
	}
	for _, part := range parts {
		if part == "" || len(part) > 4 {
			return false
		}
		for _, char := range part {
			if char < '0' || char > '9' {
				return false
			}
		}
		numeric, err := strconv.ParseUint(part, 10, 16)
		if err != nil || strconv.FormatUint(numeric, 10) != part {
			return false
		}
	}
	return true
}
