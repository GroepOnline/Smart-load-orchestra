package workflow

import (
	"fmt"
	"github.com/GroepOnline/Smart-load-orchestra/internal/bridge/policy"
	wfcache "github.com/GroepOnline/Smart-load-orchestra/internal/bridge/workflow/cache"
	wfoutputs "github.com/GroepOnline/Smart-load-orchestra/internal/bridge/workflow/outputs"
	"strconv"
	"strings"

	"go.yaml.in/yaml/v3"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

type portableWorkflowPendingSecondaryCheckout struct {
	repository string
	ref        string
	path       string
	fetchDepth int64
}

type portableWorkflowStepResult struct {
	script               PortableWorkflowRunScript
	checkout             bool
	checkoutFetchDepth   int64
	secondaryCheckout    *portableWorkflowPendingSecondaryCheckout
	toolchain            *domain.ImpactToolchainRequirement
	toolchainVersionFile string
	cacheEntry           *wfcache.PendingEntry
	artifact             *portableWorkflowArtifactStep
	outputInputsByNeed   map[string][]domain.OutputInput
}

func portableWorkflowStep(index int, step *yaml.Node, inheritedEnv map[string]string, allowedNeeds map[string]bool) (portableWorkflowStepResult, error) {
	if step == nil || step.Kind != yaml.MappingNode {
		return portableWorkflowStepResult{}, fmt.Errorf("workflow step %d is not a mapping", index)
	}
	run := yamlMappingValue(step, "run")
	if run != nil {
		script, checkout, outputInputs, err := portableWorkflowRunStep(index, step, run, inheritedEnv, allowedNeeds)
		return portableWorkflowStepResult{script: script, checkout: checkout, outputInputsByNeed: outputInputs}, err
	}
	return portableWorkflowUsesStep(index, step)
}

func portableWorkflowRunStep(index int, step, run *yaml.Node, inheritedEnv map[string]string, allowedNeeds map[string]bool) (PortableWorkflowRunScript, bool, map[string][]domain.OutputInput, error) {
	if yamlMappingValue(step, "uses") != nil {
		return PortableWorkflowRunScript{}, false, nil, fmt.Errorf("workflow step %d mixes run and uses", index)
	}
	if !portableWorkflowStepShape(step) {
		return PortableWorkflowRunScript{}, false, nil, fmt.Errorf("workflow run step %d has unsupported modifiers", index)
	}
	if run.Kind != yaml.ScalarNode || run.Tag != "!!str" || run.Value == "" || strings.ContainsRune(run.Value, '\x00') || portableWorkflowRuntimeReference(run.Value) {
		return PortableWorkflowRunScript{}, false, nil, fmt.Errorf("workflow run step %d is not an exact portable shell script", index)
	}
	runOutputInputs, err := wfoutputs.ExtractRunNeeds(run.Value, allowedNeeds)
	if err != nil {
		return PortableWorkflowRunScript{}, false, nil, fmt.Errorf("workflow run step %d is not an exact portable shell script: %w", index, err)
	}
	explicitBash, err := portableWorkflowStepShell(step, index)
	if err != nil {
		return PortableWorkflowRunScript{}, false, nil, err
	}
	workingDirectory, err := portableWorkflowStepWorkingDirectory(step, index)
	if err != nil {
		return PortableWorkflowRunScript{}, false, nil, err
	}
	stepEnv, envOutputInputs, err := wfoutputs.ParseEnvWithNeeds(yamlMappingValue(step, "env"), fmt.Sprintf("workflow run step %d", index), allowedNeeds, portableWorkflowEnvName)
	if err != nil {
		return PortableWorkflowRunScript{}, false, nil, err
	}
	mergedOutputs := wfoutputs.MergeByNeed(envOutputInputs, runOutputInputs)
	return PortableWorkflowRunScript{Script: run.Value, env: mergePortableWorkflowEnv(inheritedEnv, stepEnv), workingDirectory: workingDirectory, explicitBash: explicitBash}, false, mergedOutputs, nil
}

func portableWorkflowStepShell(step *yaml.Node, index int) (bool, error) {
	shell := yamlMappingValue(step, "shell")
	if shell == nil {
		return false, nil
	}
	if shell.Kind != yaml.ScalarNode || shell.Tag != "!!str" || shell.Value != "bash" {
		return false, fmt.Errorf("workflow run step %d shell is not the portable explicit bash shell", index)
	}
	return true, nil
}

func portableWorkflowStepWorkingDirectory(step *yaml.Node, index int) (string, error) {
	workingDirectory := yamlMappingValue(step, "working-directory")
	if workingDirectory == nil {
		return "", nil
	}
	if workingDirectory.Kind != yaml.ScalarNode || workingDirectory.Tag != "!!str" || !portableWorkflowWorkingDirectoryValue(workingDirectory.Value) {
		return "", fmt.Errorf("workflow run step %d working-directory is not an exact portable checkout-relative path", index)
	}
	return workingDirectory.Value, nil
}

func portableWorkflowWorkingDirectoryValue(value string) bool {
	if value == "" || strings.ContainsAny(value, "\x00\r\n") || strings.Contains(value, "${{") {
		return false
	}
	for segment := range strings.SplitSeq(value, "/") {
		if !portableWorkflowWorkingDirectorySegment(segment) {
			return false
		}
	}
	return true
}

func portableWorkflowWorkingDirectorySegment(segment string) bool {
	if segment == "" || segment == "." || segment == ".." {
		return false
	}
	for _, char := range segment {
		if !portableWorkflowWorkingDirectoryChar(char) {
			return false
		}
	}
	return true
}

func portableWorkflowWorkingDirectoryChar(char rune) bool {
	return (char >= 'A' && char <= 'Z') || (char >= 'a' && char <= 'z') || (char >= '0' && char <= '9') || char == '_' || char == '-' || char == '.'
}

func portableWorkflowUsesStep(index int, step *yaml.Node) (portableWorkflowStepResult, error) {
	uses := yamlMappingValue(step, "uses")
	if uses == nil {
		return portableWorkflowStepResult{}, fmt.Errorf("workflow step %d has neither run nor uses", index)
	}
	if uses.Kind != yaml.ScalarNode || uses.Tag != "!!str" {
		return portableWorkflowStepResult{}, fmt.Errorf("workflow uses step %d is not an exact action reference", index)
	}
	checkout, matched, err := portableWorkflowCheckoutStep(index, step, uses.Value)
	if matched || err != nil {
		if err != nil {
			return portableWorkflowStepResult{}, err
		}
		if checkout.secondary != nil {
			return portableWorkflowStepResult{secondaryCheckout: checkout.secondary}, nil
		}
		return portableWorkflowStepResult{checkout: true, checkoutFetchDepth: checkout.fetchDepth}, nil
	}
	if requirement, versionFile, toolchainCache, toolchainMatched, err := portableWorkflowToolchainStep(index, step, uses.Value); toolchainMatched || err != nil {
		return portableWorkflowStepResult{toolchain: requirement, toolchainVersionFile: versionFile, cacheEntry: toolchainCache}, err
	}
	if cacheEntry, cacheMatched, err := wfcache.ParseActionStep(index, step, uses.Value); cacheMatched || err != nil {
		return portableWorkflowStepResult{cacheEntry: cacheEntry}, err
	}
	if artifact, artifactMatched, err := portableWorkflowArtifactActionStep(index, step, uses.Value); artifactMatched || err != nil {
		return portableWorkflowStepResult{artifact: artifact}, err
	}
	return portableWorkflowStepResult{}, fmt.Errorf("workflow uses step %d is not an exact pinned checkout or allowlisted toolchain setup step", index)
}

type portableWorkflowCheckoutEvidence struct {
	fetchDepth int64
	secondary  *portableWorkflowPendingSecondaryCheckout
}

func portableWorkflowCheckoutStep(index int, step *yaml.Node, uses string) (*portableWorkflowCheckoutEvidence, bool, error) {
	if !strings.HasPrefix(uses, "actions/checkout@") {
		return nil, false, nil
	}
	sha := strings.TrimPrefix(uses, "actions/checkout@")
	if !validSHA1Hex(sha) {
		return nil, true, fmt.Errorf("workflow checkout step %d is not pinned to a full commit SHA", index)
	}
	checkout, validShape := portableWorkflowCheckoutStepShape(step)
	if !validShape {
		return nil, true, fmt.Errorf("workflow checkout step %d has unsupported modifiers or inputs", index)
	}
	return checkout, true, nil
}

func portableWorkflowCheckoutStepShape(step *yaml.Node) (*portableWorkflowCheckoutEvidence, bool) {
	var checkout *portableWorkflowCheckoutEvidence
	for i := 0; i+1 < len(step.Content); i += 2 {
		key := step.Content[i].Value
		switch key {
		case "name", "uses":
		case "with":
			parsed, valid := portableWorkflowCheckoutWith(step.Content[i+1])
			if !valid {
				return nil, false
			}
			checkout = parsed
		default:
			return nil, false
		}
	}
	return checkout, checkout != nil
}

type portableWorkflowCheckoutInputs struct {
	fetchDepth          int64
	credentialsDisabled bool
	repository          string
	ref                 string
	path                string
}

func portableWorkflowCheckoutWith(with *yaml.Node) (*portableWorkflowCheckoutEvidence, bool) {
	if with == nil || with.Kind != yaml.MappingNode || len(with.Content) == 0 {
		return nil, false
	}
	inputs := portableWorkflowCheckoutInputs{fetchDepth: 1}
	for i := 0; i+1 < len(with.Content); i += 2 {
		if !inputs.set(with, with.Content[i], with.Content[i+1]) {
			return nil, false
		}
	}
	if !inputs.credentialsDisabled {
		return nil, false
	}
	return inputs.evidence()
}

func (inputs *portableWorkflowCheckoutInputs) set(with, key, value *yaml.Node) bool {
	switch key.Value {
	case "persist-credentials":
		if value.Kind != yaml.ScalarNode || value.Tag != "!!bool" || value.Value != "false" {
			return false
		}
		inputs.credentialsDisabled = true
	case "fetch-depth":
		depth, valid := portableWorkflowCheckoutFetchDepth(value)
		if !valid {
			return false
		}
		inputs.fetchDepth = depth
	case "repository", "ref", "path":
		scalar := portableWorkflowExactScalarValue(with, key.Value)
		if scalar == "" {
			return false
		}
		inputs.setSecondaryInput(key.Value, scalar)
	default:
		return false
	}
	return true
}

func (inputs *portableWorkflowCheckoutInputs) setSecondaryInput(key, value string) {
	switch key {
	case "repository":
		inputs.repository = value
	case "ref":
		inputs.ref = value
	case "path":
		inputs.path = value
	}
}

func (inputs portableWorkflowCheckoutInputs) evidence() (*portableWorkflowCheckoutEvidence, bool) {
	checkout := &portableWorkflowCheckoutEvidence{fetchDepth: inputs.fetchDepth}
	secondaryInputs := 0
	for _, value := range []string{inputs.repository, inputs.ref, inputs.path} {
		if value != "" {
			secondaryInputs++
		}
	}
	if secondaryInputs == 0 {
		return checkout, true
	}
	if secondaryInputs != 3 {
		return nil, false
	}
	if _, _, err := policy.SplitGitHubRepo(inputs.repository); err != nil {
		return nil, false
	}
	if !validSHA1Hex(inputs.ref) || !domain.ValidSecondaryCheckoutPath(inputs.path) {
		return nil, false
	}
	checkout.secondary = &portableWorkflowPendingSecondaryCheckout{repository: inputs.repository, ref: inputs.ref, path: inputs.path, fetchDepth: inputs.fetchDepth}
	return checkout, true
}

func portableWorkflowCheckoutFetchDepth(value *yaml.Node) (int64, bool) {
	if value.Kind != yaml.ScalarNode || (value.Tag != "!!int" && value.Tag != "!!str") || strings.TrimSpace(value.Value) != value.Value || strings.Contains(value.Value, "${{") {
		return 0, false
	}
	if value.Value == "" {
		return 0, false
	}
	for _, char := range value.Value {
		if char < '0' || char > '9' {
			return 0, false
		}
	}
	depth, err := strconv.ParseInt(value.Value, 10, 64)
	if err != nil {
		return 0, false
	}
	return depth, true
}
