package main

import (
	"fmt"
	"strconv"
	"strings"

	"go.yaml.in/yaml/v3"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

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
	if _, _, err := splitGitHubRepo(inputs.repository); err != nil {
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
