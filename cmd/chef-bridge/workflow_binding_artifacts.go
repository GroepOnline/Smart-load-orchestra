package main

import (
	"fmt"
	"strings"

	"go.yaml.in/yaml/v3"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

type portableWorkflowArtifactStep struct {
	uploadPaths    []string
	downloadInputs []domain.ArtifactInput
}

func portableWorkflowArtifactActionStep(index int, step *yaml.Node, uses string) (*portableWorkflowArtifactStep, bool, error) {
	switch {
	case strings.HasPrefix(uses, "actions/upload-artifact@"):
		return portableWorkflowUploadArtifactStep(index, step, strings.TrimPrefix(uses, "actions/upload-artifact@"))
	case strings.HasPrefix(uses, "actions/download-artifact@"):
		return portableWorkflowDownloadArtifactStep(index, step, strings.TrimPrefix(uses, "actions/download-artifact@"))
	default:
		return nil, false, nil
	}
}

func portableWorkflowUploadArtifactStep(index int, step *yaml.Node, sha string) (*portableWorkflowArtifactStep, bool, error) {
	if !validSHA1Hex(sha) {
		return nil, true, fmt.Errorf("workflow upload-artifact step %d is not pinned to a full commit SHA", index)
	}
	withNode, ok := portableWorkflowArtifactStepWith(step)
	if !ok || withNode == nil {
		return nil, true, fmt.Errorf("workflow upload-artifact step %d has unsupported modifiers or missing with inputs", index)
	}
	paths, err := parsePortableUploadArtifactWith(index, withNode)
	if err != nil {
		return nil, true, err
	}
	if len(paths) == 0 {
		return nil, true, fmt.Errorf("workflow upload-artifact step %d requires path", index)
	}
	return &portableWorkflowArtifactStep{uploadPaths: paths}, true, nil
}

func parsePortableUploadArtifactWith(index int, withNode *yaml.Node) ([]string, error) {
	var paths []string
	for i := 0; i+1 < len(withNode.Content); i += 2 {
		key := withNode.Content[i].Value
		val := withNode.Content[i+1]
		switch key {
		case "name":
			if !exactPortableArtifactScalar(val) {
				return nil, fmt.Errorf("workflow upload-artifact step %d name must be an exact scalar", index)
			}
		case "path":
			parsed, err := parsePortableUploadArtifactPaths(val)
			if err != nil {
				return nil, fmt.Errorf("workflow upload-artifact step %d path: %w", index, err)
			}
			paths = parsed
		case "if-no-files-found":
			if !exactPortableArtifactScalar(val) || (val.Value != "warn" && val.Value != "ignore" && val.Value != "error") {
				return nil, fmt.Errorf("workflow upload-artifact step %d if-no-files-found is unsupported", index)
			}
		case "retention-days", "overwrite":
			if val.Kind != yaml.ScalarNode || strings.Contains(val.Value, "${{") {
				return nil, fmt.Errorf("workflow upload-artifact step %d %s must be an exact scalar", index, key)
			}
		default:
			return nil, fmt.Errorf("workflow upload-artifact step %d has unsupported input %q", index, key)
		}
	}
	return paths, nil
}

func portableWorkflowDownloadArtifactStep(index int, step *yaml.Node, sha string) (*portableWorkflowArtifactStep, bool, error) {
	if !validSHA1Hex(sha) {
		return nil, true, fmt.Errorf("workflow download-artifact step %d is not pinned to a full commit SHA", index)
	}
	withNode, ok := portableWorkflowArtifactStepWith(step)
	if !ok {
		return nil, true, fmt.Errorf("workflow download-artifact step %d has unsupported modifiers", index)
	}
	var dest, pattern string
	if withNode != nil {
		for i := 0; i+1 < len(withNode.Content); i += 2 {
			key := withNode.Content[i].Value
			val := withNode.Content[i+1]
			switch key {
			case "name":
				if !exactPortableArtifactScalar(val) {
					return nil, true, fmt.Errorf("workflow download-artifact step %d name must be an exact scalar", index)
				}
			case "path":
				if !exactPortableArtifactScalar(val) {
					return nil, true, fmt.Errorf("workflow download-artifact step %d path must be an exact scalar", index)
				}
				if err := domain.ValidateArtifactDestPath(val.Value); err != nil {
					return nil, true, fmt.Errorf("workflow download-artifact step %d path: %w", index, err)
				}
				dest = val.Value
			case "pattern":
				if !exactPortableArtifactScalar(val) {
					return nil, true, fmt.Errorf("workflow download-artifact step %d pattern must be an exact scalar", index)
				}
				if err := domain.ValidateArtifactPathPattern(val.Value); err != nil {
					return nil, true, fmt.Errorf("workflow download-artifact step %d pattern: %w", index, err)
				}
				pattern = val.Value
			default:
				// External/cross-run inputs such as run-id, repository, and github-token fail closed here.
				return nil, true, fmt.Errorf("workflow download-artifact step %d has unsupported or external input %q", index, key)
			}
		}
	}
	if pattern == "" {
		pattern = "**"
	}
	return &portableWorkflowArtifactStep{
		downloadInputs: []domain.ArtifactInput{{
			Path:     pattern,
			Dest:     dest,
			Required: true,
		}},
	}, true, nil
}

func portableWorkflowArtifactStepWith(step *yaml.Node) (*yaml.Node, bool) {
	var withNode *yaml.Node
	for i := 0; i+1 < len(step.Content); i += 2 {
		switch step.Content[i].Value {
		case "name", "uses", "id":
		case "with":
			if step.Content[i+1] == nil || step.Content[i+1].Kind != yaml.MappingNode {
				return nil, false
			}
			withNode = step.Content[i+1]
		default:
			return nil, false
		}
	}
	return withNode, true
}

func exactPortableArtifactScalar(node *yaml.Node) bool {
	if node == nil || node.Kind != yaml.ScalarNode || node.Tag != "!!str" {
		return false
	}
	return node.Value != "" && !strings.Contains(node.Value, "${{") && !strings.ContainsRune(node.Value, '\x00')
}

func parsePortableUploadArtifactPaths(node *yaml.Node) ([]string, error) {
	if !exactPortableArtifactScalar(node) {
		return nil, fmt.Errorf("must be an exact non-empty string")
	}
	var out []string
	for _, rawLine := range strings.Split(node.Value, "\n") {
		line := strings.TrimSpace(rawLine)
		if line == "" {
			continue
		}
		if strings.HasPrefix(line, "!") {
			return nil, fmt.Errorf("negated path %q is not supported", line)
		}
		if err := domain.ValidateArtifactPathPattern(line); err != nil {
			return nil, err
		}
		out = append(out, line)
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("must declare at least one artifact path")
	}
	return out, nil
}

func (d *portableWorkflowDerivation) addArtifactStep(step *portableWorkflowArtifactStep, index int) error {
	if !d.checkoutSeen {
		return fmt.Errorf("workflow artifact step %d precedes pinned checkout materialization", index)
	}
	d.mappedArtifactSteps++
	for _, p := range step.uploadPaths {
		if !d.artifactPathSeen[p] {
			d.artifactPathSeen[p] = true
			d.artifactPaths = append(d.artifactPaths, p)
		}
	}
	d.artifactInputs = append(d.artifactInputs, step.downloadInputs...)
	return nil
}
