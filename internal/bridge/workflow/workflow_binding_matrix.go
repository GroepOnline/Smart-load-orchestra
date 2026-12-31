package workflow

import (
	"errors"
	"fmt"
	"strconv"
	"strings"

	"go.yaml.in/yaml/v3"
)

// PortableWorkflowMatrix holds parsed GitHub Actions strategy.matrix fields
// validated for portable job batch expansion.
type PortableWorkflowMatrix struct {
	Dimensions map[string][]string
	Include    []map[string]string
	Exclude    []map[string]string
}

// PortableWorkflowStrategy holds parsed GitHub Actions job.strategy settings.
type PortableWorkflowStrategy struct {
	Matrix      *PortableWorkflowMatrix
	FailFast    *bool
	MaxParallel *int64
}

func parsePortableWorkflowJobStrategyAndNeeds(root *yaml.Node, jobID string) (*PortableWorkflowStrategy, []string, error) {
	jobs := yamlMappingValue(root, "jobs")
	job := yamlMappingValue(jobs, jobID)
	if job == nil || job.Kind != yaml.MappingNode {
		return nil, nil, nil
	}
	needs, err := parsePortableWorkflowJobNeeds(yamlMappingValue(job, "needs"), jobs, jobID)
	if err != nil {
		return nil, nil, err
	}
	strategy, err := parsePortableWorkflowJobStrategy(yamlMappingValue(job, "strategy"), jobID)
	if err != nil {
		return nil, nil, err
	}
	return strategy, needs, nil
}

func parsePortableWorkflowJobNeeds(node, jobs *yaml.Node, jobID string) ([]string, error) {
	if node == nil {
		return nil, nil
	}
	raw, err := parsePortableWorkflowJobNeedsRaw(node, jobID)
	if err != nil {
		return nil, err
	}
	seen := make(map[string]struct{}, len(raw))
	out := make([]string, 0, len(raw))
	for _, dep := range raw {
		if dep == jobID {
			return nil, fmt.Errorf("workflow job %q cannot depend on itself in needs", jobID)
		}
		if _, dup := seen[dep]; dup {
			return nil, fmt.Errorf("workflow job %q declares duplicate needs entry %q", jobID, dep)
		}
		if jobs != nil && yamlMappingValue(jobs, dep) == nil {
			return nil, fmt.Errorf("workflow job %q needs references unknown workflow job %q", jobID, dep)
		}
		seen[dep] = struct{}{}
		out = append(out, dep)
	}
	return out, nil
}

func parsePortableWorkflowJobNeedsRaw(node *yaml.Node, jobID string) ([]string, error) {
	switch node.Kind {
	case yaml.ScalarNode:
		if node.Tag != "!!str" || strings.TrimSpace(node.Value) == "" {
			return nil, fmt.Errorf("workflow job %q needs must be a non-empty job id string", jobID)
		}
		return []string{node.Value}, nil
	case yaml.SequenceNode:
		if len(node.Content) == 0 {
			return nil, fmt.Errorf("workflow job %q needs sequence must not be empty", jobID)
		}
		raw := make([]string, 0, len(node.Content))
		for _, item := range node.Content {
			if item.Kind != yaml.ScalarNode || item.Tag != "!!str" || strings.TrimSpace(item.Value) == "" {
				return nil, fmt.Errorf("workflow job %q needs entries must be non-empty strings", jobID)
			}
			raw = append(raw, item.Value)
		}
		return raw, nil
	default:
		return nil, fmt.Errorf("workflow job %q needs must be a string or sequence of strings", jobID)
	}
}

func parsePortableWorkflowJobStrategy(node *yaml.Node, jobID string) (*PortableWorkflowStrategy, error) {
	if node == nil {
		return nil, nil
	}
	if node.Kind != yaml.MappingNode {
		return nil, fmt.Errorf("workflow job %q strategy must be a YAML mapping", jobID)
	}
	out := &PortableWorkflowStrategy{}
	for i := 0; i+1 < len(node.Content); i += 2 {
		key := node.Content[i].Value
		val := node.Content[i+1]
		switch key {
		case "fail-fast":
			b, err := parsePortableStrategyBool(val, jobID, "fail-fast")
			if err != nil {
				return nil, err
			}
			out.FailFast = &b
		case "max-parallel":
			n, err := parsePortableStrategyMaxParallel(val, jobID)
			if err != nil {
				return nil, err
			}
			out.MaxParallel = &n
		case "matrix":
			m, err := parsePortableWorkflowMatrix(val, jobID)
			if err != nil {
				return nil, err
			}
			out.Matrix = m
		default:
			return nil, fmt.Errorf("workflow job %q strategy key %q is unsupported for portable command binding", jobID, key)
		}
	}
	return out, nil
}

func parsePortableStrategyBool(node *yaml.Node, jobID, field string) (bool, error) {
	if node.Kind != yaml.ScalarNode || node.Tag != "!!bool" {
		return false, fmt.Errorf("workflow job %q strategy.%s must be a boolean", jobID, field)
	}
	b, err := strconv.ParseBool(node.Value)
	if err != nil {
		return false, fmt.Errorf("workflow job %q strategy.%s is not a valid boolean", jobID, field)
	}
	return b, nil
}

func parsePortableStrategyMaxParallel(node *yaml.Node, jobID string) (int64, error) {
	if node.Kind != yaml.ScalarNode || node.Tag != "!!int" {
		return 0, fmt.Errorf("workflow job %q strategy.max-parallel must be a positive integer", jobID)
	}
	n, err := strconv.ParseInt(node.Value, 10, 64)
	if err != nil || n <= 0 {
		return 0, fmt.Errorf("workflow job %q strategy.max-parallel must be a positive integer", jobID)
	}
	return n, nil
}

func parsePortableWorkflowMatrix(node *yaml.Node, jobID string) (*PortableWorkflowMatrix, error) {
	if node.Kind != yaml.MappingNode || len(node.Content) == 0 {
		return nil, fmt.Errorf("workflow job %q strategy.matrix must be a non-empty mapping", jobID)
	}
	out := &PortableWorkflowMatrix{
		Dimensions: make(map[string][]string),
	}
	for i := 0; i+1 < len(node.Content); i += 2 {
		key := node.Content[i].Value
		val := node.Content[i+1]
		switch key {
		case "include":
			entries, err := parsePortableMatrixMapList(val, jobID, "include")
			if err != nil {
				return nil, err
			}
			out.Include = entries
		case "exclude":
			entries, err := parsePortableMatrixMapList(val, jobID, "exclude")
			if err != nil {
				return nil, err
			}
			out.Exclude = entries
		default:
			vals, err := parsePortableMatrixDimensionValues(val, jobID, key)
			if err != nil {
				return nil, err
			}
			out.Dimensions[key] = vals
		}
	}
	if len(out.Dimensions) == 0 && len(out.Include) == 0 {
		return nil, fmt.Errorf("workflow job %q strategy.matrix requires dimensions or include entries", jobID)
	}
	return out, nil
}

func parsePortableMatrixDimensionValues(node *yaml.Node, jobID, dim string) ([]string, error) {
	if node.Kind != yaml.SequenceNode || len(node.Content) == 0 {
		return nil, fmt.Errorf("workflow job %q strategy.matrix.%s must be a non-empty sequence", jobID, dim)
	}
	out := make([]string, 0, len(node.Content))
	for _, item := range node.Content {
		val, err := parsePortableMatrixScalar(item)
		if err != nil {
			return nil, fmt.Errorf("workflow job %q strategy.matrix.%s: %w", jobID, dim, err)
		}
		out = append(out, val)
	}
	return out, nil
}

func parsePortableMatrixMapList(node *yaml.Node, jobID, field string) ([]map[string]string, error) {
	if node.Kind != yaml.SequenceNode {
		return nil, fmt.Errorf("workflow job %q strategy.matrix.%s must be a sequence of mappings", jobID, field)
	}
	out := make([]map[string]string, 0, len(node.Content))
	for _, item := range node.Content {
		if item.Kind != yaml.MappingNode || len(item.Content) == 0 {
			return nil, fmt.Errorf("workflow job %q strategy.matrix.%s entries must be non-empty mappings", jobID, field)
		}
		entry := make(map[string]string, len(item.Content)/2)
		for i := 0; i+1 < len(item.Content); i += 2 {
			k := item.Content[i].Value
			v, err := parsePortableMatrixScalar(item.Content[i+1])
			if err != nil {
				return nil, fmt.Errorf("workflow job %q strategy.matrix.%s.%s: %w", jobID, field, k, err)
			}
			entry[k] = v
		}
		out = append(out, entry)
	}
	return out, nil
}

func parsePortableMatrixScalar(node *yaml.Node) (string, error) {
	if node == nil || node.Kind != yaml.ScalarNode {
		return "", errors.New("matrix value must be a scalar")
	}
	switch node.Tag {
	case "!!str", "!!int", "!!float", "!!bool":
		if strings.TrimSpace(node.Value) == "" {
			return "", errors.New("matrix scalar value must not be empty")
		}
		return node.Value, nil
	default:
		return "", fmt.Errorf("unsupported matrix scalar tag %q", node.Tag)
	}
}
