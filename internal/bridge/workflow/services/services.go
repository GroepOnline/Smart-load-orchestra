package services

import (
	"fmt"
	"slices"
	"strings"

	"go.yaml.in/yaml/v3"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

// ParseJobServices parses and validates a workflow job's services mapping
// against operator-approved ExecutionProfile service templates, failing closed
// on unapproved names, mismatched digests, custom options, or port collisions.
func ParseJobServices(root *yaml.Node, jobID string, approved map[string]domain.ServiceTemplate) ([]string, error) {
	jobs := mappingValue(root, "jobs")
	job := mappingValue(jobs, jobID)
	services := mappingValue(job, "services")
	if services == nil {
		return nil, nil
	}
	if services.Kind != yaml.MappingNode || len(services.Content) == 0 {
		return nil, fmt.Errorf("workflow job %q services must be a non-empty mapping", jobID)
	}
	if len(approved) == 0 {
		return nil, fmt.Errorf("workflow job %q declares services but the bound execution profile has no approved service_templates", jobID)
	}
	refs := make([]string, 0, len(services.Content)/2)
	for i := 0; i+1 < len(services.Content); i += 2 {
		name := services.Content[i].Value
		spec := services.Content[i+1]
		tpl, ok := approved[name]
		if !ok {
			return nil, fmt.Errorf("workflow job %q service %q is not an approved template in the bound execution profile", jobID, name)
		}
		if err := validateEntry(jobID, name, spec, tpl); err != nil {
			return nil, err
		}
		refs = append(refs, name)
	}
	slices.Sort(refs)
	if err := domain.ValidateJobServiceRefs(refs, approved); err != nil {
		return nil, fmt.Errorf("workflow job %q services are invalid for the bound execution profile: %w", jobID, err)
	}
	return refs, nil
}

func validateEntry(jobID, name string, spec *yaml.Node, approved domain.ServiceTemplate) error {
	if spec == nil || spec.Kind != yaml.MappingNode || len(spec.Content) == 0 {
		return fmt.Errorf("workflow job %q service %q must be a mapping with an exact pinned image", jobID, name)
	}
	var imageNode *yaml.Node
	for i := 0; i+1 < len(spec.Content); i += 2 {
		key := spec.Content[i].Value
		if key != "image" {
			return fmt.Errorf("workflow job %q service %q option %q is unsupported; custom service options are not allowed", jobID, name, key)
		}
		imageNode = spec.Content[i+1]
	}
	if imageNode == nil || imageNode.Kind != yaml.ScalarNode || imageNode.Tag != "!!str" || strings.Contains(imageNode.Value, "${{") {
		return fmt.Errorf("workflow job %q service %q image must be an exact literal string", jobID, name)
	}
	if imageNode.Value != approved.Image {
		return fmt.Errorf("workflow job %q service %q image %q does not match approved template image %q", jobID, name, imageNode.Value, approved.Image)
	}
	return nil
}

func mappingValue(mapping *yaml.Node, key string) *yaml.Node {
	if mapping == nil || mapping.Kind != yaml.MappingNode {
		return nil
	}
	for i := 0; i+1 < len(mapping.Content); i += 2 {
		if mapping.Content[i].Value == key {
			return mapping.Content[i+1]
		}
	}
	return nil
}
