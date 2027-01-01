package services

import (
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	domainservices "github.com/GroepOnline/Smart-load-orchestra/internal/domain/services"
	"go.yaml.in/yaml/v3"
)

// EnvParser parses and validates a literal workflow env YAML mapping.
type EnvParser func(env *yaml.Node, scope string) (map[string]string, error)

// ParseJobServices parses the optional GitHub Actions services mapping for jobID,
// failing closed on unsupported keys, dynamic expressions, unpinned images,
// host-port bindings, forbidden env names, or invalid DNS aliases.
func ParseJobServices(root *yaml.Node, jobID string, parseEnv EnvParser) ([]domain.JobService, error) {
	jobs := YAMLMappingValue(root, "jobs")
	if jobs == nil || jobs.Kind != yaml.MappingNode {
		return nil, nil
	}
	job := YAMLMappingValue(jobs, jobID)
	if job == nil || job.Kind != yaml.MappingNode {
		return nil, nil
	}
	servicesNode := YAMLMappingValue(job, "services")
	if servicesNode == nil {
		return nil, nil
	}
	if servicesNode.Kind != yaml.MappingNode {
		return nil, fmt.Errorf("workflow job %q services must be a mapping", jobID)
	}
	count := len(servicesNode.Content) / 2
	if count == 0 {
		return nil, nil
	}
	if count > domainservices.MaxJobServices {
		return nil, fmt.Errorf("workflow job %q declares %d services (maximum %d)", jobID, count, domainservices.MaxJobServices)
	}
	out := make([]domain.JobService, 0, count)
	for i := 0; i+1 < len(servicesNode.Content); i += 2 {
		nameNode, cfgNode := servicesNode.Content[i], servicesNode.Content[i+1]
		if nameNode.Kind != yaml.ScalarNode || nameNode.Tag != "!!str" || strings.Contains(nameNode.Value, "${{") {
			return nil, fmt.Errorf("workflow job %q service name must be a literal string", jobID)
		}
		svc, err := parseServiceEntry(jobID, nameNode.Value, cfgNode, parseEnv)
		if err != nil {
			return nil, err
		}
		out = append(out, svc)
	}
	slices.SortFunc(out, func(a, b domain.JobService) int { return strings.Compare(a.Name, b.Name) })
	if field, msg := domainservices.Validate(out); field != "" {
		return nil, fmt.Errorf("workflow job %q services invalid (%s): %s", jobID, field, msg)
	}
	return out, nil
}

func parseServiceEntry(jobID, name string, node *yaml.Node, parseEnv EnvParser) (domain.JobService, error) {
	scope := fmt.Sprintf("workflow job %q service %q", jobID, name)
	if node == nil || node.Kind != yaml.MappingNode {
		return domain.JobService{}, fmt.Errorf("%s must be a mapping", scope)
	}
	for i := 0; i+1 < len(node.Content); i += 2 {
		k := node.Content[i].Value
		if k != "image" && k != "env" && k != "ports" {
			return domain.JobService{}, fmt.Errorf("%s key %q is unsupported for portable command binding", scope, k)
		}
	}
	imageNode := YAMLMappingValue(node, "image")
	if imageNode == nil || imageNode.Kind != yaml.ScalarNode || imageNode.Tag != "!!str" {
		return domain.JobService{}, fmt.Errorf("%s image must be a literal string", scope)
	}
	if strings.Contains(imageNode.Value, "${{") || strings.ContainsRune(imageNode.Value, '\x00') {
		return domain.JobService{}, fmt.Errorf("%s image must not contain dynamic expressions or NUL bytes", scope)
	}
	envMap, err := parseEnv(YAMLMappingValue(node, "env"), scope)
	if err != nil {
		return domain.JobService{}, err
	}
	if len(envMap) == 0 {
		envMap = nil
	}
	ports, err := parseServicePorts(YAMLMappingValue(node, "ports"), scope)
	if err != nil {
		return domain.JobService{}, err
	}
	return domain.JobService{Name: name, Image: imageNode.Value, Env: envMap, Ports: ports}, nil
}

func parseServicePorts(node *yaml.Node, scope string) ([]int32, error) {
	if node == nil {
		return nil, nil
	}
	if node.Kind != yaml.SequenceNode {
		return nil, fmt.Errorf("%s ports must be a sequence", scope)
	}
	if len(node.Content) > domainservices.MaxJobServicePorts {
		return nil, fmt.Errorf("%s declares %d ports (maximum %d)", scope, len(node.Content), domainservices.MaxJobServicePorts)
	}
	out := make([]int32, 0, len(node.Content))
	for _, item := range node.Content {
		if item.Kind != yaml.ScalarNode {
			return nil, fmt.Errorf("%s port entry must be a scalar integer or port string", scope)
		}
		if strings.Contains(item.Value, "${{") {
			return nil, fmt.Errorf("%s port entry must not contain dynamic expressions", scope)
		}
		portNum, err := parsePortScalar(item, scope)
		if err != nil {
			return nil, err
		}
		out = append(out, portNum)
	}
	return out, nil
}

func parsePortScalar(item *yaml.Node, scope string) (int32, error) {
	raw := item.Value
	switch item.Tag {
	case "!!int":
		n, err := strconv.Atoi(raw)
		if err != nil || n < 1 || n > 65535 {
			return 0, fmt.Errorf("%s port %q must be between 1 and 65535", scope, raw)
		}
		return int32(n), nil
	case "!!str":
		trimmed := strings.TrimSpace(raw)
		if trimmed != raw || strings.Contains(trimmed, ":") {
			return 0, fmt.Errorf("%s port %q must be a container TCP port without host binding", scope, raw)
		}
		portPart, proto, hasProto := strings.Cut(trimmed, "/")
		if hasProto && proto != "tcp" {
			return 0, fmt.Errorf("%s port %q only supports tcp protocol", scope, raw)
		}
		n, err := strconv.Atoi(portPart)
		if err != nil || n < 1 || n > 65535 {
			return 0, fmt.Errorf("%s port %q must be between 1 and 65535", scope, raw)
		}
		return int32(n), nil
	default:
		return 0, fmt.Errorf("%s port entry has unsupported type %q", scope, item.Tag)
	}
}

func YAMLMappingValue(mapping *yaml.Node, key string) *yaml.Node {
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
