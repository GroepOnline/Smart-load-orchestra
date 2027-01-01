package services

import (
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/sidecar"
	"go.yaml.in/yaml/v3"
)

// ParseWorkflowServices dispatches workflow job services parsing to either
// inline sidecar containers or operator-approved profile service templates.
func ParseWorkflowServices(root *yaml.Node, jobID string, approved map[string]domain.ServiceTemplate, allowInline bool, parseEnv func(*yaml.Node, string) (map[string]string, error)) ([]string, []sidecar.ServiceContainer, error) {
	if allowInline {
		svcs, err := ParseInlineJobServices(root, jobID, parseEnv)
		return nil, svcs, err
	}
	refs, err := ParseJobServices(root, jobID, approved)
	return refs, nil, err
}

// ParseInlineJobServices parses and validates the portable inline services mapping
// of a workflow job node, failing closed on unsupported keys, dynamic expressions,
// unpinned images, host port publishing, or invalid resource/readiness bounds.
func ParseInlineJobServices(root *yaml.Node, jobID string, parseEnv func(*yaml.Node, string) (map[string]string, error)) ([]sidecar.ServiceContainer, error) {
	jobs := mappingValue(root, "jobs")
	job := mappingValue(jobs, jobID)
	servicesNode := mappingValue(job, "services")
	if servicesNode == nil {
		return nil, nil
	}
	if servicesNode.Kind != yaml.MappingNode {
		return nil, fmt.Errorf("workflow job %q services must be a mapping", jobID)
	}
	if len(servicesNode.Content) == 0 {
		return nil, nil
	}
	out := make([]sidecar.ServiceContainer, 0, len(servicesNode.Content)/2)
	for i := 0; i+1 < len(servicesNode.Content); i += 2 {
		nameNode := servicesNode.Content[i]
		specNode := servicesNode.Content[i+1]
		if nameNode.Kind != yaml.ScalarNode || nameNode.Tag != "!!str" || strings.Contains(nameNode.Value, "${{") {
			return nil, fmt.Errorf("workflow job %q service name must be a literal string", jobID)
		}
		svc, err := parseService(jobID, nameNode.Value, specNode, parseEnv)
		if err != nil {
			return nil, err
		}
		out = append(out, svc)
	}
	if err := sidecar.ValidateServiceContainers(out, 0, 0); err != nil {
		return nil, fmt.Errorf("workflow job %q services invalid: %w", jobID, err)
	}
	return out, nil
}

func parseService(jobID, name string, spec *yaml.Node, parseEnv func(*yaml.Node, string) (map[string]string, error)) (sidecar.ServiceContainer, error) {
	if spec == nil || spec.Kind != yaml.MappingNode {
		return sidecar.ServiceContainer{}, fmt.Errorf("workflow job %q service %q must be a mapping", jobID, name)
	}
	scope := fmt.Sprintf("workflow job %q service %q", jobID, name)
	if err := validateAllowedKeys(spec, map[string]bool{
		"image": true, "env": true, "ports": true, "readiness": true, "resources": true,
	}, scope); err != nil {
		return sidecar.ServiceContainer{}, err
	}
	imageNode := mappingValue(spec, "image")
	if imageNode == nil || imageNode.Kind != yaml.ScalarNode || imageNode.Tag != "!!str" || strings.Contains(imageNode.Value, "${{") {
		return sidecar.ServiceContainer{}, fmt.Errorf("%s image must be a literal digest-pinned string", scope)
	}
	envMap, err := parseEnv(mappingValue(spec, "env"), scope)
	if err != nil {
		return sidecar.ServiceContainer{}, err
	}
	if len(envMap) == 0 {
		envMap = nil
	}
	ports, err := parsePorts(mappingValue(spec, "ports"), scope)
	if err != nil {
		return sidecar.ServiceContainer{}, err
	}
	readiness, err := parseReadiness(mappingValue(spec, "readiness"), scope)
	if err != nil {
		return sidecar.ServiceContainer{}, err
	}
	resources, err := parseResources(mappingValue(spec, "resources"), scope)
	if err != nil {
		return sidecar.ServiceContainer{}, err
	}
	return sidecar.ServiceContainer{
		Name:      name,
		Image:     imageNode.Value,
		Env:       envMap,
		Ports:     ports,
		Readiness: readiness,
		Resources: resources,
	}, nil
}

func parsePorts(node *yaml.Node, scope string) ([]int32, error) {
	if node == nil {
		return nil, nil
	}
	if node.Kind != yaml.SequenceNode {
		return nil, fmt.Errorf("%s ports must be a sequence", scope)
	}
	ports := make([]int32, 0, len(node.Content))
	for _, item := range node.Content {
		p, err := parsePortItem(item, scope)
		if err != nil {
			return nil, err
		}
		ports = append(ports, p)
	}
	return ports, nil
}

func parsePortItem(item *yaml.Node, scope string) (int32, error) {
	if item == nil || item.Kind != yaml.ScalarNode {
		return 0, fmt.Errorf("%s port entry must be a scalar integer or container port string", scope)
	}
	if strings.Contains(item.Value, "${{") {
		return 0, fmt.Errorf("%s port entry must not contain dynamic workflow expressions", scope)
	}
	raw := strings.TrimSpace(item.Value)
	if item.Tag == "!!str" {
		if strings.Contains(raw, ":") {
			return 0, fmt.Errorf("%s host port publishing %q is unsupported on isolated bridge networks", scope, raw)
		}
		if protoPort, proto, hasProto := strings.Cut(raw, "/"); hasProto {
			if strings.ToLower(proto) != "tcp" {
				return 0, fmt.Errorf("%s port protocol %q is unsupported (only tcp is allowed)", scope, proto)
			}
			raw = protoPort
		}
	} else if item.Tag != "!!int" {
		return 0, fmt.Errorf("%s port entry %q must be an integer or string", scope, item.Value)
	}
	v, err := strconv.ParseInt(raw, 10, 32)
	if err != nil || v < 1 || v > 65535 {
		return 0, fmt.Errorf("%s port %q must be an integer in [1, 65535]", scope, item.Value)
	}
	return int32(v), nil
}

func parseReadiness(node *yaml.Node, scope string) (*sidecar.ServiceReadinessCheck, error) {
	if node == nil {
		return nil, nil
	}
	if node.Kind != yaml.MappingNode {
		return nil, fmt.Errorf("%s readiness must be a mapping", scope)
	}
	if err := validateAllowedKeys(node, map[string]bool{
		"tcp_port": true, "timeout_sec": true, "interval_ms": true,
	}, scope+" readiness"); err != nil {
		return nil, err
	}
	tcpPort, err := parseOptionalPort(mappingValue(node, "tcp_port"), scope+" readiness.tcp_port")
	if err != nil {
		return nil, err
	}
	timeoutSec, err := parseOptionalPositiveInt64(mappingValue(node, "timeout_sec"), scope+" readiness.timeout_sec")
	if err != nil {
		return nil, err
	}
	intervalMs, err := parseOptionalPositiveInt64(mappingValue(node, "interval_ms"), scope+" readiness.interval_ms")
	if err != nil {
		return nil, err
	}
	return &sidecar.ServiceReadinessCheck{
		TCPPort:    tcpPort,
		TimeoutSec: timeoutSec,
		IntervalMs: intervalMs,
	}, nil
}

func parseOptionalPort(node *yaml.Node, field string) (int32, error) {
	if node == nil {
		return 0, nil
	}
	if node.Kind != yaml.ScalarNode || node.Tag != "!!int" || strings.Contains(node.Value, "${{") {
		return 0, fmt.Errorf("%s must be an exact positive integer", field)
	}
	v, err := strconv.ParseInt(node.Value, 10, 32)
	if err != nil || v <= 0 {
		return 0, fmt.Errorf("%s must be a positive integer", field)
	}
	if v > 65535 {
		return 0, fmt.Errorf("%s must be <= 65535", field)
	}
	return int32(v), nil
}

func parseResources(node *yaml.Node, scope string) (*sidecar.ServiceResources, error) {
	if node == nil {
		return nil, nil
	}
	if node.Kind != yaml.MappingNode {
		return nil, fmt.Errorf("%s resources must be a mapping", scope)
	}
	if err := validateAllowedKeys(node, map[string]bool{
		"cpu_millis": true, "memory_bytes": true,
	}, scope+" resources"); err != nil {
		return nil, err
	}
	cpuMillis, err := parseOptionalPositiveInt64(mappingValue(node, "cpu_millis"), scope+" resources.cpu_millis")
	if err != nil {
		return nil, err
	}
	memBytes, err := parseOptionalPositiveInt64(mappingValue(node, "memory_bytes"), scope+" resources.memory_bytes")
	if err != nil {
		return nil, err
	}
	return &sidecar.ServiceResources{
		CPUMillis:   cpuMillis,
		MemoryBytes: memBytes,
	}, nil
}

func parseOptionalPositiveInt64(node *yaml.Node, field string) (int64, error) {
	if node == nil {
		return 0, nil
	}
	if node.Kind != yaml.ScalarNode || node.Tag != "!!int" || strings.Contains(node.Value, "${{") {
		return 0, fmt.Errorf("%s must be an exact positive integer", field)
	}
	v, err := strconv.ParseInt(node.Value, 10, 64)
	if err != nil || v <= 0 {
		return 0, fmt.Errorf("%s must be a positive integer", field)
	}
	return v, nil
}

func validateAllowedKeys(mapping *yaml.Node, allowed map[string]bool, scope string) error {
	for i := 0; i+1 < len(mapping.Content); i += 2 {
		key := mapping.Content[i].Value
		if !allowed[key] {
			return fmt.Errorf("%s key %q is unsupported for portable command binding", scope, key)
		}
	}
	return nil
}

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
