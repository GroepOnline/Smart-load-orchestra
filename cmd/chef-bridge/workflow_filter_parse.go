package main

import (
	"errors"
	"fmt"
	"strings"

	"go.yaml.in/yaml/v3"
)

const unsupportedWorkflowPatternChars = "*?[]{}!+@#()"

func parseWorkflowEventFilter(root *yaml.Node, eventType string) (*workflowTriggerFilter, error) {
	on := yamlMappingValue(root, "on")
	if on == nil {
		return nil, errors.New("workflow trigger configuration is missing")
	}
	switch on.Kind {
	case yaml.ScalarNode:
		if on.Tag == "!!str" && on.Value == eventType {
			return &workflowTriggerFilter{}, nil
		}
	case yaml.SequenceNode:
		for _, item := range on.Content {
			if item.Kind == yaml.ScalarNode && item.Tag == "!!str" && item.Value == eventType {
				return &workflowTriggerFilter{}, nil
			}
		}
	case yaml.MappingNode:
		return parseWorkflowEventMappingFilter(on, eventType)
	}
	return nil, fmt.Errorf("workflow does not trigger on exact source event %q", eventType)
}

func parseWorkflowEventMappingFilter(on *yaml.Node, eventType string) (*workflowTriggerFilter, error) {
	node := yamlMappingValue(on, eventType)
	if node == nil {
		return nil, fmt.Errorf("workflow does not trigger on exact source event %q", eventType)
	}
	if node.Tag == "!!null" {
		return &workflowTriggerFilter{}, nil
	}
	if node.Kind != yaml.MappingNode {
		return nil, fmt.Errorf("workflow trigger %q uses an unsupported event configuration shape", eventType)
	}
	filter := &workflowTriggerFilter{}
	if err := validateWorkflowEventSpecificMapping(node, eventType); err != nil {
		return nil, err
	}
	if err := parseWorkflowBranchTriggerConfig(node, filter); err != nil {
		return nil, err
	}
	if err := parseWorkflowEventSpecificFilters(node, eventType, filter); err != nil {
		return nil, err
	}
	return filter, validateWorkflowTriggerConfigKeys(node, eventType)
}

func parseWorkflowBranchTriggerConfig(node *yaml.Node, filter *workflowTriggerFilter) error {
	var err error
	if filter.branches, err = workflowTriggerStringList(node, "branches"); err != nil {
		return err
	}
	if filter.branchesIgnore, err = workflowTriggerStringList(node, "branches-ignore"); err != nil {
		return err
	}
	if len(filter.branches) != 0 && len(filter.branchesIgnore) != 0 {
		return errors.New("workflow trigger uses branches and branches-ignore together")
	}
	if err := validateExactBranchPatterns(filter.branches, "branches"); err != nil {
		return err
	}
	return validateExactBranchPatterns(filter.branchesIgnore, "branches-ignore")
}

func parseWorkflowEventSpecificFilters(node *yaml.Node, eventType string, filter *workflowTriggerFilter) error {
	switch eventType {
	case "push":
		if err := parseWorkflowPushTagFilter(node, filter); err != nil {
			return err
		}
	case "pull_request":
		if err := parseWorkflowPullRequestTypesFilter(node, filter); err != nil {
			return err
		}
	}
	if eventType != "merge_group" {
		return parseWorkflowPathsFilter(node, filter)
	}
	return nil
}

func parseWorkflowPushTagFilter(node *yaml.Node, filter *workflowTriggerFilter) error {
	var err error
	if filter.tags, err = workflowTriggerStringList(node, "tags"); err != nil {
		return err
	}
	if filter.tagsIgnore, err = workflowTriggerStringList(node, "tags-ignore"); err != nil {
		return err
	}
	if len(filter.tags) != 0 && len(filter.tagsIgnore) != 0 {
		return errors.New("workflow trigger uses tags and tags-ignore together")
	}
	if err := validateExactBranchPatterns(filter.tags, "tags"); err != nil {
		return err
	}
	return validateExactBranchPatterns(filter.tagsIgnore, "tags-ignore")
}

func parseWorkflowPullRequestTypesFilter(node *yaml.Node, filter *workflowTriggerFilter) error {
	types, err := workflowTriggerStringList(node, "types")
	if err != nil {
		return err
	}
	for _, activityType := range types {
		if !supportedPullRequestActivityType(activityType) {
			return fmt.Errorf("pull_request workflow trigger type %q is not a documented exact activity type", activityType)
		}
	}
	filter.types = types
	return nil
}

func supportedPullRequestActivityType(activityType string) bool {
	switch activityType {
	case "assigned", "unassigned", "labeled", "unlabeled", "opened", "edited", "closed", "reopened", "synchronize", "converted_to_draft", "locked", "unlocked", "enqueued", "dequeued", "milestoned", "demilestoned", "ready_for_review", "review_requested", "review_request_removed", "auto_merge_enabled", "auto_merge_disabled":
		return true
	default:
		return false
	}
}

func validateWorkflowEventSpecificMapping(node *yaml.Node, eventType string) error {
	if eventType != "merge_group" {
		return nil
	}
	if err := validateMergeGroupTriggerTypes(node); err != nil {
		return err
	}
	if yamlMappingValue(node, "paths") != nil || yamlMappingValue(node, "paths-ignore") != nil {
		return errors.New("merge_group workflow trigger does not support paths filters")
	}
	return nil
}

func validateMergeGroupTriggerTypes(node *yaml.Node) error {
	types, err := workflowTriggerStringList(node, "types")
	if err != nil {
		return err
	}
	if len(types) != 0 && (len(types) != 1 || types[0] != "checks_requested") {
		return errors.New("merge_group workflow trigger types must be exactly [checks_requested]")
	}
	return nil
}

func validateWorkflowTriggerConfigKeys(node *yaml.Node, eventType string) error {
	allowed := map[string]bool{
		"branches": true, "branches-ignore": true,
	}
	switch eventType {
	case "push":
		allowed["tags"] = true
		allowed["tags-ignore"] = true
		allowed["paths"] = true
		allowed["paths-ignore"] = true
	case "pull_request":
		allowed["types"] = true
		allowed["paths"] = true
		allowed["paths-ignore"] = true
	case "merge_group":
		allowed["types"] = true
	}
	for i := 0; i+1 < len(node.Content); i += 2 {
		key := node.Content[i].Value
		if !allowed[key] {
			return fmt.Errorf("workflow trigger key %q is unsupported for exact filter binding", key)
		}
	}
	return nil
}

func parseWorkflowPathsFilter(node *yaml.Node, filter *workflowTriggerFilter) error {
	paths, err := workflowTriggerStringList(node, "paths")
	if err != nil {
		return err
	}
	pathsIgnore, err := workflowTriggerStringList(node, "paths-ignore")
	if err != nil {
		return err
	}
	if len(paths) != 0 && len(pathsIgnore) != 0 {
		return errors.New("workflow trigger uses paths and paths-ignore together")
	}
	filter.pathsRaw = append([]string(nil), paths...)
	filter.pathsIgnoreRaw = append([]string(nil), pathsIgnore...)
	filter.paths, err = compileWorkflowPathPatterns(paths, "paths")
	if err != nil {
		return err
	}
	filter.pathsIgnore, err = compileWorkflowPathPatterns(pathsIgnore, "paths-ignore")
	return err
}

func workflowTriggerStringList(node *yaml.Node, key string) ([]string, error) {
	value := yamlMappingValue(node, key)
	if value == nil {
		return nil, nil
	}
	if value.Kind != yaml.SequenceNode || len(value.Content) == 0 {
		return nil, fmt.Errorf("workflow trigger %s must be a non-empty string list", key)
	}
	out := make([]string, 0, len(value.Content))
	seen := map[string]bool{}
	for _, item := range value.Content {
		if item.Kind != yaml.ScalarNode || item.Tag != "!!str" || item.Value == "" || strings.TrimSpace(item.Value) != item.Value || strings.ContainsAny(item.Value, "\r\n\x00") || seen[item.Value] {
			return nil, fmt.Errorf("workflow trigger %s must contain unique exact non-empty strings", key)
		}
		seen[item.Value] = true
		out = append(out, item.Value)
	}
	return out, nil
}

func validateExactBranchPatterns(patterns []string, key string) error {
	for _, pattern := range patterns {
		if strings.ContainsAny(pattern, unsupportedWorkflowPatternChars) || strings.Contains(pattern, "\\") {
			return fmt.Errorf("workflow trigger %s pattern %q uses unsupported glob syntax", key, pattern)
		}
	}
	return nil
}

func compileWorkflowPathPatterns(patterns []string, key string) ([]workflowPathPattern, error) {
	out := make([]workflowPathPattern, 0, len(patterns))
	for _, raw := range patterns {
		pattern, err := compileWorkflowPathPattern(raw)
		if err != nil {
			return nil, fmt.Errorf("workflow trigger %s pattern %q is unsupported: %w", key, raw, err)
		}
		out = append(out, pattern)
	}
	return out, nil
}

func compileWorkflowPathPattern(raw string) (workflowPathPattern, error) {
	if strings.HasPrefix(raw, "!") || strings.ContainsAny(raw, "\r\n\x00\\") {
		return workflowPathPattern{}, errors.New("negative, escaped or multiline path patterns are unsupported")
	}
	if strings.HasSuffix(raw, "/**") {
		prefix := strings.TrimSuffix(raw, "/**")
		if prefix == "" || !validWorkflowChangedFilePath(prefix) || strings.ContainsAny(prefix, unsupportedWorkflowPatternChars) {
			return workflowPathPattern{}, errors.New("recursive prefix must be one exact repository path")
		}
		return workflowPathPattern{prefix: prefix}, nil
	}
	if strings.HasSuffix(raw, "*") && strings.Count(raw, "*") == 1 {
		prefix := strings.TrimSuffix(raw, "*")
		if prefix != "" && !strings.HasSuffix(prefix, "/") && validWorkflowChangedFilePath(prefix) && !strings.ContainsAny(prefix, unsupportedWorkflowPatternChars) {
			return workflowPathPattern{segmentPrefix: prefix}, nil
		}
	}
	if !validWorkflowChangedFilePath(raw) || strings.ContainsAny(raw, unsupportedWorkflowPatternChars) {
		return workflowPathPattern{}, errors.New("only exact paths, literal recursive /** prefixes and terminal single-segment * prefixes are supported")
	}
	return workflowPathPattern{exact: raw}, nil
}

func validWorkflowChangedFilePath(path string) bool {
	if path == "" || strings.TrimSpace(path) != path || strings.HasPrefix(path, "/") {
		return false
	}
	for _, segment := range strings.Split(path, "/") {
		if segment == "" || segment == "." || segment == ".." {
			return false
		}
	}
	return true
}
