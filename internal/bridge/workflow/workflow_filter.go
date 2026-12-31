package workflow

import (
	"context"
	"errors"
	"fmt"
	"github.com/GroepOnline/Smart-load-orchestra/internal/bridge/policy"
	"strings"

	"go.yaml.in/yaml/v3"
)

const unsupportedWorkflowPatternChars = "*?[]{}!+@#()"

var (
	ErrWorkflowFilterBindingUnverified = errors.New("direct workflow event filter binding could not be verified")
	ErrWorkflowEventFilterInvalid      = errors.New("direct workflow event filter binding is invalid")
)

type workflowPathPattern struct {
	exact         string
	prefix        string
	segmentPrefix string
}

type workflowTriggerFilter struct {
	branches       []string
	branchesIgnore []string
	tags           []string
	tagsIgnore     []string
	types          []string
	paths          []workflowPathPattern
	pathsIgnore    []workflowPathPattern
	pathsRaw       []string
	pathsIgnoreRaw []string
}

type PullRequestFileResolver interface {
	ListPullRequestFiles(ctx context.Context, owner, repo string, pullNumber int) ([]string, error)
}

type CompareCommitFileResolver interface {
	CompareCommitFiles(ctx context.Context, owner, repo, beforeSHA, afterSHA string) ([]string, string, error)
}

// validateDirectWorkflowEventFilters binds admission to the subset of GitHub
// workflow trigger filters Smart can evaluate exactly. Unsupported filter
// syntax is not approximated: it is invalid for admission. Missing or
// untrusted changed-file evidence is unverified infrastructure evidence.
func validateDirectWorkflowEventFilters(ctx context.Context, resolver policy.CommitTreeResolver, event policy.DirectTriggerEvent, root *yaml.Node, workflow *WorkflowClassificationWorkflow) error {
	err := validateDirectWorkflowEventFiltersBound(ctx, resolver, event, root, workflow)
	if err != nil && !errors.Is(err, ErrWorkflowFilterBindingUnverified) {
		return fmt.Errorf("%w: %w", ErrWorkflowEventFilterInvalid, err)
	}
	return err
}

func validateDirectWorkflowEventFiltersBound(ctx context.Context, resolver policy.CommitTreeResolver, event policy.DirectTriggerEvent, root *yaml.Node, workflow *WorkflowClassificationWorkflow) error {
	filter, err := parseWorkflowEventFilter(root, event.Event)
	if err != nil {
		return err
	}
	if err := validateWorkflowClassificationTriggerFilterConsistency(filter, workflow, event.Event); err != nil {
		return err
	}
	if handled, err := validateWorkflowPushRefFilter(filter, event); handled || err != nil {
		return err
	}
	if err := validateWorkflowBranchFilter(filter, event); err != nil {
		return err
	}
	if err := validateWorkflowTypesFilter(filter, event); err != nil {
		return err
	}
	return validateWorkflowPathFilterBinding(ctx, resolver, event, filter)
}

// validateWorkflowPushRefFilter binds GitHub's independent branch/tag ref
// families for push events. It reports handled=true when the ref family itself
// decides admission, including tag pushes, for which GitHub never evaluates
// path filters.

func validateWorkflowClassificationTriggerFilterConsistency(filter *workflowTriggerFilter, workflow *WorkflowClassificationWorkflow, eventType string) error {
	if workflow == nil || workflow.TriggerFilters == nil {
		return nil
	}
	evidence, ok := workflow.TriggerFilters[eventType]
	if !ok {
		if workflowTriggerFilterEmpty(filter) {
			return nil
		}
		return fmt.Errorf("classification trigger_filters omit exact source event %q", eventType)
	}
	if evidence.Malformed || len(evidence.OtherKeys) != 0 {
		return fmt.Errorf("classification trigger_filters for %q are malformed or carry unsupported keys", eventType)
	}
	checks := []struct {
		name     string
		evidence workflowClassificationTriggerFilterDetail
		actual   []string
	}{
		{name: "types", evidence: evidence.Types, actual: filter.types},
		{name: "branches", evidence: evidence.Branches, actual: filter.branches},
		{name: "branches-ignore", evidence: evidence.BranchesIgnore, actual: filter.branchesIgnore},
		{name: "tags", evidence: evidence.Tags, actual: filter.tags},
		{name: "tags-ignore", evidence: evidence.TagsIgnore, actual: filter.tagsIgnore},
		{name: "paths", evidence: evidence.Paths, actual: filter.pathsRaw},
		{name: "paths-ignore", evidence: evidence.PathsIgnore, actual: filter.pathsIgnoreRaw},
	}
	for _, check := range checks {
		if err := validateWorkflowClassificationTriggerFilterDetail(eventType, check.name, check.evidence, check.actual); err != nil {
			return err
		}
	}
	return nil
}

func workflowTriggerFilterEmpty(filter *workflowTriggerFilter) bool {
	return len(filter.types) == 0 && len(filter.branches) == 0 && len(filter.branchesIgnore) == 0 && len(filter.tags) == 0 && len(filter.tagsIgnore) == 0 && len(filter.pathsRaw) == 0 && len(filter.pathsIgnoreRaw) == 0
}

func validateWorkflowClassificationTriggerFilterDetail(eventType, name string, evidence workflowClassificationTriggerFilterDetail, actual []string) error {
	if !evidence.Valid {
		return fmt.Errorf("classification trigger_filters %s for %q are not valid exact string-list evidence", name, eventType)
	}
	if evidence.Configured != (len(actual) != 0) {
		return fmt.Errorf("classification trigger_filters %s configured evidence for %q does not match exact workflow blob", name, eventType)
	}
	if len(evidence.Values) != len(actual) {
		return fmt.Errorf("classification trigger_filters %s values for %q do not match exact workflow blob", name, eventType)
	}
	for index, value := range actual {
		if evidence.Values[index] != value {
			return fmt.Errorf("classification trigger_filters %s values for %q do not match exact workflow blob", name, eventType)
		}
	}
	return nil
}

func validateWorkflowPushRefFilter(filter *workflowTriggerFilter, event policy.DirectTriggerEvent) (bool, error) {
	if event.Event != "push" {
		return false, nil
	}
	branchFamily := len(filter.branches) != 0 || len(filter.branchesIgnore) != 0
	tagFamily := len(filter.tags) != 0 || len(filter.tagsIgnore) != 0
	if strings.HasPrefix(event.Ref, "refs/tags/") {
		if !tagFamily {
			if !branchFamily {
				return true, nil
			}
			return true, errors.New("push tag ref has no exact tags filter family")
		}
		return true, validateWorkflowTagFilter(filter, event)
	}
	if !branchFamily && tagFamily {
		return true, errors.New("push branch ref has no exact branches filter family")
	}
	return false, nil
}

func validateWorkflowPathFilterBinding(ctx context.Context, resolver policy.CommitTreeResolver, event policy.DirectTriggerEvent, filter *workflowTriggerFilter) error {
	if len(filter.paths) == 0 && len(filter.pathsIgnore) == 0 {
		return nil
	}
	files, err := resolveDirectChangedFiles(ctx, resolver, event)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrWorkflowFilterBindingUnverified, err)
	}
	if len(files) == 0 {
		return errors.New("workflow paths filter has empty exact changed-file evidence")
	}
	if !workflowPathsFilterMatches(filter, files) {
		return errors.New("workflow paths filter does not match exact changed-file evidence")
	}
	return nil
}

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
	default:
		return nil, fmt.Errorf("workflow does not trigger on exact source event %q", eventType)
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
