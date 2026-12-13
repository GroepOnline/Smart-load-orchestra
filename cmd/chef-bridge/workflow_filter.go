package main

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"go.yaml.in/yaml/v3"
)

const unsupportedWorkflowPatternChars = "*?[]{}!+@#()"

var (
	errWorkflowFilterBindingUnverified = errors.New("direct workflow event filter binding could not be verified")
	errWorkflowEventFilterInvalid      = errors.New("direct workflow event filter binding is invalid")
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

type pullRequestFileResolver interface {
	ListPullRequestFiles(ctx context.Context, owner, repo string, pullNumber int) ([]string, error)
}

type compareCommitFileResolver interface {
	CompareCommitFiles(ctx context.Context, owner, repo, beforeSHA, afterSHA string) ([]string, string, error)
}

// validateDirectWorkflowEventFilters binds admission to the subset of GitHub
// workflow trigger filters Smart can evaluate exactly. Unsupported filter
// syntax is not approximated: it is invalid for admission. Missing or
// untrusted changed-file evidence is unverified infrastructure evidence.
func validateDirectWorkflowEventFilters(ctx context.Context, resolver commitTreeResolver, event directTriggerEvent, root *yaml.Node, workflow *workflowClassificationWorkflow) error {
	err := validateDirectWorkflowEventFiltersBound(ctx, resolver, event, root, workflow)
	if err != nil && !errors.Is(err, errWorkflowFilterBindingUnverified) {
		return fmt.Errorf("%w: %v", errWorkflowEventFilterInvalid, err)
	}
	return err
}

func validateDirectWorkflowEventFiltersBound(ctx context.Context, resolver commitTreeResolver, event directTriggerEvent, root *yaml.Node, workflow *workflowClassificationWorkflow) error {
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

func validateWorkflowClassificationTriggerFilterConsistency(filter *workflowTriggerFilter, workflow *workflowClassificationWorkflow, eventType string) error {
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

func validateWorkflowPushRefFilter(filter *workflowTriggerFilter, event directTriggerEvent) (bool, error) {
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

func validateWorkflowPathFilterBinding(ctx context.Context, resolver commitTreeResolver, event directTriggerEvent, filter *workflowTriggerFilter) error {
	if len(filter.paths) == 0 && len(filter.pathsIgnore) == 0 {
		return nil
	}
	files, err := resolveDirectChangedFiles(ctx, resolver, event)
	if err != nil {
		return fmt.Errorf("%w: %v", errWorkflowFilterBindingUnverified, err)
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

func validateWorkflowBranchFilter(filter *workflowTriggerFilter, event directTriggerEvent) error {
	if len(filter.branches) == 0 && len(filter.branchesIgnore) == 0 {
		return nil
	}
	branch, err := directEventBranch(event)
	if err != nil {
		return fmt.Errorf("%w: %v", errWorkflowFilterBindingUnverified, err)
	}
	if branch == "" {
		return errors.New("workflow branch filter does not apply to this exact source ref")
	}
	if len(filter.branches) != 0 && !exactStringIn(branch, filter.branches) {
		return fmt.Errorf("workflow branches filter does not match exact branch %q", branch)
	}
	if len(filter.branchesIgnore) != 0 && exactStringIn(branch, filter.branchesIgnore) {
		return fmt.Errorf("workflow branches-ignore filter excludes exact branch %q", branch)
	}
	return nil
}

func validateWorkflowTagFilter(filter *workflowTriggerFilter, event directTriggerEvent) error {
	tag := strings.TrimPrefix(event.Ref, "refs/tags/")
	if tag == "" {
		return errors.New("workflow tags filter does not apply to this exact source ref")
	}
	if len(filter.tags) != 0 && !exactStringIn(tag, filter.tags) {
		return fmt.Errorf("workflow tags filter does not match exact tag %q", tag)
	}
	if len(filter.tagsIgnore) != 0 && exactStringIn(tag, filter.tagsIgnore) {
		return fmt.Errorf("workflow tags-ignore filter excludes exact tag %q", tag)
	}
	return nil
}

func validateWorkflowTypesFilter(filter *workflowTriggerFilter, event directTriggerEvent) error {
	if event.Event != "pull_request" {
		if len(filter.types) != 0 {
			return fmt.Errorf("workflow types filter cannot be evaluated for source event %q", event.Event)
		}
		return nil
	}
	if len(filter.types) == 0 {
		if event.Action == discoveryObservedAction {
			// Polling reconciliation cannot replay the original activity, but an
			// unfiltered pull_request workflow uses GitHub's default head-changing
			// activities; current-state reconciliation remains meaningful for
			// exactly the same head/tree/base inputs.
			return nil
		}
		if !exactStringIn(event.Action, []string{"opened", "synchronize", "reopened"}) {
			return fmt.Errorf("default pull_request activities do not include exact action %q", event.Action)
		}
		return nil
	}
	if event.Action == discoveryObservedAction {
		return fmt.Errorf("%w: pull_request types filter requires exact activity provenance", errWorkflowFilterBindingUnverified)
	}
	if !exactStringIn(event.Action, filter.types) {
		return fmt.Errorf("workflow types filter does not include exact pull_request action %q", event.Action)
	}
	return nil
}

func directEventBranch(event directTriggerEvent) (string, error) {
	switch event.Event {
	case "pull_request":
		if event.BaseRef == "" {
			return "", errors.New("pull_request base ref provenance is required for branch filter binding")
		}
		return event.BaseRef, nil
	case "merge_group":
		if event.BaseRef == "" {
			return "", errors.New("merge_group base ref provenance is required for branch filter binding")
		}
		return event.BaseRef, nil
	case "push":
		if strings.HasPrefix(event.Ref, "refs/heads/") {
			return strings.TrimPrefix(event.Ref, "refs/heads/"), nil
		}
		return "", nil
	default:
		return "", fmt.Errorf("unsupported direct source event %q", event.Event)
	}
}

func exactStringIn(value string, patterns []string) bool {
	for _, pattern := range patterns {
		if value == pattern {
			return true
		}
	}
	return false
}

func resolveDirectChangedFiles(ctx context.Context, resolver commitTreeResolver, event directTriggerEvent) ([]string, error) {
	if resolver == nil {
		return nil, errTreeResolverMissing
	}
	owner, repo, err := splitGitHubRepo(event.Repo)
	if err != nil {
		return nil, err
	}
	switch event.Event {
	case "pull_request":
		if event.BaseSHA != "" {
			files, ok := resolver.(compareCommitFileResolver)
			if !ok {
				return nil, errors.New("source resolver cannot compare exact pull_request changed files")
			}
			changed, _, err := files.CompareCommitFiles(ctx, owner, repo, event.BaseSHA, event.HeadSHA)
			return changed, err
		}
		if event.Action != discoveryObservedAction {
			return nil, errors.New("pull_request paths filter binding requires exact base SHA provenance")
		}
		files, ok := resolver.(pullRequestFileResolver)
		if !ok {
			return nil, errors.New("source resolver cannot read exact pull_request changed files")
		}
		return files.ListPullRequestFiles(ctx, owner, repo, event.PullNumber)
	case "push":
		if !validNonZeroBridgeGitSHA(event.Before) {
			return nil, errors.New("push paths filter binding requires exact non-zero before provenance")
		}
		files, ok := resolver.(compareCommitFileResolver)
		if !ok {
			return nil, errors.New("source resolver cannot compare exact push changed files")
		}
		changed, relation, err := files.CompareCommitFiles(ctx, owner, repo, event.Before, event.HeadSHA)
		if err != nil {
			return nil, err
		}
		if relation == "diverged" {
			return nil, errors.New("push compare evidence is diverged and cannot be bound exactly")
		}
		return changed, nil
	default:
		return nil, fmt.Errorf("unsupported direct source event %q", event.Event)
	}
}

func workflowPathsFilterMatches(filter *workflowTriggerFilter, files []string) bool {
	if len(filter.paths) != 0 {
		for _, file := range files {
			if workflowAnyPathPatternMatches(filter.paths, file) {
				return true
			}
		}
		return false
	}
	for _, file := range files {
		if !workflowAnyPathPatternMatches(filter.pathsIgnore, file) {
			return true
		}
	}
	return false
}

func workflowAnyPathPatternMatches(patterns []workflowPathPattern, file string) bool {
	for _, pattern := range patterns {
		if pattern.exact == file {
			return true
		}
		if pattern.prefix != "" && strings.HasPrefix(file, pattern.prefix+"/") {
			return true
		}
		if pattern.segmentPrefix != "" && strings.HasPrefix(file, pattern.segmentPrefix) && !strings.Contains(strings.TrimPrefix(file, pattern.segmentPrefix), "/") {
			return true
		}
	}
	return false
}
