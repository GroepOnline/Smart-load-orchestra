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
