package workflow

import (
	"context"
	"errors"
	"fmt"
	"github.com/GroepOnline/Smart-load-orchestra/internal/bridge/policy"
	"go.yaml.in/yaml/v3"
	"strings"
)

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

func validateWorkflowBranchFilter(filter *workflowTriggerFilter, event policy.DirectTriggerEvent) error {
	if len(filter.branches) == 0 && len(filter.branchesIgnore) == 0 {
		return nil
	}
	branch, err := directEventBranch(event)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrWorkflowFilterBindingUnverified, err)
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

func validateWorkflowTagFilter(filter *workflowTriggerFilter, event policy.DirectTriggerEvent) error {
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

func validateWorkflowTypesFilter(filter *workflowTriggerFilter, event policy.DirectTriggerEvent) error {
	if event.Event != "pull_request" {
		if len(filter.types) != 0 {
			return fmt.Errorf("workflow types filter cannot be evaluated for source event %q", event.Event)
		}
		return nil
	}
	if len(filter.types) == 0 {
		if event.Action == policy.DiscoveryObservedAction {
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
	if event.Action == policy.DiscoveryObservedAction {
		return fmt.Errorf("%w: pull_request types filter requires exact activity provenance", ErrWorkflowFilterBindingUnverified)
	}
	if !exactStringIn(event.Action, filter.types) {
		return fmt.Errorf("workflow types filter does not include exact pull_request action %q", event.Action)
	}
	return nil
}

func directEventBranch(event policy.DirectTriggerEvent) (string, error) {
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

func resolveDirectChangedFiles(ctx context.Context, resolver policy.CommitTreeResolver, event policy.DirectTriggerEvent) ([]string, error) {
	if resolver == nil {
		return nil, policy.ErrTreeResolverMissing
	}
	owner, repo, err := policy.SplitGitHubRepo(event.Repo)
	if err != nil {
		return nil, err
	}
	switch event.Event {
	case "pull_request":
		if event.BaseSHA != "" {
			files, ok := resolver.(CompareCommitFileResolver)
			if !ok {
				return nil, errors.New("source resolver cannot compare exact pull_request changed files")
			}
			changed, _, err := files.CompareCommitFiles(ctx, owner, repo, event.BaseSHA, event.HeadSHA)
			return changed, err
		}
		if event.Action != policy.DiscoveryObservedAction {
			return nil, errors.New("pull_request paths filter binding requires exact base SHA provenance")
		}
		files, ok := resolver.(PullRequestFileResolver)
		if !ok {
			return nil, errors.New("source resolver cannot read exact pull_request changed files")
		}
		return files.ListPullRequestFiles(ctx, owner, repo, event.PullNumber)
	case "push":
		if !policy.ValidNonZeroBridgeGitSHA(event.Before) {
			return nil, errors.New("push paths filter binding requires exact non-zero before provenance")
		}
		files, ok := resolver.(CompareCommitFileResolver)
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
