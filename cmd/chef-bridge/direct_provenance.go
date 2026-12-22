package main

import (
	"context"
	"errors"
	"fmt"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

type commitTreeResolver interface {
	GetCommitTree(ctx context.Context, owner, repo, commitSHA string) (string, error)
	GetCommitParents(ctx context.Context, owner, repo, commitSHA string) ([]string, error)
	GetRefHead(ctx context.Context, owner, repo, ref string) (string, error)
	GetFileContent(ctx context.Context, owner, repo, filePath, commitSHA string) ([]byte, string, error)
}

var (
	errTreeResolverMissing  = errors.New("direct source admission requires a configured GitHub source resolver")
	errStaleSourceHead      = errors.New("direct source event head is not the current ref head")
	errMergeRefMissing      = errors.New("direct pull_request merge ref is missing or unreadable")
	errMergeGroupRefMissing = errors.New("direct merge_group queue ref is missing or unreadable")
)

func resolveDirectTree(ctx context.Context, event *directTriggerEvent, resolver commitTreeResolver) error {
	if resolver == nil {
		return errTreeResolverMissing
	}
	switch event.Event {
	case "pull_request":
		return resolvePullRequestMergeTree(ctx, event, resolver)
	case "merge_group":
		return resolveMergeGroupTree(ctx, event, resolver)
	default:
		return resolvePushDirectTree(ctx, event, resolver)
	}
}

func resolvePushDirectTree(ctx context.Context, event *directTriggerEvent, resolver commitTreeResolver) error {
	owner, repo, err := splitGitHubRepo(event.Repo)
	if err != nil {
		return err
	}
	if event.FreshnessRef == "" {
		return errors.New("direct source freshness ref is required for admission-time head readback")
	}
	current, err := resolver.GetRefHead(ctx, owner, repo, event.FreshnessRef)
	if err != nil {
		return fmt.Errorf("resolve current source ref head: %w", err)
	}
	if current != event.HeadSHA {
		return fmt.Errorf("%w: %s points to %s, not event head %s", errStaleSourceHead, event.FreshnessRef, current, event.HeadSHA)
	}
	tree, err := resolver.GetCommitTree(ctx, owner, repo, event.HeadSHA)
	if err != nil {
		return fmt.Errorf("resolve exact commit tree: %w", err)
	}
	if event.TreeSHA != "" && event.TreeSHA != tree {
		return fmt.Errorf("source-carried tree %s does not match authenticated readback tree %s", event.TreeSHA, tree)
	}
	event.TreeSHA = tree
	return nil
}

// resolvePullRequestMergeTree binds the signed candidate/base provenance to
// the exact immutable merge commit GitHub exposes for pull_request execution.
// GitHub uses the workflow file and checkout at refs/pull/<n>/merge, not the
// candidate branch head. The merge commit is accepted only when its immutable
// parents are exactly [base SHA, candidate head SHA]; a moved or missing merge
// ref therefore fails closed instead of approximating candidate execution.
func resolvePullRequestMergeTree(ctx context.Context, event *directTriggerEvent, resolver commitTreeResolver) error {
	owner, repo, err := splitGitHubRepo(event.Repo)
	if err != nil {
		return err
	}
	if event.PullNumber <= 0 || !validNonZeroBridgeGitSHA(event.HeadSHA) || !validNonZeroBridgeGitSHA(event.BaseSHA) {
		return errors.New("pull_request merge resolution requires exact positive pull number and non-zero base/head provenance")
	}
	mergeRef := "refs/pull/" + fmt.Sprintf("%d", event.PullNumber) + "/merge"
	if !domain.ValidPullMergeRef(mergeRef) {
		return errors.New("pull_request merge resolution produced an invalid merge ref")
	}
	mergeSHA, err := resolver.GetRefHead(ctx, owner, repo, mergeRef)
	if err != nil {
		return fmt.Errorf("%w: resolve %s: %v", errMergeRefMissing, mergeRef, err)
	}
	parents, err := resolver.GetCommitParents(ctx, owner, repo, mergeSHA)
	if err != nil {
		return fmt.Errorf("resolve exact pull_request merge commit parents: %w", err)
	}
	if len(parents) != 2 || parents[0] != event.BaseSHA || parents[1] != event.HeadSHA {
		return fmt.Errorf("%w: %s commit %s parents do not exactly bind base %s and candidate head %s", errStaleSourceHead, mergeRef, mergeSHA, event.BaseSHA, event.HeadSHA)
	}
	tree, err := resolver.GetCommitTree(ctx, owner, repo, mergeSHA)
	if err != nil {
		return fmt.Errorf("resolve exact pull_request merge commit tree: %w", err)
	}
	event.MergeSHA = mergeSHA
	event.MergeTreeSHA = tree
	event.MergeRef = mergeRef
	event.FreshnessRef = mergeRef
	return nil
}

// resolveMergeGroupTree binds signed merge-queue provenance to the immutable
// queue commit. The temporary queue ref must still point at the signed head at
// admission time, the authenticated commit must have the payload base SHA as
// its first parent because GitHub defines base_sha as the merge group's parent
// commit, and the authenticated tree must equal the signed tree. Additional
// queue composition parents are not interpreted as per-pull-request evidence.
func resolveMergeGroupTree(ctx context.Context, event *directTriggerEvent, resolver commitTreeResolver) error {
	owner, repo, err := splitGitHubRepo(event.Repo)
	if err != nil {
		return err
	}
	if !domain.ValidMergeGroupRef(event.FreshnessRef) || event.FreshnessRef != event.Ref {
		return errors.New("merge_group resolution requires exact queue-ref freshness provenance")
	}
	current, err := resolver.GetRefHead(ctx, owner, repo, event.FreshnessRef)
	if err != nil {
		return fmt.Errorf("%w: resolve %s: %v", errMergeGroupRefMissing, event.FreshnessRef, err)
	}
	if current != event.HeadSHA {
		return fmt.Errorf("%w: %s points to %s, not event head %s", errStaleSourceHead, event.FreshnessRef, current, event.HeadSHA)
	}
	parents, err := resolver.GetCommitParents(ctx, owner, repo, event.HeadSHA)
	if err != nil {
		return fmt.Errorf("resolve exact merge_group commit parents: %w", err)
	}
	if len(parents) == 0 || parents[0] != event.BaseSHA {
		return fmt.Errorf("%w: merge_group commit %s first parent does not exactly bind payload parent %s", errStaleSourceHead, event.HeadSHA, event.BaseSHA)
	}
	tree, err := resolver.GetCommitTree(ctx, owner, repo, event.HeadSHA)
	if err != nil {
		return fmt.Errorf("resolve exact merge_group commit tree: %w", err)
	}
	if event.TreeSHA != tree {
		return fmt.Errorf("merge_group source-carried tree %s does not match authenticated readback tree %s", event.TreeSHA, tree)
	}
	return nil
}

func directProvenanceFailureReason(err error) string {
	switch {
	case errors.Is(err, errTreeResolverMissing):
		return "tree_resolver_missing"
	case errors.Is(err, errStaleSourceHead):
		return "stale_source_head"
	case errors.Is(err, errMergeRefMissing):
		return "merge_ref_missing"
	case errors.Is(err, errMergeGroupRefMissing):
		return "merge_group_ref_missing"
	default:
		return "source_provenance_missing"
	}
}
