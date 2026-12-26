package main

import (
	"context"
	"errors"
	"strings"
)

type discoveryCohortCachingResolver struct {
	delegate commitTreeResolver
	trees    map[string]string
	parents  map[string][]string
	files    map[string]discoveryCohortResolverFile
}

type discoveryCohortResolverFile struct {
	content []byte
	blobSHA string
}

func newDiscoveryCohortCachingResolver(delegate commitTreeResolver) *discoveryCohortCachingResolver {
	return &discoveryCohortCachingResolver{
		delegate: delegate,
		trees:    map[string]string{},
		parents:  map[string][]string{},
		files:    map[string]discoveryCohortResolverFile{},
	}
}

func discoveryCohortResolverKey(parts ...string) string {
	return strings.Join(parts, "|")
}

func (r *discoveryCohortCachingResolver) GetRepositoryIdentity(ctx context.Context, owner, repo string) (int64, string, error) {
	identityResolver, ok := r.delegate.(repositoryIdentityResolver)
	if !ok {
		return 0, "", errRepositoryIdentityResolverMissing
	}
	return identityResolver.GetRepositoryIdentity(ctx, owner, repo)
}

func (r *discoveryCohortCachingResolver) GetCommitTree(ctx context.Context, owner, repo, commitSHA string) (string, error) {
	key := discoveryCohortResolverKey("tree", owner, repo, commitSHA)
	if tree, ok := r.trees[key]; ok {
		return tree, nil
	}
	tree, err := r.delegate.GetCommitTree(ctx, owner, repo, commitSHA)
	if err == nil {
		r.trees[key] = tree
	}
	return tree, err
}

func (r *discoveryCohortCachingResolver) GetCommitParents(ctx context.Context, owner, repo, commitSHA string) ([]string, error) {
	key := discoveryCohortResolverKey("parents", owner, repo, commitSHA)
	if parents, ok := r.parents[key]; ok {
		return append([]string(nil), parents...), nil
	}
	parents, err := r.delegate.GetCommitParents(ctx, owner, repo, commitSHA)
	if err == nil {
		r.parents[key] = append([]string(nil), parents...)
	}
	return parents, err
}

func (r *discoveryCohortCachingResolver) GetRefHead(ctx context.Context, owner, repo, ref string) (string, error) {
	return r.delegate.GetRefHead(ctx, owner, repo, ref)
}

func (r *discoveryCohortCachingResolver) GetFileContent(ctx context.Context, owner, repo, filePath, commitSHA string) ([]byte, string, error) {
	key := discoveryCohortResolverKey("file", owner, repo, filePath, commitSHA)
	if file, ok := r.files[key]; ok {
		return append([]byte(nil), file.content...), file.blobSHA, nil
	}
	content, blobSHA, err := r.delegate.GetFileContent(ctx, owner, repo, filePath, commitSHA)
	if err == nil {
		r.files[key] = discoveryCohortResolverFile{content: append([]byte(nil), content...), blobSHA: blobSHA}
	}
	return content, blobSHA, err
}

func (r *discoveryCohortCachingResolver) ListPullRequestFiles(ctx context.Context, owner, repo string, pullNumber int) ([]string, error) {
	files, ok := r.delegate.(pullRequestFileResolver)
	if !ok {
		return nil, errors.New("resolver does not expose authenticated pull request file evidence")
	}
	return files.ListPullRequestFiles(ctx, owner, repo, pullNumber)
}

func (r *discoveryCohortCachingResolver) CompareCommitFiles(ctx context.Context, owner, repo, beforeSHA, afterSHA string) ([]string, string, error) {
	files, ok := r.delegate.(compareCommitFileResolver)
	if !ok {
		return nil, "", errors.New("resolver does not expose authenticated compare file evidence")
	}
	return files.CompareCommitFiles(ctx, owner, repo, beforeSHA, afterSHA)
}
