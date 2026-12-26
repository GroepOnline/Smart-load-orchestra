package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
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

func parseSourceDiscoveryReportForAudit(data []byte) (*sourceDiscoveryReport, error) {
	if len(data) == 0 || len(data) > maxDiscoveryReportBytes {
		return nil, errors.New("discovery report is empty or exceeds the bounded input size")
	}
	var report sourceDiscoveryReport
	dec := json.NewDecoder(bytes.NewReader(data))
	if err := dec.Decode(&report); err != nil {
		return nil, fmt.Errorf("decode discovery report: %w", err)
	}
	var trailing struct{}
	if err := dec.Decode(&trailing); err != io.EOF {
		if err == nil {
			return nil, errors.New("discovery report has trailing data")
		}
		return nil, fmt.Errorf("decode discovery report trailer: %w", err)
	}
	if err := validateDiscoveryReportEnvelope(&report); err != nil {
		return nil, err
	}
	seenRepositories := map[string]bool{}
	for _, repo := range report.Repositories {
		repoKey := strings.ToLower(repo.Repository)
		if seenRepositories[repoKey] {
			return nil, fmt.Errorf("discovery repository %s is duplicated", repo.Repository)
		}
		seenRepositories[repoKey] = true
		if err := validateDiscoveryRepositoryForAudit(repo); err != nil {
			return nil, err
		}
	}
	return &report, nil
}

func validateDiscoveryRepositoryForAudit(repo sourceDiscoveryRepository) error {
	if _, _, err := splitGitHubRepo(repo.Repository); err != nil {
		return fmt.Errorf("discovery repository %q is not canonical owner/repo: %w", repo.Repository, err)
	}
	switch repo.Status {
	case "OBSERVED", "SKIPPED_ARCHIVED", "OUT_OF_SCOPE_PUBLIC_OR_UNKNOWN_VISIBILITY", "UNKNOWN", "PARTIAL":
	default:
		return fmt.Errorf("discovery repository %s has unknown status %q", repo.Repository, repo.Status)
	}
	if repo.Status == "OBSERVED" || repo.Status == "PARTIAL" {
		if repo.Visibility != "private" && repo.Visibility != "internal" {
			return fmt.Errorf("discovery repository %s observed visibility %q is outside the private/internal scope", repo.Repository, repo.Visibility)
		}
		if repo.Private == nil {
			return fmt.Errorf("discovery repository %s observed private metadata is missing", repo.Repository)
		}
	}
	for _, candidate := range repo.Candidates {
		if err := validateDiscoveryCandidate(repo, candidate); err != nil {
			return fmt.Errorf("discovery candidate %s %s: %w", repo.Repository, candidate.HeadSHA, err)
		}
	}
	return nil
}

func loadSourceDiscoveryReportForAudit(path string, stdin io.Reader) (*sourceDiscoveryReport, error) {
	var reader io.Reader
	if path == "-" {
		reader = stdin
	} else {
		file, err := os.Open(path)
		if err != nil {
			return nil, err
		}
		defer func() { _ = file.Close() }()
		reader = file
	}
	data, err := io.ReadAll(io.LimitReader(reader, maxDiscoveryReportBytes+1))
	if err != nil {
		return nil, err
	}
	return parseSourceDiscoveryReportForAudit(data)
}
