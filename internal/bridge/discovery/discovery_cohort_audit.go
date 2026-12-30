package discovery

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	bridgepolicy "github.com/GroepOnline/Smart-load-orchestra/internal/bridge/policy"
	bridgeworkflow "github.com/GroepOnline/Smart-load-orchestra/internal/bridge/workflow"
	"io"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

const discoveryCohortAuditSchemaVersion = "1.0"

type discoveryCohortAuditReport struct {
	Kind                string                           `json:"kind"`
	SchemaVersion       string                           `json:"schema_version"`
	Scope               string                           `json:"scope"`
	DiscoveryObservedAt string                           `json:"discovery_observed_at"`
	Counts              discoveryCohortAuditCounts       `json:"counts"`
	Repositories        []discoveryCohortAuditRepository `json:"repositories"`
}

type discoveryCohortAuditCounts struct {
	Repositories             int `json:"repositories"`
	RepositoriesObserved     int `json:"repositories_observed"`
	RepositoriesIncomplete   int `json:"repositories_incomplete"`
	CandidatesSeen           int `json:"candidates_seen"`
	CandidatesBlocked        int `json:"candidates_blocked"`
	CandidatesAudited        int `json:"candidates_audited"`
	CandidatesUnverified     int `json:"candidates_unverified"`
	JobsSeen                 int `json:"jobs_seen"`
	JobsEventInapplicable    int `json:"jobs_event_inapplicable"`
	JobsCapabilityBlocked    int `json:"jobs_capability_blocked"`
	JobsPortableCandidates   int `json:"jobs_portable_candidates"`
	JobsBindingBlocked       int `json:"jobs_binding_blocked"`
	JobsResolutionUnverified int `json:"jobs_resolution_unverified"`
}

type discoveryCohortAuditRepository struct {
	Repository string                          `json:"repository"`
	Status     string                          `json:"status"`
	Visibility string                          `json:"visibility,omitempty"`
	Errors     []string                        `json:"errors,omitempty"`
	Candidates []discoveryCohortAuditCandidate `json:"candidates,omitempty"`
}

type discoveryCohortAuditCandidate struct {
	SourceType           string                    `json:"source_type"`
	Ref                  string                    `json:"ref"`
	PullNumber           int                       `json:"pull_number,omitempty"`
	HeadSHA              string                    `json:"head_sha"`
	TreeSHA              string                    `json:"tree_sha,omitempty"`
	ExecutionHeadSHA     string                    `json:"execution_head_sha,omitempty"`
	ExecutionTreeSHA     string                    `json:"execution_tree_sha,omitempty"`
	Status               string                    `json:"status"`
	Blocker              string                    `json:"blocker,omitempty"`
	ClassificationStatus string                    `json:"classification_status,omitempty"`
	SourceProvenanceID   string                    `json:"source_provenance_id,omitempty"`
	Jobs                 []discoveryCohortAuditJob `json:"jobs,omitempty"`
}

type discoveryCohortAuditJob struct {
	WorkflowPath          string                                          `json:"workflow_path"`
	JobID                 string                                          `json:"job_id"`
	Status                string                                          `json:"status"`
	Blocker               string                                          `json:"blocker,omitempty"`
	BlockerDetail         string                                          `json:"blocker_detail,omitempty"`
	FindingCodes          []string                                        `json:"finding_codes,omitempty"`
	Selectors             []bridgeworkflow.WorkflowClassificationSelector `json:"selectors,omitempty"`
	SelectorCommand       string                                          `json:"selector_command,omitempty"`
	RunStepCount          int                                             `json:"run_step_count,omitempty"`
	ExecutionTimeoutSec   *int64                                          `json:"execution_timeout_sec,omitempty"`
	CheckoutFetchDepth    *int64                                          `json:"checkout_fetch_depth,omitempty"`
	ToolchainRequirements []domain.ImpactToolchainRequirement             `json:"toolchain_requirements,omitempty"`
	SecondaryCheckouts    []domain.ImpactSecondaryCheckout                `json:"secondary_checkouts,omitempty"`
}

type discoveryCohortCachingResolver struct {
	delegate bridgepolicy.CommitTreeResolver
	trees    map[string]string
	parents  map[string][]string
	files    map[string]discoveryCohortResolverFile
}

type discoveryCohortResolverFile struct {
	content []byte
	blobSHA string
}

func newDiscoveryCohortCachingResolver(delegate bridgepolicy.CommitTreeResolver) *discoveryCohortCachingResolver {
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
	identityResolver, ok := r.delegate.(bridgeworkflow.RepositoryIdentityResolver)
	if !ok {
		return 0, "", bridgeworkflow.ErrRepositoryIdentityResolverMissing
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
	files, ok := r.delegate.(bridgeworkflow.PullRequestFileResolver)
	if !ok {
		return nil, errors.New("resolver does not expose authenticated pull request file evidence")
	}
	return files.ListPullRequestFiles(ctx, owner, repo, pullNumber)
}

func (r *discoveryCohortCachingResolver) CompareCommitFiles(ctx context.Context, owner, repo, beforeSHA, afterSHA string) ([]string, string, error) {
	files, ok := r.delegate.(bridgeworkflow.CompareCommitFileResolver)
	if !ok {
		return nil, "", errors.New("resolver does not expose authenticated compare file evidence")
	}
	return files.CompareCommitFiles(ctx, owner, repo, beforeSHA, afterSHA)
}

func parseSourceDiscoveryReportForAudit(data []byte) (*sourceDiscoveryReport, error) {
	if len(data) == 0 || len(data) > bridgepolicy.MaxDiscoveryReportBytes {
		return nil, errors.New("discovery report is empty or exceeds the bounded input size")
	}
	var report sourceDiscoveryReport
	dec := json.NewDecoder(bytes.NewReader(data))
	if err := dec.Decode(&report); err != nil {
		return nil, fmt.Errorf("decode discovery report: %w", err)
	}
	var trailing struct{}
	if err := dec.Decode(&trailing); !errors.Is(err, io.EOF) {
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
	if _, _, err := bridgepolicy.SplitGitHubRepo(repo.Repository); err != nil {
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
