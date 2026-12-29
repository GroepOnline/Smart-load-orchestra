package policy

import (
	"context"
	"errors"
	"strings"
)

const (
	// DirectEvidenceScopeArtifactCacheFreeLocal identifies artifact/cache-free local evidence runs.
	DirectEvidenceScopeArtifactCacheFreeLocal = "artifact_cache_free_local"
	// DiscoveryObservedAction is the synthetic action used for read-only discovery observations.
	DiscoveryObservedAction = "observed"
	// MaxDiscoveryReportBytes caps source discovery report and queue envelope sizes.
	MaxDiscoveryReportBytes = 8 << 20
)

// ErrTreeResolverMissing is returned when direct source admission lacks a GitHub source resolver.
var ErrTreeResolverMissing = errors.New("direct source admission requires a configured GitHub source resolver")

// CommitTreeResolver resolves immutable GitHub commit trees, parents, refs, and file contents.
type CommitTreeResolver interface {
	GetCommitTree(ctx context.Context, owner, repo, commitSHA string) (string, error)
	GetCommitParents(ctx context.Context, owner, repo, commitSHA string) ([]string, error)
	GetRefHead(ctx context.Context, owner, repo, ref string) (string, error)
	GetFileContent(ctx context.Context, owner, repo, filePath, commitSHA string) ([]byte, string, error)
}

// DirectTriggerEvent is the verified source-event identity used for the
// private/internal-repo migration path. Unlike workflow_job admission, every
// field that becomes canonical impact evidence comes from a signed event or an
// authenticated commit-tree resolution; absence is fail-closed.
type DirectTriggerEvent struct {
	Event                string
	Action               string
	Repo                 string
	RepositoryID         int64
	RepositoryVisibility string
	RepositoryPrivate    bool
	DeliveryID           string
	Ref                  string
	BaseRef              string
	BaseSHA              string
	Before               string
	HeadSHA              string
	TreeSHA              string
	Forced               bool
	Deleted              bool
	Merged               bool
	MergeSHA             string
	MergeTreeSHA         string
	MergeRef             string
	FreshnessRef         string
	PullNumber           int
	Draft                *bool
	BaseRetarget         bool
}

// ExecutionHeadSHA returns the immutable commit SHA executed for the event.
func (event DirectTriggerEvent) ExecutionHeadSHA() string {
	if event.Event == "pull_request" {
		return event.MergeSHA
	}
	return event.HeadSHA
}

// ExecutionTreeSHA returns the immutable Git tree SHA executed for the event.
func (event DirectTriggerEvent) ExecutionTreeSHA() string {
	if event.Event == "pull_request" {
		return event.MergeTreeSHA
	}
	return event.TreeSHA
}

// ExactNonEmptyContractString reports whether value is non-empty without surrounding whitespace.
func ExactNonEmptyContractString(value string) bool {
	return value != "" && strings.TrimSpace(value) == value
}

func exactGitHubRepoPart(value string) bool {
	if value == "" {
		return false
	}
	for _, r := range value {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '_' || r == '.' || r == '-' {
			continue
		}
		return false
	}
	return true
}

// SplitGitHubRepo splits an exact OWNER/REPO repository name.
func SplitGitHubRepo(fullName string) (string, string, error) {
	parts := strings.Split(fullName, "/")
	if len(fullName) > 256 || len(parts) != 2 || !exactGitHubRepoPart(parts[0]) || !exactGitHubRepoPart(parts[1]) {
		return "", "", errors.New("repository must use exact OWNER/REPO source identity")
	}
	return parts[0], parts[1], nil
}

// ValidNonZeroBridgeGitSHA reports whether value is a 40-char lowercase non-zero Git SHA.
func ValidNonZeroBridgeGitSHA(value string) bool {
	return ValidBridgeGitSHA(value) && value != strings.Repeat("0", 40)
}

// StableRunIdentity reports whether a webhook job carries a complete GitHub run/job/attempt identity.
func StableRunIdentity(job WebhookJob) bool {
	return job.RunID > 0 && job.RunAttempt > 0 && job.WorkflowJobID > 0
}
