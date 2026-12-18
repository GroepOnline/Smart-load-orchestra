package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
)

const directEvidenceScopeArtifactCacheFreeLocal = "artifact_cache_free_local"

// directTriggerEvent is the verified source-event identity used for the
// private/internal-repo migration path. Unlike workflow_job admission, every
// field that becomes canonical impact evidence comes from a signed event or an
// authenticated commit-tree resolution; absence is fail-closed.
type directTriggerEvent struct {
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

type directTriggerProbe struct {
	Action  string `json:"action"`
	Number  int    `json:"number"`
	Changes *struct {
		Base *struct {
			Ref *struct {
				From string `json:"from"`
			} `json:"ref"`
			SHA *struct {
				From string `json:"from"`
			} `json:"sha"`
		} `json:"base"`
	} `json:"changes"`
	Ref        string             `json:"ref"`
	Before     string             `json:"before"`
	After      string             `json:"after"`
	Forced     *bool              `json:"forced"`
	Deleted    *bool              `json:"deleted"`
	Repository *webhookRepository `json:"repository"`
	HeadCommit *struct {
		ID     string `json:"id"`
		TreeID string `json:"tree_id"`
	} `json:"head_commit"`
	PullRequest *struct {
		Number int    `json:"number"`
		State  string `json:"state"`
		Draft  *bool  `json:"draft"`
		Merged *bool  `json:"merged"`
		Head   struct {
			SHA  string             `json:"sha"`
			Ref  string             `json:"ref"`
			Repo *webhookRepository `json:"repo"`
		} `json:"head"`
		Base struct {
			SHA  string             `json:"sha"`
			Ref  string             `json:"ref"`
			Repo *webhookRepository `json:"repo"`
		} `json:"base"`
	} `json:"pull_request"`
	MergeGroup *struct {
		HeadSHA    string `json:"head_sha"`
		HeadRef    string `json:"head_ref"`
		BaseSHA    string `json:"base_sha"`
		BaseRef    string `json:"base_ref"`
		HeadCommit struct {
			ID     string `json:"id"`
			TreeID string `json:"tree_id"`
		} `json:"head_commit"`
	} `json:"merge_group"`
}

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

func (event directTriggerEvent) executionHeadSHA() string {
	if event.Event == "pull_request" {
		return event.MergeSHA
	}
	return event.HeadSHA
}

func (event directTriggerEvent) executionTreeSHA() string {
	if event.Event == "pull_request" {
		return event.MergeTreeSHA
	}
	return event.TreeSHA
}

func exactNonEmptyContractString(value string) bool {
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

func splitGitHubRepo(fullName string) (string, string, error) {
	parts := strings.Split(fullName, "/")
	if len(fullName) > 256 || len(parts) != 2 || !exactGitHubRepoPart(parts[0]) || !exactGitHubRepoPart(parts[1]) {
		return "", "", errors.New("repository must use exact OWNER/REPO source identity")
	}
	return parts[0], parts[1], nil
}

func validNonZeroBridgeGitSHA(value string) bool {
	return validBridgeGitSHA(value) && value != strings.Repeat("0", 40)
}

func supportedDirectPullRequestAction(action string) bool {
	switch action {
	case "opened", "reopened", "synchronize", "ready_for_review", "edited", "converted_to_draft", "closed":
		return true
	default:
		return false
	}
}

func directPullRequestLifecycleKind(event directTriggerEvent) string {
	if event.Action == discoveryObservedAction {
		return "admission"
	}
	if event.Event != "pull_request" {
		return ""
	}
	switch event.Action {
	case "opened", "reopened", "synchronize", "ready_for_review":
		return "admission"
	case "edited":
		if event.BaseRetarget {
			return "admission"
		}
		return "ignored"
	case "converted_to_draft", "closed":
		return "cancellation"
	default:
		return "ignored"
	}
}

func directRepositoryMetadata(repo *webhookRepository) (int64, string, bool, error) {
	if repo.ID <= 0 {
		return 0, "", false, errors.New("repository.id must be positive exact repository provenance")
	}
	switch repo.Visibility {
	case "public", "private", "internal":
	default:
		return 0, "", false, errors.New("repository.visibility must be exact public/private/internal provenance")
	}
	if repo.Private == nil {
		return 0, "", false, errors.New("repository.private boolean provenance is required")
	}
	if (repo.Visibility == "public") == *repo.Private {
		return 0, "", false, errors.New("repository.visibility and repository.private are internally inconsistent")
	}
	return repo.ID, repo.Visibility, *repo.Private, nil
}

func (event *directTriggerEvent) setRepositoryMetadata(repo *webhookRepository) error {
	id, visibility, private, err := directRepositoryMetadata(repo)
	if err != nil {
		return err
	}
	event.RepositoryID = id
	event.RepositoryVisibility = visibility
	event.RepositoryPrivate = private
	return nil
}

// decodeDirectTriggerEvent extracts exact source provenance from one already
// HMAC-verified push, pull_request or merge_group payload. It deliberately does
// not infer a tree for pull_request or merge-queue composition semantics:
// those require the authenticated resolver path.
func decodeDirectTriggerEvent(eventType string, data []byte, deliveryID string) (directTriggerEvent, error) {
	event := directTriggerEvent{Event: eventType, DeliveryID: strings.TrimSpace(deliveryID)}
	if eventType != "push" && eventType != "pull_request" && eventType != "merge_group" {
		return event, fmt.Errorf("unsupported direct trigger event %q", eventType)
	}
	if event.DeliveryID == "" {
		return event, errors.New("delivery id is required")
	}
	if !githubDeliveryUUIDPattern.MatchString(event.DeliveryID) {
		return event, errors.New("delivery id must be exact lowercase GitHub delivery UUID provenance")
	}
	var probe directTriggerProbe
	if err := json.Unmarshal(data, &probe); err != nil {
		return event, fmt.Errorf("parse direct trigger payload: %w", err)
	}
	if probe.Repository == nil || probe.Repository.FullName == "" {
		return event, errors.New("repository.full_name is required")
	}
	if _, _, err := splitGitHubRepo(probe.Repository.FullName); err != nil {
		return event, err
	}
	event.Repo = probe.Repository.FullName
	if err := event.setRepositoryMetadata(probe.Repository); err != nil {
		return event, err
	}
	event.Action = probe.Action

	var err error
	switch eventType {
	case "push":
		err = decodePushDirectEvent(&event, &probe)
	case "pull_request":
		err = decodePullRequestDirectEvent(&event, &probe)
	default:
		err = decodeMergeGroupDirectEvent(&event, &probe)
	}
	return event, err
}
