package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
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

func decodePushDirectEvent(event *directTriggerEvent, probe *directTriggerProbe) error {
	event.Ref = probe.Ref
	if !exactNonEmptyContractString(event.Ref) || !strings.HasPrefix(event.Ref, "refs/heads/") {
		return errors.New("push ref must be exact refs/heads branch provenance")
	}
	if !domain.ValidFreshnessRef(event.Ref) {
		return errors.New("push ref must be a conservative exact refs/heads freshness ref")
	}
	event.FreshnessRef = event.Ref
	if probe.Forced == nil || probe.Deleted == nil {
		return errors.New("push forced/deleted boolean provenance is required")
	}
	event.Forced = *probe.Forced
	event.Deleted = *probe.Deleted
	if !validBridgeGitSHA(probe.Before) {
		return errors.New("push before SHA must be a lowercase 40-character hex SHA")
	}
	event.Before = probe.Before
	event.HeadSHA = probe.After
	if event.Deleted {
		if event.HeadSHA != strings.Repeat("0", 40) {
			return errors.New("deleted push after SHA must be exact zero provenance")
		}
		return nil
	}
	if !validNonZeroBridgeGitSHA(event.HeadSHA) {
		return errors.New("push after SHA must be a non-zero lowercase 40-character hex SHA")
	}
	if probe.HeadCommit == nil || !validNonZeroBridgeGitSHA(probe.HeadCommit.ID) || probe.HeadCommit.ID != event.HeadSHA {
		return errors.New("push head_commit.id must equal after for exact head provenance")
	}
	if !validNonZeroBridgeGitSHA(probe.HeadCommit.TreeID) {
		return errors.New("push head_commit.tree_id is required for exact tree provenance")
	}
	event.TreeSHA = probe.HeadCommit.TreeID
	return nil
}

// decodeMergeGroupDirectEvent validates the exact checks_requested/destroyed
// merge-queue provenance documented by GitHub. It deliberately does not infer
// which pull request or merge method produced the group: admission evidence is
// the immutable queue commit itself, while base_ref/head_ref consistency binds
// the queue branch to its target branch shape.
func decodeMergeGroupDirectEvent(event *directTriggerEvent, probe *directTriggerProbe) error {
	if probe.Action != "checks_requested" && probe.Action != "destroyed" {
		return errors.New("merge_group action must be exact checks_requested or destroyed provenance")
	}
	if probe.MergeGroup == nil {
		return errors.New("merge_group object is required")
	}
	group := probe.MergeGroup
	event.HeadSHA = group.HeadSHA
	if !validNonZeroBridgeGitSHA(event.HeadSHA) {
		return errors.New("merge_group head_sha must be a non-zero lowercase 40-character hex SHA")
	}
	if !validNonZeroBridgeGitSHA(group.HeadCommit.ID) || group.HeadCommit.ID != event.HeadSHA {
		return errors.New("merge_group head_commit.id must equal head_sha for exact head provenance")
	}
	if !validNonZeroBridgeGitSHA(group.HeadCommit.TreeID) {
		return errors.New("merge_group head_commit.tree_id is required for exact tree provenance")
	}
	event.TreeSHA = group.HeadCommit.TreeID
	event.BaseSHA = group.BaseSHA
	if !validNonZeroBridgeGitSHA(event.BaseSHA) {
		return errors.New("merge_group base_sha must be exact non-zero lowercase provenance")
	}
	if !exactNonEmptyContractString(group.BaseRef) || !strings.HasPrefix(group.BaseRef, "refs/heads/") || !domain.ValidFreshnessRef(group.BaseRef) {
		return errors.New("merge_group base_ref must be an exact refs/heads target branch ref")
	}
	baseBranch := strings.TrimPrefix(group.BaseRef, "refs/heads/")
	event.BaseRef = baseBranch
	event.Ref = group.HeadRef
	if !exactNonEmptyContractString(event.Ref) || !domain.ValidMergeGroupRef(event.Ref) {
		return errors.New("merge_group head_ref must be an exact gh-readonly-queue ref")
	}
	expectedPrefix := "refs/heads/gh-readonly-queue/" + baseBranch + "/pr-"
	if !strings.HasPrefix(event.Ref, expectedPrefix) {
		return errors.New("merge_group head_ref must exactly encode the payload base branch")
	}
	event.FreshnessRef = event.Ref
	return nil
}

func validateEditedBaseRetarget(event *directTriggerEvent, probe *directTriggerProbe) error {
	if probe.Action != "edited" {
		return nil
	}
	previousBaseRefValid := false
	if probe.Changes != nil && probe.Changes.Base != nil && probe.Changes.Base.Ref != nil {
		previousRef := probe.Changes.Base.Ref.From
		previousBaseRefValid = exactNonEmptyContractString(previousRef) && !strings.HasPrefix(previousRef, "refs/") && domain.ValidFreshnessRef("refs/heads/"+previousRef)
	}
	baseChangeValid := probe.Changes != nil && probe.Changes.Base != nil && probe.Changes.Base.Ref != nil && probe.Changes.Base.SHA != nil &&
		previousBaseRefValid && validNonZeroBridgeGitSHA(probe.Changes.Base.SHA.From)
	if probe.Changes != nil && probe.Changes.Base != nil && !baseChangeValid {
		return errors.New("pull_request edited base retarget requires exact nonzero previous base provenance")
	}
	event.BaseRetarget = baseChangeValid
	return nil
}

func validatePullRequestLifecycleConsistency(probe *directTriggerProbe) error {
	if probe.PullRequest.Draft == nil || probe.PullRequest.Merged == nil {
		return errors.New("pull_request draft/merged boolean provenance is required")
	}
	if probe.PullRequest.State != "open" && probe.PullRequest.State != "closed" {
		return errors.New("pull_request state must be exact open/closed provenance")
	}
	if probe.Action == "closed" {
		if probe.PullRequest.State != "closed" {
			return errors.New("pull_request closed action conflicts with open state")
		}
	} else if probe.Action != "edited" && probe.PullRequest.State != "open" {
		return errors.New("pull_request non-closed action conflicts with closed state")
	}
	if probe.Action == "ready_for_review" && *probe.PullRequest.Draft {
		return errors.New("pull_request ready_for_review action conflicts with draft state")
	}
	if probe.Action == "converted_to_draft" && !*probe.PullRequest.Draft {
		return errors.New("pull_request converted_to_draft action conflicts with non-draft state")
	}
	if *probe.PullRequest.Merged && probe.Action != "closed" {
		return errors.New("pull_request merged evidence conflicts with non-closed action")
	}
	return nil
}

func decodePullRequestDirectEvent(event *directTriggerEvent, probe *directTriggerProbe) error {
	if strings.TrimSpace(probe.Action) == "" || probe.Action != strings.TrimSpace(probe.Action) {
		return errors.New("pull_request action must be exact event provenance")
	}
	if err := validateEditedBaseRetarget(event, probe); err != nil {
		return err
	}
	if probe.PullRequest == nil {
		return errors.New("pull_request object is required")
	}
	if err := validatePullRequestLifecycleConsistency(probe); err != nil {
		return err
	}
	event.Draft = probe.PullRequest.Draft
	event.Merged = *probe.PullRequest.Merged
	if err := validatePullRequestHead(event, probe); err != nil {
		return err
	}
	return validatePullRequestNumber(event, probe)
}

func validatePullRequestHead(event *directTriggerEvent, probe *directTriggerProbe) error {
	event.Ref = probe.PullRequest.Head.Ref
	if !exactNonEmptyContractString(event.Ref) {
		return errors.New("pull_request head ref must be exact event provenance")
	}
	if strings.HasPrefix(event.Ref, "refs/") {
		return errors.New("pull_request head ref must be branch-name provenance, not a full git ref")
	}
	event.FreshnessRef = "refs/heads/" + event.Ref
	if !domain.ValidFreshnessRef(event.FreshnessRef) {
		return errors.New("pull_request head ref must form a conservative exact branch freshness ref")
	}
	event.HeadSHA = probe.PullRequest.Head.SHA
	if !validNonZeroBridgeGitSHA(event.HeadSHA) {
		return errors.New("pull_request head SHA must be a non-zero lowercase 40-character hex SHA")
	}
	if probe.PullRequest.Head.Repo == nil || probe.PullRequest.Head.Repo.FullName == "" {
		return errors.New("pull_request head repo is required")
	}
	if !strings.EqualFold(probe.PullRequest.Head.Repo.FullName, event.Repo) {
		return errors.New("pull_request head repo must match the target repository in the direct trigger scope")
	}
	headID, headVisibility, headPrivate, err := directRepositoryMetadata(probe.PullRequest.Head.Repo)
	if err != nil {
		return fmt.Errorf("pull_request head repository metadata invalid: %w", err)
	}
	if headID != event.RepositoryID || headVisibility != event.RepositoryVisibility || headPrivate != event.RepositoryPrivate {
		return errors.New("pull_request head repository metadata must match the target repository")
	}
	return validatePullRequestBase(event, probe)
}

func validatePullRequestBase(event *directTriggerEvent, probe *directTriggerProbe) error {
	event.BaseSHA = probe.PullRequest.Base.SHA
	if !validNonZeroBridgeGitSHA(event.BaseSHA) {
		return errors.New("pull_request base SHA must be exact non-zero lowercase provenance")
	}
	event.BaseRef = probe.PullRequest.Base.Ref
	if !exactNonEmptyContractString(event.BaseRef) || strings.HasPrefix(event.BaseRef, "refs/") {
		return errors.New("pull_request base ref must be exact branch-name provenance")
	}
	if !domain.ValidFreshnessRef("refs/heads/" + event.BaseRef) {
		return errors.New("pull_request base ref must form a conservative exact branch freshness ref")
	}
	if probe.PullRequest.Base.Repo == nil || probe.PullRequest.Base.Repo.FullName == "" {
		return errors.New("pull_request base repo is required")
	}
	if !strings.EqualFold(probe.PullRequest.Base.Repo.FullName, event.Repo) {
		return errors.New("pull_request base repo must match the target repository in the direct trigger scope")
	}
	baseID, baseVisibility, basePrivate, err := directRepositoryMetadata(probe.PullRequest.Base.Repo)
	if err != nil {
		return fmt.Errorf("pull_request base repository metadata invalid: %w", err)
	}
	if baseID != event.RepositoryID || baseVisibility != event.RepositoryVisibility || basePrivate != event.RepositoryPrivate {
		return errors.New("pull_request base repository metadata must match the target repository")
	}
	return nil
}

func validatePullRequestNumber(event *directTriggerEvent, probe *directTriggerProbe) error {
	if probe.Number <= 0 || probe.PullRequest.Number <= 0 {
		return errors.New("pull_request outer and nested numbers must be positive exact event provenance")
	}
	if probe.Number != probe.PullRequest.Number {
		return errors.New("pull_request root and object numbers conflict")
	}
	event.PullNumber = probe.Number
	return nil
}
