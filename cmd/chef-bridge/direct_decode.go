package main

import (
	"errors"
	"fmt"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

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
