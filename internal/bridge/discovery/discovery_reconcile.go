package discovery

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	bridgedirect "github.com/GroepOnline/Smart-load-orchestra/internal/bridge/direct"
	"io"
	"slices"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/httpclient"
)

type discoveryReconciliationItem struct {
	JobID        string `json:"job_id"`
	RepositoryID int64  `json:"repository_id"`
	PullNumber   int    `json:"pull_number"`
	Reason       string `json:"reason"`
	Result       string `json:"result"`
}

// discoveryReconciliationReport is exact evidence for polling lifecycle
// reconciliation. Cancellation is limited to jobs whose positive repository id
// exactly matches a repository completely observed in the fresh discovery
// report. Legacy or contradictory identity is evidence, never cancellation
// authorization.
type discoveryReconciliationReport struct {
	Scanned         int                           `json:"scanned"`
	Considered      int                           `json:"considered"`
	Matched         int                           `json:"matched"`
	Cancelled       int                           `json:"cancelled"`
	AlreadyInactive int                           `json:"already_inactive"`
	Ambiguous       int                           `json:"ambiguous"`
	JobIDs          []string                      `json:"job_ids,omitempty"`
	AmbiguousJobIDs []string                      `json:"ambiguous_job_ids,omitempty"`
	Items           []discoveryReconciliationItem `json:"items,omitempty"`
	Error           string                        `json:"error,omitempty"`
}

type discoveryPullCoverage struct {
	repository   sourceDiscoveryRepository
	openNonDraft map[int]bool
	draft        map[int]bool
}

func discoveryPullRequestCoverage(report *sourceDiscoveryReport) map[int64]discoveryPullCoverage {
	coverage := map[int64]discoveryPullCoverage{}
	for _, repo := range report.Repositories {
		if repo.Status != "OBSERVED" {
			continue
		}
		entry := discoveryPullCoverage{
			repository:   repo,
			openNonDraft: map[int]bool{},
			draft:        map[int]bool{},
		}
		for _, candidate := range repo.Candidates {
			if candidate.SourceType != "pull_request" || candidate.Draft == nil {
				continue
			}
			if *candidate.Draft {
				entry.draft[candidate.PullNumber] = true
			} else {
				entry.openNonDraft[candidate.PullNumber] = true
			}
		}
		coverage[repo.RepositoryID] = entry
	}
	return coverage
}

func activeDiscoveryPullJob(job domain.Job) bool {
	return bridgedirect.DirectJobCancellationActive(job.State) &&
		job.Impact != nil &&
		job.Impact.SourceEvent != nil &&
		job.Impact.SourceEvent.EventType == "pull_request" &&
		job.Impact.SourceEvent.PullNumber > 0
}

func discoveryCoverageForJob(job domain.Job, coverage map[int64]discoveryPullCoverage) (discoveryPullCoverage, bool, bool) {
	for id, entry := range coverage {
		if job.Impact.RepositoryID > 0 && job.Impact.RepositoryID == id {
			return entry, true, false
		}
	}
	for _, entry := range coverage {
		if strings.EqualFold(job.Impact.Repo, entry.repository.Repository) {
			return discoveryPullCoverage{}, false, true
		}
	}
	return discoveryPullCoverage{}, false, false
}

func discoveryCancellationIdempotencyKey(command string, report *sourceDiscoveryReport) (string, error) {
	raw, err := json.Marshal(report)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	return command + ":" + report.ObservedAt + ":" + hex.EncodeToString(sum[:]), nil
}

type discoveryInvalidationMatch struct {
	job    domain.Job
	reason string
}

type discoveryPullIdentity struct {
	repositoryID int64
	pullNumber   int
}

func collectDiscoveryInvalidationMatches(jobs []domain.Job, coverage map[int64]discoveryPullCoverage, out *discoveryReconciliationReport) []discoveryInvalidationMatch {
	var matches []discoveryInvalidationMatch
	ambiguousIDs := map[string]bool{}
	for _, job := range jobs {
		if !activeDiscoveryPullJob(job) {
			continue
		}
		entry, exact, ambiguous := discoveryCoverageForJob(job, coverage)
		if ambiguous {
			if !ambiguousIDs[job.ID] {
				out.Ambiguous++
				ambiguousIDs[job.ID] = true
				out.AmbiguousJobIDs = append(out.AmbiguousJobIDs, job.ID)
			}
			continue
		}
		if !exact {
			continue
		}
		out.Considered++
		pullNumber := job.Impact.SourceEvent.PullNumber
		if entry.openNonDraft[pullNumber] {
			continue
		}
		reason := "absent_from_complete_discovery"
		if entry.draft[pullNumber] {
			reason = "draft_in_complete_discovery"
		}
		matches = append(matches, discoveryInvalidationMatch{job: job, reason: reason})
	}
	slices.SortFunc(matches, func(a, b discoveryInvalidationMatch) int {
		return cmp.Compare(a.job.ID, b.job.ID)
	})
	return matches
}

func groupDiscoveryInvalidationMatches(matches []discoveryInvalidationMatch) ([]discoveryPullIdentity, map[discoveryPullIdentity][]discoveryInvalidationMatch) {
	groups := map[discoveryPullIdentity][]discoveryInvalidationMatch{}
	for _, match := range matches {
		identity := discoveryPullIdentity{repositoryID: match.job.Impact.RepositoryID, pullNumber: match.job.Impact.SourceEvent.PullNumber}
		groups[identity] = append(groups[identity], match)
	}
	identities := make([]discoveryPullIdentity, 0, len(groups))
	for identity := range groups {
		identities = append(identities, identity)
	}
	slices.SortFunc(identities, func(a, b discoveryPullIdentity) int {
		return cmp.Or(
			cmp.Compare(a.repositoryID, b.repositoryID),
			cmp.Compare(a.pullNumber, b.pullNumber),
		)
	})
	return identities, groups
}

func reconcileDiscoveryPullIdentity(ctx context.Context, command, postTarget, idempotencyKey string, identity discoveryPullIdentity, group []discoveryInvalidationMatch, client *httpclient.Client, stderr io.Writer) ([]discoveryReconciliationItem, []string, int, error) {
	ordered, err := bridgedirect.CancelPullRequestJobsThroughControl(ctx, command, postTarget, identity.repositoryID, identity.pullNumber, idempotencyKey, client, stderr)
	if err != nil {
		return nil, nil, 0, err
	}
	orderedCancelled := map[string]bool{}
	for _, id := range ordered.JobIDs {
		orderedCancelled[id] = true
	}
	initialIDs := map[string]bool{}
	items := make([]discoveryReconciliationItem, 0, len(group)+len(ordered.JobIDs))
	alreadyInactive := 0
	for _, match := range group {
		candidate := match.job
		initialIDs[candidate.ID] = true
		item := discoveryReconciliationItem{
			JobID:        candidate.ID,
			RepositoryID: candidate.Impact.RepositoryID,
			PullNumber:   candidate.Impact.SourceEvent.PullNumber,
			Reason:       match.reason,
		}
		if orderedCancelled[candidate.ID] {
			item.Result = "cancelled"
		} else {
			item.Result = "already_inactive"
			alreadyInactive++
		}
		items = append(items, item)
	}
	extraIDs := make([]string, 0)
	for _, id := range ordered.JobIDs {
		if !initialIDs[id] {
			extraIDs = append(extraIDs, id)
		}
	}
	slices.Sort(extraIDs)
	for _, id := range extraIDs {
		items = append(items, discoveryReconciliationItem{
			JobID:        id,
			RepositoryID: identity.repositoryID,
			PullNumber:   identity.pullNumber,
			Reason:       group[0].reason,
			Result:       "cancelled",
		})
	}
	return items, ordered.JobIDs, alreadyInactive, nil
}

func reconcileDiscoveryPullRequestJobsInner(ctx context.Context, command string, report *sourceDiscoveryReport, postTarget string, client *httpclient.Client, stderr io.Writer) (discoveryReconciliationReport, error) {
	var out discoveryReconciliationReport
	if report == nil {
		return out, errors.New("polling reconciliation requires a validated discovery report")
	}
	jobsEndpoint, err := bridgedirect.ControlJobsEndpoint(postTarget)
	if err != nil {
		return out, err
	}
	coverage := discoveryPullRequestCoverage(report)
	jobs, scanned, err := bridgedirect.ListControlJobs(ctx, command, jobsEndpoint, client, stderr)
	if err != nil {
		return out, err
	}
	out.Scanned = scanned
	matches := collectDiscoveryInvalidationMatches(jobs, coverage, &out)
	slices.Sort(out.AmbiguousJobIDs)
	identities, groups := groupDiscoveryInvalidationMatches(matches)
	idempotencyKey, err := discoveryCancellationIdempotencyKey(command, report)
	if err != nil {
		return out, err
	}
	cancelledIDs := map[string]bool{}
	matchedIDs := map[string]bool{}
	for _, identity := range identities {
		group := groups[identity]
		for _, match := range group {
			matchedIDs[match.job.ID] = true
		}
		items, orderedCancelled, alreadyInactive, err := reconcileDiscoveryPullIdentity(ctx, command, postTarget, idempotencyKey, identity, group, client, stderr)
		if err != nil {
			return out, err
		}
		out.Items = append(out.Items, items...)
		out.AlreadyInactive += alreadyInactive
		for _, id := range orderedCancelled {
			cancelledIDs[id] = true
			matchedIDs[id] = true
		}
	}
	out.Matched = len(matchedIDs)
	out.Cancelled = len(cancelledIDs)
	out.JobIDs = make([]string, 0, len(cancelledIDs))
	for id := range cancelledIDs {
		out.JobIDs = append(out.JobIDs, id)
	}
	slices.Sort(out.JobIDs)
	return out, nil
}

func reconcileDiscoveryPullRequestJobs(ctx context.Context, command string, report *sourceDiscoveryReport, postTarget string, client *httpclient.Client, stderr io.Writer) (discoveryReconciliationReport, error) {
	out, err := reconcileDiscoveryPullRequestJobsInner(ctx, command, report, postTarget, client, stderr)
	if err != nil {
		out.Error = err.Error()
	}
	return out, err
}
