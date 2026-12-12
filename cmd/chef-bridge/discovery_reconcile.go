package main

import (
	"context"
	"errors"
	"io"
	"sort"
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
	return directJobCancellationActive(job.State) &&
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

func reconcileDiscoveryPullRequestJobsInner(ctx context.Context, command string, report *sourceDiscoveryReport, postTarget string, client *httpclient.Client, stderr io.Writer) (discoveryReconciliationReport, error) {
	var out discoveryReconciliationReport
	if report == nil {
		return out, errors.New("polling reconciliation requires a validated discovery report")
	}
	jobsEndpoint, err := controlJobsEndpoint(postTarget)
	if err != nil {
		return out, err
	}
	coverage := discoveryPullRequestCoverage(report)
	jobs, scanned, err := listControlJobs(ctx, command, jobsEndpoint, client, stderr)
	if err != nil {
		return out, err
	}
	out.Scanned = scanned
	type invalidationMatch struct {
		job    domain.Job
		reason string
	}
	var matches []invalidationMatch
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
		matches = append(matches, invalidationMatch{job: job, reason: reason})
	}
	sort.Slice(matches, func(i, j int) bool { return matches[i].job.ID < matches[j].job.ID })
	sort.Strings(out.AmbiguousJobIDs)
	out.Matched = len(matches)
	for _, match := range matches {
		candidate := match.job
		item := discoveryReconciliationItem{
			JobID:        candidate.ID,
			RepositoryID: candidate.Impact.RepositoryID,
			PullNumber:   candidate.Impact.SourceEvent.PullNumber,
			Reason:       match.reason,
		}
		cancelled, err := cancelControlJob(ctx, command, jobsEndpoint, candidate, client, stderr)
		if err != nil {
			return out, err
		}
		if cancelled {
			out.Cancelled++
			out.JobIDs = append(out.JobIDs, candidate.ID)
			item.Result = "cancelled"
		} else {
			out.AlreadyInactive++
			item.Result = "already_inactive"
		}
		out.Items = append(out.Items, item)
	}
	return out, nil
}

func reconcileDiscoveryPullRequestJobs(ctx context.Context, command string, report *sourceDiscoveryReport, postTarget string, client *httpclient.Client, stderr io.Writer) (discoveryReconciliationReport, error) {
	out, err := reconcileDiscoveryPullRequestJobsInner(ctx, command, report, postTarget, client, stderr)
	if err != nil {
		out.Error = err.Error()
	}
	return out, err
}
