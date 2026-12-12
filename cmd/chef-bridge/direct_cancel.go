package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/httpclient"
)

// directCancellationReport is exact evidence for one pull_request lifecycle
// invalidation. Cancelled means the control plane accepted a revision-bound
// terminal Job mutation; alreadyInactive means a re-read proved the job had
// already left every cancellation-propagating active state.
type directCancellationReport struct {
	Scanned         int      `json:"scanned"`
	Matched         int      `json:"matched"`
	Cancelled       int      `json:"cancelled"`
	AlreadyInactive int      `json:"already_inactive"`
	JobIDs          []string `json:"job_ids,omitempty"`
}

type controlJobListPage struct {
	Items      []domain.Job `json:"items"`
	NextCursor string       `json:"next_cursor,omitempty"`
}

func controlJobsEndpoint(postTarget string) (string, error) {
	u, err := url.Parse(postTarget)
	if err != nil {
		return "", err
	}
	if u.Scheme == "" || u.Host == "" || strings.TrimSpace(u.Path) == "" || u.Path == "/" {
		return "", errors.New("direct lifecycle cancellation requires an exact control jobs endpoint")
	}
	u.RawQuery = ""
	u.Fragment = ""
	return u.String(), nil
}

func controlJobEndpoint(jobsEndpoint, id string) (string, error) {
	if err := domain.ValidateEntityID(domain.KindJob, id); err != nil {
		return "", err
	}
	u, err := url.Parse(jobsEndpoint)
	if err != nil {
		return "", err
	}
	u.Path = strings.TrimRight(u.Path, "/") + "/" + url.PathEscape(id)
	u.RawQuery = ""
	u.Fragment = ""
	return u.String(), nil
}

func controlJobsPageEndpoint(jobsEndpoint, cursor string) (string, error) {
	u, err := url.Parse(jobsEndpoint)
	if err != nil {
		return "", err
	}
	q := u.Query()
	if cursor != "" {
		q.Set("cursor", cursor)
	} else {
		q.Del("cursor")
	}
	u.RawQuery = q.Encode()
	return u.String(), nil
}

func directJobMatchesPullRequest(job domain.Job, event directTriggerEvent) bool {
	if job.Impact == nil || job.Impact.SourceEvent == nil {
		return false
	}
	source := job.Impact.SourceEvent
	return source.EventType == "pull_request" &&
		job.Impact.RepositoryID > 0 &&
		event.RepositoryID > 0 &&
		job.Impact.RepositoryID == event.RepositoryID &&
		source.PullNumber == event.PullNumber
}

func directJobCancellationActive(state domain.JobState) bool {
	switch state {
	case domain.JobQueued, domain.JobDispatching, domain.JobRunning, domain.JobReconciling:
		return true
	default:
		return false
	}
}

func decodeControlJob(body string) (domain.Job, error) {
	var job domain.Job
	if err := json.Unmarshal([]byte(body), &job); err != nil {
		return domain.Job{}, err
	}
	if err := job.Validate(); err != nil {
		return domain.Job{}, err
	}
	return job, nil
}

func readControlJob(ctx context.Context, command, jobsEndpoint, id string, client *httpclient.Client, stderr io.Writer) (domain.Job, bool, error) {
	endpoint, err := controlJobEndpoint(jobsEndpoint, id)
	if err != nil {
		return domain.Job{}, false, err
	}
	resp, err := getControlJSON(ctx, command, endpoint, client, stderr)
	if err != nil || resp.truncated {
		return domain.Job{}, false, fmt.Errorf("control job %q read is unverified", id)
	}
	if resp.status == http.StatusNotFound {
		return domain.Job{}, false, nil
	}
	if resp.status != http.StatusOK {
		return domain.Job{}, false, fmt.Errorf("control job %q read returned HTTP %d", id, resp.status)
	}
	job, err := decodeControlJob(resp.body)
	if err != nil {
		return domain.Job{}, false, fmt.Errorf("control job %q response is invalid: %w", id, err)
	}
	if job.ID != id {
		return domain.Job{}, false, fmt.Errorf("control job %q read returned mismatched id %q", id, job.ID)
	}
	return job, true, nil
}

func validateControlJobCancellationResponse(resp controlResponse, current domain.Job) (bool, error) {
	if resp.status != http.StatusOK {
		return false, nil
	}
	updated, err := decodeControlJob(resp.body)
	if err != nil || updated.ID != current.ID || updated.State != domain.JobCancelled || updated.Revision <= current.Revision {
		return false, fmt.Errorf("control job %q cancellation response is invalid", current.ID)
	}
	return true, nil
}

func rereadControlJobForCancellation(ctx context.Context, command, jobsEndpoint string, current domain.Job, client *httpclient.Client, stderr io.Writer) (domain.Job, error) {
	reread, found, err := readControlJob(ctx, command, jobsEndpoint, current.ID, client, stderr)
	if err != nil {
		return domain.Job{}, err
	}
	if !found {
		return domain.Job{}, errJobCancellationTargetInactive
	}
	return reread, nil
}

var errJobCancellationTargetInactive = errors.New("control job cancellation target is already inactive")

func cancelControlJob(ctx context.Context, command, jobsEndpoint string, initial domain.Job, client *httpclient.Client, stderr io.Writer) (bool, error) {
	seenRevisions := map[int64]bool{}
	current := initial
	for {
		if !directJobCancellationActive(current.State) {
			return false, nil
		}
		if seenRevisions[current.Revision] {
			return false, fmt.Errorf("control job %q cancellation made no revision progress", current.ID)
		}
		seenRevisions[current.Revision] = true
		next := current
		next.State = domain.JobCancelled
		endpoint, err := controlJobEndpoint(jobsEndpoint, current.ID)
		if err != nil {
			return false, err
		}
		resp, err := putControlJSON(ctx, command, endpoint, next, fmt.Sprintf("\"rev-%d\"", current.Revision), client, stderr)
		if err != nil || resp.truncated {
			return false, fmt.Errorf("control job %q cancellation is unverified", current.ID)
		}
		accepted, err := validateControlJobCancellationResponse(resp, current)
		if err != nil {
			return false, err
		}
		if accepted {
			return true, nil
		}
		if resp.status != http.StatusNotFound && resp.status != http.StatusConflict && resp.status != http.StatusPreconditionFailed {
			return false, fmt.Errorf("control job %q cancellation returned HTTP %d", current.ID, resp.status)
		}
		reread, err := rereadControlJobForCancellation(ctx, command, jobsEndpoint, current, client, stderr)
		if errors.Is(err, errJobCancellationTargetInactive) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		current = reread
	}
}

func listControlJobs(ctx context.Context, command, jobsEndpoint string, client *httpclient.Client, stderr io.Writer) ([]domain.Job, int, error) {
	seenCursors := map[string]bool{}
	cursor := ""
	var jobs []domain.Job
	scanned := 0
	for {
		pageEndpoint, err := controlJobsPageEndpoint(jobsEndpoint, cursor)
		if err != nil {
			return nil, 0, err
		}
		resp, err := getControlJSON(ctx, command, pageEndpoint, client, stderr)
		if err != nil || resp.truncated {
			return nil, 0, errors.New("control job list is unverified")
		}
		if resp.status != http.StatusOK {
			return nil, 0, fmt.Errorf("control job list returned HTTP %d", resp.status)
		}
		var page controlJobListPage
		if err := json.Unmarshal([]byte(resp.body), &page); err != nil {
			return nil, 0, fmt.Errorf("control job list response is invalid: %w", err)
		}
		for _, job := range page.Items {
			scanned++
			if err := job.Validate(); err != nil {
				return nil, 0, fmt.Errorf("control job list item %q is invalid: %w", job.ID, err)
			}
			jobs = append(jobs, job)
		}
		if page.NextCursor == "" {
			break
		}
		if seenCursors[page.NextCursor] {
			return nil, 0, errors.New("control job list cursor did not make progress")
		}
		seenCursors[page.NextCursor] = true
		cursor = page.NextCursor
	}
	return jobs, scanned, nil
}

func listDirectCancellationCandidates(ctx context.Context, command, jobsEndpoint string, event directTriggerEvent, client *httpclient.Client, stderr io.Writer) ([]domain.Job, int, error) {
	jobs, scanned, err := listControlJobs(ctx, command, jobsEndpoint, client, stderr)
	if err != nil {
		return nil, 0, err
	}
	var matches []domain.Job
	for _, job := range jobs {
		if directJobMatchesPullRequest(job, event) && directJobCancellationActive(job.State) {
			matches = append(matches, job)
		}
	}
	sort.Slice(matches, func(i, j int) bool { return matches[i].ID < matches[j].ID })
	return matches, scanned, nil
}

func cancelDirectPullRequestJobs(ctx context.Context, command, postTarget string, event directTriggerEvent, client *httpclient.Client, stderr io.Writer) (directCancellationReport, error) {
	var report directCancellationReport
	if event.Event != "pull_request" || event.PullNumber <= 0 {
		return report, errors.New("direct lifecycle cancellation requires exact pull_request identity")
	}
	jobsEndpoint, err := controlJobsEndpoint(postTarget)
	if err != nil {
		return report, err
	}
	matches, scanned, err := listDirectCancellationCandidates(ctx, command, jobsEndpoint, event, client, stderr)
	if err != nil {
		return report, err
	}
	report.Scanned = scanned
	report.Matched = len(matches)
	for _, candidate := range matches {
		cancelled, err := cancelControlJob(ctx, command, jobsEndpoint, candidate, client, stderr)
		if err != nil {
			return report, err
		}
		if cancelled {
			report.Cancelled++
			report.JobIDs = append(report.JobIDs, candidate.ID)
		} else {
			report.AlreadyInactive++
		}
	}
	return report, nil
}
