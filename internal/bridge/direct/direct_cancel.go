package direct

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	bridgecontrol "github.com/GroepOnline/Smart-load-orchestra/internal/bridge/control"
	bridgepolicy "github.com/GroepOnline/Smart-load-orchestra/internal/bridge/policy"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/pkg/httpclient"
)

// DirectCancellationReport is exact evidence for one pull_request lifecycle
// invalidation. Cancelled means the control plane accepted a revision-bound
// terminal Job mutation; alreadyInactive means a re-read proved the job had
// already left every cancellation-propagating active state.
type DirectCancellationReport struct {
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

func ControlJobsEndpoint(postTarget string) (string, error) {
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

func controlPullRequestCancellationsEndpoint(postTarget string) (string, error) {
	jobsEndpoint, err := ControlJobsEndpoint(postTarget)
	if err != nil {
		return "", err
	}
	u, err := url.Parse(jobsEndpoint)
	if err != nil {
		return "", err
	}
	if !strings.HasSuffix(u.Path, "/v1/control/jobs") {
		return "", errors.New("direct lifecycle cancellation requires an exact control jobs endpoint")
	}
	u.Path = strings.TrimSuffix(u.Path, "/v1/control/jobs") + "/v1/control/pull-request-cancellations"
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

func DirectJobCancellationActive(state domain.JobState) bool {
	switch state {
	case domain.JobQueued, domain.JobAwaitingApproval, domain.JobDispatching, domain.JobRunning, domain.JobReconciling, domain.JobRetryWait:
		return true
	default:
		return false
	}
}

func ListControlJobs(ctx context.Context, command, jobsEndpoint string, client *httpclient.Client, stderr io.Writer) ([]domain.Job, int, error) {
	seenCursors := map[string]bool{}
	cursor := ""
	var jobs []domain.Job
	scanned := 0
	for {
		pageEndpoint, err := controlJobsPageEndpoint(jobsEndpoint, cursor)
		if err != nil {
			return nil, 0, err
		}
		resp, err := bridgecontrol.GetControlJSON(ctx, command, pageEndpoint, client, stderr)
		if err != nil || resp.Truncated {
			return nil, 0, errors.New("control job list is unverified")
		}
		if resp.Status != http.StatusOK {
			return nil, 0, fmt.Errorf("control job list returned HTTP %d", resp.Status)
		}
		var page controlJobListPage
		if err := json.Unmarshal([]byte(resp.Body), &page); err != nil {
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

func validateDirectCancellationReport(report DirectCancellationReport) error {
	if report.Scanned < 0 || report.Matched < 0 || report.Cancelled < 0 || report.AlreadyInactive < 0 ||
		report.Scanned < report.Matched || report.Cancelled > report.Matched || report.AlreadyInactive > report.Matched ||
		report.Matched-report.Cancelled != report.AlreadyInactive || len(report.JobIDs) != report.Cancelled {
		return errors.New("pull-request cancellation report is internally inconsistent")
	}
	seen := map[string]bool{}
	for _, id := range report.JobIDs {
		if err := domain.ValidateEntityID(domain.KindJob, id); err != nil || seen[id] {
			return errors.New("pull-request cancellation report contains invalid or duplicate job evidence")
		}
		seen[id] = true
	}
	if !slices.IsSorted(report.JobIDs) {
		return errors.New("pull-request cancellation report job evidence is not deterministic")
	}
	return nil
}

func CancelPullRequestJobsThroughControl(ctx context.Context, command, postTarget string, repositoryID int64, pullNumber int, idempotencyKey string, client *httpclient.Client, stderr io.Writer) (DirectCancellationReport, error) {
	var report DirectCancellationReport
	if pullNumber <= 0 || repositoryID <= 0 || idempotencyKey == "" {
		return report, errors.New("pull-request cancellation requires exact pull_request identity and a replay key")
	}
	endpoint, err := controlPullRequestCancellationsEndpoint(postTarget)
	if err != nil {
		return report, err
	}
	payload := struct {
		RepositoryID int64 `json:"repository_id"`
		PullNumber   int   `json:"pull_number"`
	}{RepositoryID: repositoryID, PullNumber: pullNumber}
	resp, err := bridgecontrol.SendControlMutationJSON(ctx, command, http.MethodPost, endpoint, payload, func(req *http.Request) { req.Header.Set("Idempotency-Key", idempotencyKey) }, client, stderr)
	if err != nil || resp.Truncated {
		return report, errors.New("pull-request cancellation ordering is unverified")
	}
	if resp.Status != http.StatusOK {
		return report, fmt.Errorf("pull-request cancellation ordering returned HTTP %d", resp.Status)
	}
	decoder := json.NewDecoder(strings.NewReader(resp.Body))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&report); err != nil {
		return report, fmt.Errorf("pull-request cancellation response is invalid: %w", err)
	}
	if err := validateDirectCancellationReport(report); err != nil {
		return DirectCancellationReport{}, err
	}
	return report, nil
}

func cancelDirectPullRequestJobs(ctx context.Context, command, postTarget string, event bridgepolicy.DirectTriggerEvent, client *httpclient.Client, stderr io.Writer) (DirectCancellationReport, error) {
	if event.Event != "pull_request" {
		return DirectCancellationReport{}, errors.New("direct lifecycle cancellation requires exact pull_request identity")
	}
	return CancelPullRequestJobsThroughControl(ctx, command, postTarget, event.RepositoryID, event.PullNumber, event.DeliveryID, client, stderr)
}
