package sentinel

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
)

// FailureConclusions are the GitHub Actions conclusions treated as failures.
var FailureConclusions = map[string]struct{}{
	"failure":         {},
	"timed_out":       {},
	"startup_failure": {},
	"action_required": {},
}

// Failing reports whether conclusion is one of the failure conclusions.
func Failing(conclusion any) bool {
	s, ok := conclusion.(string)
	if !ok {
		return false
	}
	_, found := FailureConclusions[strings.ToLower(s)]
	return found
}

func strictNonNegativeInt(v any) (int64, bool) {
	switch n := v.(type) {
	case int:
		return int64(n), n >= 0
	case int64:
		return n, n >= 0
	case float64:
		return int64(n), n >= 0 && float64(int64(n)) == n
	case json.Number:
		if strings.ContainsAny(n.String(), ".eE") {
			return 0, false
		}
		iv, err := n.Int64()
		return iv, err == nil && iv >= 0
	default:
		return 0, false
	}
}

func strictPositiveInt(v any) (int64, bool) {
	iv, ok := strictNonNegativeInt(v)
	return iv, ok && iv > 0
}

// ExactFailedStepNames returns the ordered names of failing steps in job.
func ExactFailedStepNames(job map[string]any) ([]string, error) {
	if job == nil {
		return nil, errors.New("job entry is not an object")
	}
	rawSteps, exists := job["steps"]
	if !exists || rawSteps == nil {
		return []string{}, nil
	}
	steps, ok := rawSteps.([]any)
	if !ok {
		return nil, errors.New("job steps are not a list")
	}
	names := make([]string, 0)
	for _, rawStep := range steps {
		step, ok := rawStep.(map[string]any)
		if !ok {
			return nil, errors.New("job step entry is not an object")
		}
		if Failing(step["conclusion"]) {
			name, ok := step["name"].(string)
			if !ok {
				return nil, errors.New("failed job step name is not a string")
			}
			names = append(names, name)
		}
	}
	return names, nil
}

// SentinelJob reports whether job is an exact canonical draft-PR sentinel failure.
func SentinelJob(run, job map[string]any) (bool, error) {
	if run == nil {
		return false, errors.New("workflow run is not an object")
	}
	runName, _ := run["name"].(string)
	jobName, _ := job["name"].(string)
	pairMatch := (runName == "Milestone verification" && jobName == "verify") ||
		(runName == "Hygiene Gates" && jobName == "Structural hygiene")
	if !pairMatch || run["event"] != "pull_request" || !Failing(job["conclusion"]) {
		return false, nil
	}
	failedSteps, err := ExactFailedStepNames(job)
	if err != nil {
		return false, err
	}
	return len(failedSteps) == 1 && failedSteps[0] == "Reject draft pull request", nil
}

// ValidateJobsPage validates a single GitHub Actions jobs page response.
func ValidateJobsPage(data any) ([]map[string]any, int, error) {
	obj, ok := data.(map[string]any)
	if !ok || obj == nil {
		return nil, 0, errors.New("jobs response is not an object")
	}
	totalCount, ok := strictNonNegativeInt(obj["total_count"])
	if !ok {
		return nil, 0, errors.New("jobs response total_count is invalid")
	}
	rawJobs, exists := obj["jobs"]
	if !exists {
		rawJobs = []any{}
	}
	list, ok := rawJobs.([]any)
	if !ok {
		return nil, 0, errors.New("jobs response jobs field is not a list")
	}
	jobs := make([]map[string]any, 0, len(list))
	for _, rawJob := range list {
		job, ok := rawJob.(map[string]any)
		if !ok || job == nil {
			return nil, 0, errors.New("jobs response contains a non-object job")
		}
		if _, ok := strictPositiveInt(job["id"]); !ok {
			return nil, 0, errors.New("jobs response contains an invalid job id")
		}
		if rawSteps, ok := job["steps"]; ok && rawSteps != nil {
			steps, ok := rawSteps.([]any)
			if !ok {
				return nil, 0, errors.New("jobs response contains non-list job steps")
			}
			for _, rawStep := range steps {
				if _, ok := rawStep.(map[string]any); !ok {
					return nil, 0, errors.New("jobs response contains a non-object job step")
				}
			}
		}
		jobs = append(jobs, job)
	}
	return jobs, int(totalCount), nil
}

// ValidateJobsPayload validates a single-page jobs payload and asserts completeness.
func ValidateJobsPayload(data any) ([]map[string]any, error) {
	jobs, totalCount, err := ValidateJobsPage(data)
	if err != nil {
		return nil, err
	}
	if len(jobs) != totalCount {
		return nil, errors.New("jobs response is incomplete")
	}
	return jobs, nil
}

// ClassifySentinelOnly returns true iff at least one failing job is a trusted
// draft-PR sentinel and no other failing job exists.
func ClassifySentinelOnly(run map[string]any, jobs []map[string]any, sentinelTrusted bool) (bool, error) {
	sentinel := false
	otherFailure := false
	for _, job := range jobs {
		if job == nil {
			return false, errors.New("job entry is not an object")
		}
		if !Failing(job["conclusion"]) {
			continue
		}
		if sentinelTrusted {
			isSentinel, err := SentinelJob(run, job)
			if err != nil {
				return false, err
			}
			if isSentinel {
				sentinel = true
				continue
			}
		}
		otherFailure = true
	}
	return sentinel && !otherFailure, nil
}

// FetchJobs retrieves all latest-attempt jobs for runID with bounded pagination.
func FetchJobs(ctx context.Context, client *http.Client, apiBase, repo, runID, token string) ([]map[string]any, error) {
	if apiBase == "" {
		apiBase = DefaultGitHubAPIBase
	}
	quotedRun := url.PathEscape(runID)
	collected := make([]map[string]any, 0)
	seenIDs := make(map[int64]struct{})
	expectedTotal := -1
	for page := 1; page <= MaxJobsPages; page++ {
		reqURL := fmt.Sprintf("%s/repos/%s/actions/runs/%s/jobs?filter=latest&per_page=100&page=%d",
			strings.TrimRight(apiBase, "/"), repo, quotedRun, page)
		payload, err := GitHubRequest(ctx, client, reqURL, token, "application/vnd.github+json", MaxJobsBytes)
		if err != nil {
			return nil, err
		}
		dec := json.NewDecoder(bytes.NewReader(payload))
		dec.UseNumber()
		var parsed any
		if err := dec.Decode(&parsed); err != nil {
			return nil, err
		}
		jobs, totalCount, err := ValidateJobsPage(parsed)
		if err != nil {
			return nil, err
		}
		if expectedTotal < 0 {
			expectedTotal = totalCount
		} else if totalCount != expectedTotal {
			return nil, errors.New("jobs total_count changed during pagination")
		}
		for _, job := range jobs {
			id, _ := strictPositiveInt(job["id"])
			if _, dup := seenIDs[id]; dup {
				return nil, errors.New("jobs response repeats a job id during pagination")
			}
			seenIDs[id] = struct{}{}
		}
		collected = append(collected, jobs...)
		if len(collected) == expectedTotal {
			return collected, nil
		}
		if len(collected) > expectedTotal || len(jobs) == 0 {
			return nil, errors.New("jobs response is inconsistent during pagination")
		}
	}
	return nil, errors.New("jobs response exceeds bounded pagination")
}

// ClassifyConfig configures the fail-open sentinel-classify subcommand.
type ClassifyConfig struct {
	EventName    string
	EventPath    string
	RunID        string
	Repository   string
	Token        string
	GitHubOutput string
	Root         string
	APIBase      string
	Client       *http.Client
}

func writeSentinelOutput(path string, value bool) error {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600) //nolint:gosec // internal tool reads workspace file path
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	_, err = fmt.Fprintf(f, "sentinel_only=%s\n", strconv.FormatBool(value))
	return err
}

func evaluateSentinelClassify(ctx context.Context, cfg ClassifyConfig) (bool, error) {
	if cfg.EventName != "workflow_run" {
		return false, nil
	}
	raw, err := os.ReadFile(cfg.EventPath)
	if err != nil {
		return false, err
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var event map[string]any
	if err := dec.Decode(&event); err != nil {
		return false, err
	}
	run, ok := event["workflow_run"].(map[string]any)
	if !ok || run == nil {
		return false, errors.New("workflow_run event payload is malformed")
	}
	if cfg.Token == "" || cfg.Repository == "" {
		return false, errors.New("GH_TOKEN and REPOSITORY are required")
	}
	runID := cfg.RunID
	if runID == "" {
		if id, ok := strictPositiveInt(run["id"]); ok {
			runID = strconv.FormatInt(id, 10)
		}
	}
	root := cfg.Root
	if root == "" {
		root = "."
	}
	jobs, err := FetchJobs(ctx, cfg.Client, cfg.APIBase, cfg.Repository, runID, cfg.Token)
	if err != nil {
		return false, err
	}
	trusted := SentinelTrustFor(ctx, cfg.Client, cfg.APIBase, run, cfg.Repository, cfg.Token, root)
	return ClassifySentinelOnly(run, jobs, trusted)
}

// RunClassify executes the fail-open draft-PR sentinel prefilter.
func RunClassify(ctx context.Context, cfg ClassifyConfig, stdout, stderr io.Writer) int {
	result, err := evaluateSentinelClassify(ctx, cfg)
	if err != nil {
		_, _ = fmt.Fprintf(stdout, "::warning title=Draft sentinel prefilter skipped::%v\n", err)
		result = false
	}
	if cfg.GitHubOutput != "" {
		if wErr := writeSentinelOutput(cfg.GitHubOutput, result); wErr != nil {
			// The prefilter is fail-open: a missing output must not stop the
			// workflow's collection and triage path.
			_, _ = fmt.Fprintf(stderr, "::warning title=Draft sentinel prefilter output::%v\n", wErr)
		}
	}
	if result {
		_, _ = fmt.Fprintln(stdout, "draft verification sentinel; skipping expensive insight collection")
	}
	return 0
}
