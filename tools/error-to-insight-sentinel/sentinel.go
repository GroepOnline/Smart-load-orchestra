package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"path/filepath"
	"strings"
	"time"
)

const (
	githubAPIVersion = "2026-03-10"
	insightUserAgent = "chefgroep-exec-insight/0.1.0"
	githubAPIBaseURL = "https://api.github.com"
)

var failureConclusions = map[string]bool{
	"failure":         true,
	"timed_out":       true,
	"startup_failure": true,
	"action_required": true,
}

type sentinelClient struct {
	baseURL    string
	httpClient *http.Client
}

func newSentinelClient() *sentinelClient {
	return &sentinelClient{
		baseURL: githubAPIBaseURL,
		httpClient: &http.Client{
			Timeout: 30 * time.Second,
			CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
	}
}

func failing(conclusion any) bool {
	s, _ := conclusion.(string)
	return failureConclusions[strings.ToLower(s)]
}

func exactFailedStepNames(job map[string]any) ([]string, error) {
	if job == nil {
		return nil, fmt.Errorf("job entry is not an object")
	}
	rawSteps, exists := job["steps"]
	if !exists || rawSteps == nil {
		return nil, nil
	}
	steps, ok := rawSteps.([]any)
	if !ok {
		return nil, fmt.Errorf("job steps are not a list")
	}
	var names []string
	for _, rawStep := range steps {
		step, ok := rawStep.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("job step entry is not an object")
		}
		if failing(step["conclusion"]) {
			name, ok := step["name"].(string)
			if !ok {
				return nil, fmt.Errorf("failed job step name is not a string")
			}
			names = append(names, name)
		}
	}
	return names, nil
}

func sentinelJob(run, job map[string]any) (bool, error) {
	if run == nil {
		return false, fmt.Errorf("workflow run is not an object")
	}
	runName, _ := run["name"].(string)
	jobName, _ := job["name"].(string)
	isCanonicalPair := (runName == "Milestone verification" && jobName == "verify") ||
		(runName == "Hygiene Gates" && jobName == "Structural hygiene")
	if !isCanonicalPair || run["event"] != "pull_request" || !failing(job["conclusion"]) {
		return false, nil
	}
	failedSteps, err := exactFailedStepNames(job)
	if err != nil {
		return false, err
	}
	return len(failedSteps) == 1 && failedSteps[0] == "Reject draft pull request", nil
}

func parsePositiveInt64(v any) (int64, bool) {
	switch n := v.(type) {
	case json.Number:
		parsed, err := n.Int64()
		return parsed, err == nil
	case float64:
		if float64(int64(n)) != n {
			return 0, false
		}
		return int64(n), true
	case int64:
		return n, true
	case int:
		return int64(n), true
	default:
		return 0, false
	}
}

func validateJobsPage(data map[string]any) ([]map[string]any, int64, error) {
	if data == nil {
		return nil, 0, fmt.Errorf("jobs response is not an object")
	}
	rawJobs, ok := data["jobs"].([]any)
	if !ok {
		return nil, 0, fmt.Errorf("jobs response jobs field is not a list")
	}
	totalCount, ok := parsePositiveInt64(data["total_count"])
	if !ok || totalCount < 0 {
		return nil, 0, fmt.Errorf("jobs response total_count is invalid")
	}
	jobs := make([]map[string]any, 0, len(rawJobs))
	for _, rawJob := range rawJobs {
		job, ok := rawJob.(map[string]any)
		if !ok {
			return nil, 0, fmt.Errorf("jobs response contains a non-object job")
		}
		jobID, ok := parsePositiveInt64(job["id"])
		if !ok || jobID <= 0 {
			return nil, 0, fmt.Errorf("jobs response contains an invalid job id")
		}
		if rawSteps, exists := job["steps"]; exists && rawSteps != nil {
			steps, ok := rawSteps.([]any)
			if !ok {
				return nil, 0, fmt.Errorf("jobs response contains non-list job steps")
			}
			for _, rawStep := range steps {
				if _, ok := rawStep.(map[string]any); !ok {
					return nil, 0, fmt.Errorf("jobs response contains a non-object job step")
				}
			}
		}
		jobs = append(jobs, job)
	}
	return jobs, totalCount, nil
}

func validateJobsPayload(data map[string]any) ([]map[string]any, error) {
	jobs, totalCount, err := validateJobsPage(data)
	if err != nil {
		return nil, err
	}
	if int64(len(jobs)) != totalCount {
		return nil, fmt.Errorf("jobs response is incomplete")
	}
	return jobs, nil
}

func classifySentinelOnly(run map[string]any, jobs []map[string]any, sentinelTrusted bool) (bool, error) {
	sentinel := false
	otherFailure := false
	for _, job := range jobs {
		if job == nil {
			return false, fmt.Errorf("job entry is not an object")
		}
		if !failing(job["conclusion"]) {
			continue
		}
		if sentinelTrusted {
			matched, err := sentinelJob(run, job)
			if err != nil {
				return false, err
			}
			if matched {
				sentinel = true
				continue
			}
		}
		otherFailure = true
	}
	return sentinel && !otherFailure, nil
}

func (c *sentinelClient) githubRequest(rawURL, token, accept string, maxBytes int64) ([]byte, error) {
	req, err := http.NewRequest(http.MethodGet, rawURL, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Accept", accept)
	req.Header.Set("X-GitHub-Api-Version", githubAPIVersion)
	req.Header.Set("User-Agent", insightUserAgent)

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("GitHub API returned status %d", resp.StatusCode)
	}
	payload, err := io.ReadAll(io.LimitReader(resp.Body, maxBytes+1))
	if err != nil {
		return nil, err
	}
	if int64(len(payload)) > maxBytes {
		return nil, fmt.Errorf("GitHub response exceeds bounded size")
	}
	return payload, nil
}

func decodeJSONObject(raw []byte) (map[string]any, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var obj map[string]any
	if err := dec.Decode(&obj); err != nil {
		return nil, err
	}
	return obj, nil
}

func (c *sentinelClient) fetchJobs(repo, runID, token string) ([]map[string]any, error) {
	quotedRun := url.PathEscape(runID)
	var collected []map[string]any
	seenIDs := make(map[int64]bool)
	var expectedTotal int64 = -1

	for page := 1; page <= maxJobsPages; page++ {
		endpoint := fmt.Sprintf("%s/repos/%s/actions/runs/%s/jobs?filter=latest&per_page=100&page=%d", c.baseURL, repo, quotedRun, page)
		payload, err := c.githubRequest(endpoint, token, "application/vnd.github+json", maxJobsBytes)
		if err != nil {
			return nil, err
		}
		data, err := decodeJSONObject(payload)
		if err != nil {
			return nil, err
		}
		jobs, totalCount, err := validateJobsPage(data)
		if err != nil {
			return nil, err
		}
		if expectedTotal < 0 {
			expectedTotal = totalCount
		} else if totalCount != expectedTotal {
			return nil, fmt.Errorf("jobs total_count changed during pagination")
		}
		for _, job := range jobs {
			id, _ := parsePositiveInt64(job["id"])
			if seenIDs[id] {
				return nil, fmt.Errorf("jobs response repeats a job id during pagination")
			}
			seenIDs[id] = true
		}
		collected = append(collected, jobs...)
		if int64(len(collected)) == expectedTotal {
			return collected, nil
		}
		if int64(len(collected)) > expectedTotal || len(jobs) == 0 {
			return nil, fmt.Errorf("jobs response is inconsistent during pagination")
		}
	}
	return nil, fmt.Errorf("jobs response exceeds bounded pagination")
}

func (c *sentinelClient) fetchHeadWorkflow(repo, path, headSHA, token string) ([]byte, error) {
	if !isLowerHex(headSHA, 40) {
		return nil, fmt.Errorf("workflow run head SHA is not an exact commit SHA")
	}
	parts := strings.Split(path, "/")
	for i, part := range parts {
		parts[i] = url.PathEscape(part)
	}
	endpoint := fmt.Sprintf("%s/repos/%s/contents/%s?ref=%s", c.baseURL, repo, strings.Join(parts, "/"), url.QueryEscape(headSHA))
	return c.githubRequest(endpoint, token, "application/vnd.github.raw+json", maxWorkflowBytes)
}

func canonicalSentinelPath(run map[string]any) string {
	if run == nil {
		return ""
	}
	name, _ := run["name"].(string)
	expected, ok := workflowPaths[name]
	if !ok || run["path"] != expected {
		return ""
	}
	return expected
}

func (c *sentinelClient) sentinelTrustFor(run map[string]any, repo, token, root string) bool {
	path := canonicalSentinelPath(run)
	if path == "" {
		return false
	}
	defaultBlob, err := trustedDefaultWorkflow(path, root)
	if err != nil {
		return false
	}
	headSHA, _ := run["head_sha"].(string)
	headBlob, err := c.fetchHeadWorkflow(repo, path, headSHA, token)
	if err != nil {
		return false
	}
	return bytes.Equal(headBlob, defaultBlob)
}

func (c *sentinelClient) sentinelTrustEvidence(run map[string]any, repo, token, root string) map[string]any {
	trusted := c.sentinelTrustFor(run, repo, token, root)
	evidence := map[string]any{"sentinel_trusted": trusted}
	if prs, ok := run["pull_requests"].([]any); ok && len(prs) > 0 {
		if pr, ok := prs[0].(map[string]any); ok {
			if num, ok := parsePositiveInt64(pr["number"]); ok && num > 0 {
				evidence["pull_request_number"] = num
			}
		}
	}
	if path := canonicalSentinelPath(run); path != "" {
		raw, err := readBoundedFile(filepath.Join(root, filepath.FromSlash(path)), maxWorkflowBytes, "default-branch workflow")
		if err != nil {
			evidence["sentinel_workflow_evidence_error"] = err.Error()
		} else {
			sum := sha256.Sum256(raw)
			evidence["sentinel_workflow_sha256"] = hex.EncodeToString(sum[:])
			evidence["sentinel_workflow_path"] = path
		}
	}
	return evidence
}
