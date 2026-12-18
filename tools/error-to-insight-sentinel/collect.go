package main

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

const maxJobLookups = 20

func slimStep(step map[string]any) map[string]any {
	out := make(map[string]any, 5)
	for _, key := range []string{"name", "number", "conclusion", "started_at", "completed_at"} {
		out[key] = step[key]
	}
	return out
}

func slimJob(job map[string]any) map[string]any {
	out := make(map[string]any, 7)
	for _, key := range []string{"id", "name", "conclusion", "html_url", "started_at", "completed_at"} {
		out[key] = job[key]
	}
	rawSteps, _ := job["steps"].([]any)
	steps := make([]map[string]any, 0, len(rawSteps))
	for _, raw := range rawSteps {
		if step, ok := raw.(map[string]any); ok {
			steps = append(steps, slimStep(step))
		}
	}
	out["steps"] = steps
	return out
}

func slimRun(run map[string]any) map[string]any {
	out := make(map[string]any, 18)
	for _, key := range []string{
		"id", "name", "display_title", "head_branch", "head_sha", "html_url",
		"conclusion", "run_attempt", "event", "created_at", "updated_at",
	} {
		out[key] = run[key]
	}
	for _, opt := range []string{
		"jobs", "jobs_complete", "sentinel_trusted", "pull_request_number",
		"sentinel_workflow_path", "sentinel_workflow_sha256", "sentinel_workflow_evidence_error",
	} {
		if v, ok := run[opt]; ok {
			out[opt] = v
		}
	}
	return out
}

func possibleSentinelCandidate(run map[string]any) bool {
	if run == nil {
		return false
	}
	if run["event"] != "pull_request" {
		return false
	}
	name, _ := run["name"].(string)
	_, ok := workflowPaths[name]
	return ok
}

func prioritizeProbeCandidates(candidates []map[string]any) []map[string]any {
	ordered := append([]map[string]any(nil), candidates...)
	sort.SliceStable(ordered, func(i, j int) bool {
		return !possibleSentinelCandidate(ordered[i]) && possibleSentinelCandidate(ordered[j])
	})
	return ordered
}

func exactSentinelStepEvidencePresent(run map[string]any, jobs []map[string]any) bool {
	for _, job := range jobs {
		if !failing(job["conclusion"]) {
			continue
		}
		matched, err := sentinelJob(run, job)
		if err == nil && matched {
			return true
		}
	}
	return false
}

func writeJSONFile(dir, name string, payload any) error {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(dir, name), raw, 0o644)
}

func (c *sentinelClient) jobsFor(repo, runID, token string, out io.Writer) ([]map[string]any, bool) {
	rawJobs, err := c.fetchJobs(repo, runID, token)
	if err != nil {
		_, _ = fmt.Fprintf(out, "::warning title=Jobs evidence incomplete::run %s jobs evidence unavailable\n", runID)
		return []map[string]any{}, false
	}
	jobs := make([]map[string]any, 0, len(rawJobs))
	for _, job := range rawJobs {
		jobs = append(jobs, slimJob(job))
	}
	return jobs, true
}

func (c *sentinelClient) bindSentinelTrust(run map[string]any, jobs []map[string]any, repo, token, root string) {
	if exactSentinelStepEvidencePresent(run, jobs) {
		for k, v := range c.sentinelTrustEvidence(run, repo, token, root) {
			run[k] = v
		}
	}
}

func (c *sentinelClient) collectWorkflowRun(repo, runID, token, root, outDir string, out io.Writer) error {
	endpoint := fmt.Sprintf("%s/repos/%s/actions/runs/%s", c.baseURL, repo, url.PathEscape(runID))
	raw, err := c.githubRequest(endpoint, token, "application/vnd.github+json", maxJobsBytes)
	if err != nil {
		return err
	}
	run, err := decodeJSONObject(raw)
	if err != nil {
		return err
	}
	jobs, complete := c.jobsFor(repo, fmt.Sprint(run["id"]), token, out)
	run["jobs"] = jobs
	run["jobs_complete"] = complete
	c.bindSentinelTrust(run, jobs, repo, token, root)
	trusted, _ := run["sentinel_trusted"].(bool)
	sentinelOnly, _ := classifySentinelOnly(run, jobs, trusted)
	if !complete || !sentinelOnly {
		return writeJSONFile(outDir, "workflow.json", map[string]any{
			"repository":    map[string]any{"full_name": repo},
			"workflow_runs": []map[string]any{slimRun(run)},
		})
	}
	_, _ = fmt.Fprintln(out, "draft verification sentinel; no workflow insight payload collected")
	return nil
}

func (c *sentinelClient) collectScheduledRuns(repo, token, root, outDir string, now time.Time, out io.Writer) error {
	since := now.UTC().Add(-24 * time.Hour).Format("2006-01-02T15:04:05Z")
	q := url.Values{
		"status":   {"completed"},
		"created":  {">=" + since},
		"per_page": {"50"},
	}
	endpoint := fmt.Sprintf("%s/repos/%s/actions/runs?%s", c.baseURL, repo, q.Encode())
	raw, err := c.githubRequest(endpoint, token, "application/vnd.github+json", maxJobsBytes)
	if err != nil {
		return err
	}
	data, err := decodeJSONObject(raw)
	if err != nil {
		return err
	}
	rawRuns, _ := data["workflow_runs"].([]any)
	var candidates []map[string]any
	for _, item := range rawRuns {
		if run, ok := item.(map[string]any); ok && failing(run["conclusion"]) {
			candidates = append(candidates, run)
		}
	}
	var slimmed []map[string]any
	lookups := 0
	for _, run := range prioritizeProbeCandidates(candidates) {
		if lookups >= maxJobLookups {
			break
		}
		jobs, complete := c.jobsFor(repo, fmt.Sprint(run["id"]), token, out)
		lookups++
		run["jobs"] = jobs
		run["jobs_complete"] = complete
		c.bindSentinelTrust(run, jobs, repo, token, root)
		trusted, _ := run["sentinel_trusted"].(bool)
		sentinelOnly, _ := classifySentinelOnly(run, jobs, trusted)
		if complete && sentinelOnly {
			continue
		}
		slimmed = append(slimmed, slimRun(run))
	}
	if len(slimmed) > maxJobLookups {
		slimmed = slimmed[:maxJobLookups]
	}
	return writeJSONFile(outDir, "workflow.json", map[string]any{
		"repository":    map[string]any{"full_name": repo},
		"workflow_runs": slimmed,
	})
}

func collectSentryIssues(sentryBaseURL, org, project, token, outDir string, client *http.Client, out io.Writer) {
	if token == "" || org == "" || project == "" {
		return
	}
	q := url.Values{"query": {"is:unresolved"}, "statsPeriod": {"24h"}, "limit": {"50"}}
	endpoint := fmt.Sprintf("%s/api/0/projects/%s/%s/issues/?%s", sentryBaseURL, url.PathEscape(org), url.PathEscape(project), q.Encode())
	req, err := http.NewRequest(http.MethodGet, endpoint, nil)
	if err != nil {
		_, _ = fmt.Fprintf(out, "::warning title=Sentry collection skipped::%v\n", err)
		return
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("User-Agent", insightUserAgent)
	resp, err := client.Do(req)
	if err != nil {
		_, _ = fmt.Fprintf(out, "::warning title=Sentry collection skipped::%v\n", err)
		return
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		_, _ = fmt.Fprintf(out, "::warning title=Sentry collection skipped::status %d\n", resp.StatusCode)
		return
	}
	var issues any
	if err := json.NewDecoder(io.LimitReader(resp.Body, maxJobsBytes)).Decode(&issues); err != nil {
		_, _ = fmt.Fprintf(out, "::warning title=Sentry collection skipped::%v\n", err)
		return
	}
	if err := writeJSONFile(outDir, "sentry.json", map[string]any{"issues": issues}); err != nil {
		_, _ = fmt.Fprintf(out, "::warning title=Sentry collection skipped::%v\n", err)
	}
}

func (c *sentinelClient) collectErrorEvents(env map[string]string, root string, now time.Time, out io.Writer) error {
	repo := env["REPOSITORY"]
	outDir := filepath.Join(env["RUNNER_TEMP"], "insight")
	eventName := env["EVENT_NAME"]
	switch eventName {
	case "workflow_run":
		if err := c.collectWorkflowRun(repo, env["RUN_ID"], env["GH_TOKEN"], root, outDir, out); err != nil {
			return err
		}
	case "repository_dispatch":
		raw, err := os.ReadFile(env["EVENT_PATH"])
		if err != nil {
			return err
		}
		event, err := decodeJSONObject(raw)
		if err != nil {
			return err
		}
		payload, ok := event["client_payload"].(map[string]any)
		if !ok {
			payload = map[string]any{}
		}
		if err := writeJSONFile(outDir, "dispatch.json", payload); err != nil {
			return err
		}
	case "schedule", "workflow_dispatch":
		if err := c.collectScheduledRuns(repo, env["GH_TOKEN"], root, outDir, now, out); err != nil {
			return err
		}
	}
	collectSentryIssues(
		"https://sentry.io",
		strings.TrimSpace(env["SENTRY_ORG"]),
		strings.TrimSpace(env["SENTRY_PROJECT"]),
		strings.TrimSpace(env["SENTRY_AUTH_TOKEN"]),
		outDir,
		c.httpClient,
		out,
	)
	return nil
}
