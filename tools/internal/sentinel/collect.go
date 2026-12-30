package sentinel

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"github.com/GroepOnline/Smart-load-orchestra/internal/clock"
	"io"
	"maps"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"
)

const (
	// MaxJobLookups caps the GitHub Actions jobs API calls per scheduled collection.
	MaxJobLookups = 20
	// DefaultSentryAPIBase is the default Sentry API origin.
	DefaultSentryAPIBase = "https://sentry.io"
)

// CollectConfig configures the error-to-insight collector.
type CollectConfig struct {
	EventName       string
	EventPath       string
	RunID           string
	Repository      string
	Token           string
	OutDir          string
	Root            string
	GitHubAPIBase   string
	SentryAPIBase   string
	SentryOrg       string
	SentryProject   string
	SentryAuthToken string
	Now             func() time.Time
	Client          *http.Client
}

func slimStep(step map[string]any) map[string]any {
	out := make(map[string]any, 5)
	for _, k := range []string{"name", "number", "conclusion", "started_at", "completed_at"} {
		out[k] = step[k]
	}
	return out
}

func slimJob(job map[string]any) map[string]any {
	out := make(map[string]any, 7)
	for _, k := range []string{"id", "name", "conclusion", "html_url", "started_at", "completed_at"} {
		out[k] = job[k]
	}
	rawSteps, _ := job["steps"].([]any)
	steps := make([]any, 0, len(rawSteps))
	for _, rawStep := range rawSteps {
		if st, ok := rawStep.(map[string]any); ok {
			steps = append(steps, slimStep(st))
		}
	}
	out["steps"] = steps
	return out
}

func slimRun(run map[string]any) map[string]any {
	out := make(map[string]any, 18)
	for _, k := range []string{
		"id", "name", "display_title", "head_branch", "head_sha", "html_url",
		"conclusion", "run_attempt", "event", "created_at", "updated_at",
	} {
		out[k] = run[k]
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

func exactSentinelStepEvidencePresent(run map[string]any, jobs []map[string]any) bool {
	for _, job := range jobs {
		if !Failing(job["conclusion"]) {
			continue
		}
		if ok, err := SentinelJob(run, job); err == nil && ok {
			return true
		}
	}
	return false
}

// PossibleSentinelCandidate reports whether run could be a draft-PR sentinel run.
func PossibleSentinelCandidate(run map[string]any) bool {
	if run == nil || run["event"] != "pull_request" {
		return false
	}
	name, _ := run["name"].(string)
	_, ok := WorkflowPaths[name]
	return ok
}

// PrioritizeProbeCandidates stably partitions definite non-sentinel failures
// ahead of possible draft-PR sentinel candidates.
func PrioritizeProbeCandidates(candidates []map[string]any) []map[string]any {
	out := make([]map[string]any, len(candidates))
	copy(out, candidates)
	slices.SortStableFunc(out, func(a, b map[string]any) int {
		pa := 0
		if PossibleSentinelCandidate(a) {
			pa = 1
		}
		pb := 0
		if PossibleSentinelCandidate(b) {
			pb = 1
		}
		return cmp.Compare(pa, pb)
	})
	return out
}

func writeJSONFile(outDir, name string, payload any) error {
	raw, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(outDir, name), raw, 0o600) //nolint:gosec // internal tool operates on caller-specified workspace path
}

func decodeJSONValue(raw []byte) (map[string]any, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var obj map[string]any
	if err := dec.Decode(&obj); err != nil {
		return nil, err
	}
	return obj, nil
}

func enrichRun(ctx context.Context, cfg CollectConfig, run map[string]any, stdout io.Writer) (bool, bool) {
	runID := ""
	if id, ok := strictPositiveInt(run["id"]); ok {
		runID = strconv.FormatInt(id, 10)
	}
	rawJobs, err := FetchJobs(ctx, cfg.Client, cfg.GitHubAPIBase, cfg.Repository, runID, cfg.Token)
	jobsComplete := err == nil
	slimmedJobs := make([]map[string]any, 0, len(rawJobs))
	if err != nil {
		_, _ = fmt.Fprintf(stdout, "::warning title=Jobs evidence incomplete::run %s jobs evidence unavailable\n", runID)
	} else {
		for _, job := range rawJobs {
			slimmedJobs = append(slimmedJobs, slimJob(job))
		}
	}
	run["jobs"] = slimmedJobs
	run["jobs_complete"] = jobsComplete
	if exactSentinelStepEvidencePresent(run, slimmedJobs) {
		maps.Copy(run, SentinelTrustEvidence(ctx, cfg.Client, cfg.GitHubAPIBase, run, cfg.Repository, cfg.Token, cfg.Root))
	}
	trusted, _ := run["sentinel_trusted"].(bool)
	sentinelOnly, err := ClassifySentinelOnly(run, slimmedJobs, trusted)
	if err != nil {
		sentinelOnly = false
	}
	return jobsComplete, sentinelOnly
}

func sameRepositoryRun(run map[string]any, repo string) bool {
	want := strings.TrimSpace(repo)
	if run == nil || want == "" {
		return false
	}
	headRepo, ok := run["head_repository"].(map[string]any)
	if !ok || headRepo == nil {
		return false
	}
	fullName, ok := headRepo["full_name"].(string)
	if !ok {
		return false
	}
	return strings.EqualFold(strings.TrimSpace(fullName), want)
}

func collectWorkflowEvent(ctx context.Context, cfg CollectConfig, stdout io.Writer) error {
	apiBase := strings.TrimRight(cfg.GitHubAPIBase, "/")
	if apiBase == "" {
		apiBase = DefaultGitHubAPIBase
	}
	reqURL := fmt.Sprintf("%s/repos/%s/actions/runs/%s", apiBase, cfg.Repository, url.PathEscape(cfg.RunID))
	raw, err := GitHubRequest(ctx, cfg.Client, reqURL, cfg.Token, "application/vnd.github+json", MaxJobsBytes)
	if err != nil {
		return err
	}
	run, err := decodeJSONValue(raw)
	if err != nil {
		return err
	}
	if !sameRepositoryRun(run, cfg.Repository) {
		_, _ = fmt.Fprintln(stdout, "external or unverified head_repository; skipping workflow insight payload")
		return nil
	}
	jobsComplete, sentinelOnly := enrichRun(ctx, cfg, run, stdout)
	if !jobsComplete || !sentinelOnly {
		return writeJSONFile(cfg.OutDir, "workflow.json", map[string]any{
			"repository":    map[string]any{"full_name": cfg.Repository},
			"workflow_runs": []any{slimRun(run)},
		})
	}
	_, _ = fmt.Fprintln(stdout, "draft verification sentinel; no workflow insight payload collected")
	return nil
}

func collectDispatchEvent(cfg CollectConfig) error {
	raw, err := os.ReadFile(cfg.EventPath)
	if err != nil {
		return err
	}
	event, err := decodeJSONValue(raw)
	if err != nil {
		return err
	}
	payload, ok := event["client_payload"].(map[string]any)
	if !ok || payload == nil {
		payload = map[string]any{}
	}
	return writeJSONFile(cfg.OutDir, "dispatch.json", payload)
}

func collectScheduledEvents(ctx context.Context, cfg CollectConfig, stdout io.Writer) error {
	apiBase := strings.TrimRight(cfg.GitHubAPIBase, "/")
	if apiBase == "" {
		apiBase = DefaultGitHubAPIBase
	}
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = clock.Now
	}
	since := nowFn().UTC().Add(-24 * time.Hour).Format("2006-01-02T15:04:05Z")
	q := url.Values{}
	q.Set("status", "completed")
	q.Set("created", ">="+since)
	q.Set("per_page", "50")
	reqURL := fmt.Sprintf("%s/repos/%s/actions/runs?%s", apiBase, cfg.Repository, q.Encode())
	raw, err := GitHubRequest(ctx, cfg.Client, reqURL, cfg.Token, "application/vnd.github+json", MaxJobsBytes)
	if err != nil {
		return err
	}
	parsed, err := decodeJSONValue(raw)
	if err != nil {
		return err
	}
	rawRuns, _ := parsed["workflow_runs"].([]any)
	candidates := make([]map[string]any, 0, len(rawRuns))
	for _, r := range rawRuns {
		if run, ok := r.(map[string]any); ok && Failing(run["conclusion"]) && sameRepositoryRun(run, cfg.Repository) {
			candidates = append(candidates, run)
		}
	}
	collected := make([]any, 0, MaxJobLookups)
	jobLookups := 0
	for _, run := range PrioritizeProbeCandidates(candidates) {
		if jobLookups >= MaxJobLookups {
			break
		}
		jobsComplete, sentinelOnly := enrichRun(ctx, cfg, run, stdout)
		jobLookups++
		if jobsComplete && sentinelOnly {
			continue
		}
		collected = append(collected, slimRun(run))
	}
	return writeJSONFile(cfg.OutDir, "workflow.json", map[string]any{
		"repository":    map[string]any{"full_name": cfg.Repository},
		"workflow_runs": collected,
	})
}

func collectSentryIssues(ctx context.Context, cfg CollectConfig, stdout io.Writer) {
	token := strings.TrimSpace(cfg.SentryAuthToken)
	org := strings.TrimSpace(cfg.SentryOrg)
	project := strings.TrimSpace(cfg.SentryProject)
	if token == "" || org == "" || project == "" {
		return
	}
	base := strings.TrimRight(cfg.SentryAPIBase, "/")
	if base == "" {
		base = DefaultSentryAPIBase
	}
	q := url.Values{}
	q.Set("query", "is:unresolved")
	q.Set("statsPeriod", "24h")
	q.Set("limit", "50")
	reqURL := fmt.Sprintf("%s/api/0/projects/%s/%s/issues/?%s",
		base, url.PathEscape(org), url.PathEscape(project), q.Encode())
	client := cfg.Client
	if client == nil {
		client = NewNoRedirectClient(30 * time.Second)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, reqURL, nil)
	if err != nil {
		_, _ = fmt.Fprintf(stdout, "::warning title=Sentry collection skipped::%v\n", err)
		return
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("User-Agent", UserAgent)
	resp, err := client.Do(req)
	if err != nil {
		_, _ = fmt.Fprintf(stdout, "::warning title=Sentry collection skipped::%v\n", err)
		return
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		_, _ = fmt.Fprintf(stdout, "::warning title=Sentry collection skipped::HTTP %d\n", resp.StatusCode)
		return
	}
	var issues any
	if err := json.NewDecoder(io.LimitReader(resp.Body, MaxJobsBytes)).Decode(&issues); err != nil {
		_, _ = fmt.Fprintf(stdout, "::warning title=Sentry collection skipped::%v\n", err)
		return
	}
	if err := writeJSONFile(cfg.OutDir, "sentry.json", map[string]any{"issues": issues}); err != nil {
		_, _ = fmt.Fprintf(stdout, "::warning title=Sentry collection skipped::%v\n", err)
	}
}

// RunCollect collects workflow/dispatch/Sentry error payloads for chef-cli insight.
func RunCollect(ctx context.Context, cfg CollectConfig, stdout, stderr io.Writer) int {
	if cfg.Root == "" {
		cfg.Root = "."
	}
	if err := os.MkdirAll(cfg.OutDir, 0o750); err != nil {
		_, _ = fmt.Fprintf(stderr, "sentinel-collect: %v\n", err)
		return 1
	}
	var err error
	switch cfg.EventName {
	case "workflow_run":
		err = collectWorkflowEvent(ctx, cfg, stdout)
	case "repository_dispatch":
		err = collectDispatchEvent(cfg)
	case "schedule", "workflow_dispatch":
		err = collectScheduledEvents(ctx, cfg, stdout)
	}
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "sentinel-collect: %v\n", err)
		return 1
	}
	collectSentryIssues(ctx, cfg, stdout)
	return 0
}

// RunSummary appends a formatted Markdown summary from chef-cli insight's summary.json.
func RunSummary(summaryPath, stepSummaryPath string, stderr io.Writer) int {
	raw, err := os.ReadFile(summaryPath) //nolint:gosec // internal tool reads workspace file path
	if err != nil {
		if os.IsNotExist(err) {
			return 0
		}
		_, _ = fmt.Fprintf(stderr, "sentinel-summary: %v\n", err)
		return 1
	}
	summary, err := decodeJSONValue(raw)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "sentinel-summary: %v\n", err)
		return 1
	}
	getVal := func(k string) any {
		if v, ok := summary[k]; ok && v != nil {
			return v
		}
		return 0
	}
	lines := []string{
		"### Error to insight",
		"",
		fmt.Sprintf("- events: %v", getVal("events")),
		fmt.Sprintf("- insights: %v", getVal("insights")),
		fmt.Sprintf("- issues created: %v", getVal("created")),
		fmt.Sprintf("- issues commented: %v", getVal("commented")),
		fmt.Sprintf("- already tracked (skipped): %v", getVal("skipped")),
	}
	f, err := os.OpenFile(stepSummaryPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600) //nolint:gosec // internal tool reads workspace file path
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "sentinel-summary: %v\n", err)
		return 1
	}
	defer func() { _ = f.Close() }()
	_, _ = fmt.Fprintln(f, strings.Join(lines, "\n"))
	return 0
}
