package github

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/GroepOnline/Smart-load-orchestra/internal/httpclient"
)

// Defense-in-depth body bounds for response handling. These are Class-C
// tunables, not protocol constants: responses are small JSON documents and
// error snippets only need enough bytes to diagnose. NewChecksClient
// applies inline defaults; WithBodyLimits overrides them per client.

var errChecksBaseRequired = errors.New("checks client requires a valid HTTP(S) base URL")

// doer is the outbound HTTP port satisfied by *http.Client; it exists so
// tests can substitute a stub without touching the User-Agent transport.
type doer interface {
	Do(req *http.Request) (*http.Response, error)
}

// APIError reports a non-2xx response from the GitHub Checks API.
type APIError struct {
	Method     string
	Path       string
	StatusCode int
	Body       string
}

func (e *APIError) Error() string {
	return fmt.Sprintf("github checks API %s %s: status %d: %s", e.Method, e.Path, e.StatusCode, e.Body)
}

// ChecksClient is a minimal GitHub Checks API client. It is safe for
// concurrent use; the token is sent as a bearer credential and never
// logged. baseURL selects the REST endpoint (DefaultAPIBaseURL for
// github.com, an enterprise host, or a test server).
type ChecksClient struct {
	client doer
	base   string
	token  string
	// Class-C body bounds; inline defaults below, overridable per client
	// via WithBodyLimits.
	maxResponseBytes    int64
	maxErrorSnippetByte int
}

// ChecksClientOption customizes a ChecksClient at construction time.
type ChecksClientOption func(*ChecksClient)

// WithBodyLimits overrides the Class-C response-handling bounds: the
// maximum response body read and the maximum error snippet retained in
// APIError. Non-positive values are rejected.
func WithBodyLimits(maxResponseBytes int64, maxErrorSnippetBytes int) ChecksClientOption {
	return func(c *ChecksClient) {
		c.maxResponseBytes = maxResponseBytes
		c.maxErrorSnippetByte = maxErrorSnippetBytes
	}
}

// NewChecksClient builds a client whose outbound requests carry
// User-Agent "chefgroep-exec-bridge/<version>" via internal/httpclient.
func NewChecksClient(baseURL, token, version string, timeout time.Duration, opts ...ChecksClientOption) (*ChecksClient, error) {
	hc, err := httpclient.New("bridge", version)
	if err != nil {
		return nil, err
	}
	base := strings.TrimSuffix(baseURL, "/")
	if !validChecksBase(base) {
		return nil, errChecksBaseRequired
	}
	if timeout <= 0 {
		return nil, errors.New("checks client timeout must be positive")
	}
	hc.Timeout = timeout
	hc.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	c := &ChecksClient{
		client:              hc,
		base:                base,
		token:               token,
		maxResponseBytes:    4 << 20,
		maxErrorSnippetByte: 4 << 10,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(c)
		}
	}
	if c.maxResponseBytes <= 0 || c.maxErrorSnippetByte <= 0 {
		return nil, errors.New("checks client body limits must be positive")
	}
	return c, nil
}

// validChecksBase requires an absolute http(s) URL with no userinfo, query or
// fragment: the client appends paths by string concatenation.
func validChecksBase(base string) bool {
	parsed, err := url.Parse(base)
	if err != nil {
		return false
	}
	if parsed.Hostname() == "" || (parsed.Scheme != "http" && parsed.Scheme != "https") {
		return false
	}
	return parsed.User == nil && parsed.RawQuery == "" && !parsed.ForceQuery &&
		parsed.Fragment == "" && !strings.Contains(base, "#")
}

// CheckRunAnnotation is one Checks API annotation. Columns only apply
// when start and end lines are equal.
type CheckRunAnnotation struct {
	Path            string `json:"path"`
	StartLine       int    `json:"start_line"`
	EndLine         int    `json:"end_line"`
	StartColumn     *int   `json:"start_column,omitempty"`
	EndColumn       *int   `json:"end_column,omitempty"`
	AnnotationLevel string `json:"annotation_level"`
	Message         string `json:"message"`
	Title           string `json:"title,omitempty"`
	RawDetails      string `json:"raw_details,omitempty"`
}

// CheckRunOutput is the output object of a check run. Title and summary
// are required whenever output is sent; summary and text are truncated to
// MaxCheckRunTextBytes and annotations are split into batches of at most
// MaxAnnotationsPerRequest.
type CheckRunOutput struct {
	Title       string               `json:"title"`
	Summary     string               `json:"summary"`
	Text        string               `json:"text,omitempty"`
	Annotations []CheckRunAnnotation `json:"annotations,omitempty"`
}

// CreateCheckRunInput is the create-a-check-run request body subset.
type CreateCheckRunInput struct {
	Name        string          `json:"name"`
	HeadSHA     string          `json:"head_sha"`
	DetailsURL  string          `json:"details_url,omitempty"`
	ExternalID  string          `json:"external_id,omitempty"`
	Status      string          `json:"status,omitempty"`
	Conclusion  string          `json:"conclusion,omitempty"`
	CompletedAt *time.Time      `json:"completed_at,omitempty"`
	Output      *CheckRunOutput `json:"output,omitempty"`
}

// UpdateCheckRunInput is the update-a-check-run request body subset.
type UpdateCheckRunInput struct {
	Name        string          `json:"name,omitempty"`
	DetailsURL  string          `json:"details_url,omitempty"`
	ExternalID  string          `json:"external_id,omitempty"`
	Status      string          `json:"status,omitempty"`
	Conclusion  string          `json:"conclusion,omitempty"`
	CompletedAt *time.Time      `json:"completed_at,omitempty"`
	Output      *CheckRunOutput `json:"output,omitempty"`
}

// CheckRun is the response subset needed for deterministic external-id
// dedupe. The Checks API may omit nullable fields, so all mutable evidence
// fields are pointers here.
type CheckRun struct {
	ID         int64           `json:"id"`
	Name       string          `json:"name"`
	HeadSHA    string          `json:"head_sha"`
	ExternalID string          `json:"external_id"`
	Status     string          `json:"status"`
	Conclusion *string         `json:"conclusion"`
	DetailsURL *string         `json:"details_url"`
	Output     *CheckRunOutput `json:"output"`
}

// ListCheckRunsForRef lists every check-run page for one exact commit ref.
// Pagination is total-count bounded and hard-limited at ten pages so a bad
// upstream response cannot turn evidence dedupe into an unbounded scan.
func (c *ChecksClient) ListCheckRunsForRef(ctx context.Context, owner, repo, ref string) ([]CheckRun, error) {
	path, err := repoPath(owner, repo)
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(ref) == "" {
		return nil, errors.New("check run list requires a non-empty commit ref")
	}
	base := path + "/commits/" + url.PathEscape(ref) + "/check-runs"
	runs := make([]CheckRun, 0, 100)
	for page := 1; page <= 10; page++ {
		query := url.Values{}
		query.Set("filter", "all")
		query.Set("per_page", "100")
		query.Set("page", strconv.Itoa(page))
		var out struct {
			TotalCount int        `json:"total_count"`
			CheckRuns  []CheckRun `json:"check_runs"`
		}
		if err := c.do(ctx, http.MethodGet, base+"?"+query.Encode(), nil, &out); err != nil {
			return nil, err
		}
		if out.TotalCount < 0 || out.TotalCount > 1000 || len(out.CheckRuns) > 100 {
			return nil, errors.New("checks API returned invalid or unbounded check-run page shape")
		}
		runs = append(runs, out.CheckRuns...)
		if len(runs) > out.TotalCount {
			return nil, errors.New("checks API pagination exceeded its declared total_count")
		}
		if len(runs) == out.TotalCount {
			return runs, nil
		}
		if len(out.CheckRuns) == 0 {
			return nil, errors.New("checks API pagination ended before its declared total_count")
		}
	}
	return nil, errors.New("checks API pagination exceeded the bounded evidence dedupe scan")
}

func repoPath(owner, repo string) (string, error) {
	for _, part := range []string{owner, repo} {
		if part == "" || part == "." || part == ".." || strings.TrimSpace(part) != part || strings.ContainsAny(part, "/\\") {
			return "", errors.New("checks client requires valid owner and repository names")
		}
	}
	return "/repos/" + url.PathEscape(owner) + "/" + url.PathEscape(repo), nil
}

// CreateCheckRun creates a check run and returns its ID. When Output
// carries more than MaxAnnotationsPerRequest annotations, the first batch
// rides the create request and the remainder are appended through update
// calls.
func (c *ChecksClient) CreateCheckRun(ctx context.Context, owner, repo string, in CreateCheckRunInput) (int64, error) {
	path, err := repoPath(owner, repo)
	if err != nil {
		return 0, err
	}
	if strings.TrimSpace(in.Name) == "" || strings.TrimSpace(in.HeadSHA) == "" {
		return 0, errors.New("check run requires name and head SHA")
	}
	apiPath := path + "/check-runs"
	var rest []CheckRunAnnotation
	if in.Output != nil {
		first, remaining, err := prepareOutput(in.Output)
		if err != nil {
			return 0, err
		}
		in.Output = first
		rest = remaining
	}
	var out struct {
		ID int64 `json:"id"`
	}
	if err := c.do(ctx, http.MethodPost, apiPath, in, &out); err != nil {
		return 0, err
	}
	if out.ID <= 0 {
		return 0, errors.New("checks API returned no positive check run ID")
	}
	if len(rest) > 0 {
		checkPath := fmt.Sprintf("%s/%d", apiPath, out.ID)
		for len(rest) > 0 {
			batch, remaining := nextAnnotationBatch(rest)
			rest = remaining
			if err := c.patchAnnotations(ctx, checkPath, in.Output, batch); err != nil {
				return out.ID, err
			}
		}
	}
	return out.ID, nil
}

// UpdateCheckRun updates a check run. When Output carries more than
// MaxAnnotationsPerRequest annotations, the first request carries the
// truncated text plus the first batch and each subsequent PATCH appends
// the next annotation batch (the API appends annotations per request).
func (c *ChecksClient) UpdateCheckRun(ctx context.Context, owner, repo string, checkRunID int64, in UpdateCheckRunInput) error {
	path, err := repoPath(owner, repo)
	if err != nil {
		return err
	}
	if checkRunID <= 0 {
		return errors.New("check run ID must be positive")
	}
	apiPath := fmt.Sprintf("%s/check-runs/%d", path, checkRunID)
	if in.Output == nil {
		return c.do(ctx, http.MethodPatch, apiPath, in, nil)
	}
	first, rest, err := prepareOutput(in.Output)
	if err != nil {
		return err
	}
	in.Output = first
	if err := c.do(ctx, http.MethodPatch, apiPath, in, nil); err != nil {
		return err
	}
	for len(rest) > 0 {
		batch, remaining := nextAnnotationBatch(rest)
		rest = remaining
		if err := c.patchAnnotations(ctx, apiPath, first, batch); err != nil {
			return err
		}
	}
	return nil
}

// patchAnnotations sends one update carrying only an annotation batch;
// title and summary are repeated because the API requires them whenever
// output is present, and omitted fields stay unchanged.
func (c *ChecksClient) patchAnnotations(ctx context.Context, apiPath string, base *CheckRunOutput, annotations []CheckRunAnnotation) error {
	payload := UpdateCheckRunInput{
		Output: &CheckRunOutput{
			Title:       base.Title,
			Summary:     base.Summary,
			Annotations: annotations,
		},
	}
	return c.do(ctx, http.MethodPatch, apiPath, payload, nil)
}

// prepareOutput validates output, truncates summary and text to MaxCheckRunTextBytes
// on a rune boundary and splits annotations into the first batch plus the
// remainder for subsequent requests.
func prepareOutput(out *CheckRunOutput) (*CheckRunOutput, []CheckRunAnnotation, error) {
	if out.Title == "" || out.Summary == "" {
		return nil, nil, errors.New("check run output requires non-empty title and summary")
	}
	cp := *out
	cp.Summary = truncateRunes(cp.Summary, MaxCheckRunTextBytes)
	cp.Text = truncateRunes(cp.Text, MaxCheckRunTextBytes)
	var rest []CheckRunAnnotation
	if len(cp.Annotations) > MaxAnnotationsPerRequest {
		rest = cp.Annotations[MaxAnnotationsPerRequest:]
		cp.Annotations = cp.Annotations[:MaxAnnotationsPerRequest]
	}
	return &cp, rest, nil
}

func nextAnnotationBatch(annotations []CheckRunAnnotation) ([]CheckRunAnnotation, []CheckRunAnnotation) {
	n := min(len(annotations), MaxAnnotationsPerRequest)
	return annotations[:n], annotations[n:]
}

// truncateRunes bounds s to maxBytes without splitting a UTF-8 rune.
func truncateRunes(s string, maxBytes int) string {
	if maxBytes <= 0 {
		return ""
	}
	if len(s) <= maxBytes {
		return s
	}
	end := maxBytes
	for end > 0 && !utf8.RuneStart(s[end]) {
		end--
	}
	return s[:end]
}

func (c *ChecksClient) do(ctx context.Context, method, apiPath string, in, out any) error {
	var body io.Reader
	if in != nil {
		raw, err := json.Marshal(in)
		if err != nil {
			return fmt.Errorf("marshal %s %s body: %w", method, apiPath, err)
		}
		body = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.base+apiPath, body)
	if err != nil {
		return fmt.Errorf("build %s %s request: %w", method, apiPath, err)
	}
	req.Header.Set("Accept", "application/vnd.github+json")
	req.Header.Set("X-GitHub-Api-Version", GitHubAPIVersion)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}
	resp, err := c.client.Do(req)
	if err != nil {
		return fmt.Errorf("%s %s: %w", method, apiPath, err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, c.maxResponseBytes))
	if err != nil {
		return fmt.Errorf("read %s %s response: %w", method, apiPath, err)
	}
	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		snippet := raw
		if len(snippet) > c.maxErrorSnippetByte {
			snippet = snippet[:c.maxErrorSnippetByte]
		}
		body := string(snippet)
		if c.token != "" {
			body = strings.ReplaceAll(body, c.token, "[redacted]")
		}
		return &APIError{Method: method, Path: apiPath, StatusCode: resp.StatusCode, Body: body}
	}
	if out == nil {
		return nil
	}
	if err := json.Unmarshal(raw, out); err != nil {
		return fmt.Errorf("decode %s %s response: %w", method, apiPath, err)
	}
	return nil
}
