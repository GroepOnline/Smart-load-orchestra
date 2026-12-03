package insight

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/netip"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"

	ghapi "github.com/GroepOnline/Smart-load-orchestra/internal/github"
	"github.com/GroepOnline/Smart-load-orchestra/internal/httpclient"
)

const (
	defaultIssuePageSize     = 100
	defaultIssuePageLimit    = 50
	defaultResponseBytes     = 4 << 20
	defaultErrorSnippet      = 512
	issueRequestTimeoutFloor = time.Second
)

var (
	repositoryPart = regexp.MustCompile(`^[A-Za-z0-9_.-]{1,100}$`)
	errBaseURL     = errors.New("GitHub tracker requires an absolute HTTP(S) API base URL")
)

type httpDoer interface {
	Do(req *http.Request) (*http.Response, error)
}

// APIError reports a non-2xx GitHub API response without exposing credentials.
type APIError struct {
	Method     string
	Path       string
	StatusCode int
	Body       string
}

// Error implements error.
func (e *APIError) Error() string {
	return fmt.Sprintf("github API %s %s: status %d: %s", e.Method, e.Path, e.StatusCode, e.Body)
}

// GitHubTracker implements [IssueTracker] against the GitHub REST API.
type GitHubTracker struct {
	client           httpDoer
	base             string
	token            string
	owner            string
	repo             string
	maxResponseBytes int64
}

// NewGitHubTracker builds a tracker for one repository. The token is sent only
// as a bearer credential; it is never included in error text or logs.
func NewGitHubTracker(baseURL, token, owner, repo, version string, timeout time.Duration) (*GitHubTracker, error) {
	if strings.TrimSpace(token) == "" {
		return nil, errors.New("GitHub tracker requires a token")
	}
	if !repositoryPart.MatchString(owner) || !repositoryPart.MatchString(repo) {
		return nil, fmt.Errorf("invalid repository %q/%q", owner, repo)
	}
	base := strings.TrimSuffix(strings.TrimSpace(baseURL), "/")
	parsed, err := url.Parse(base)
	if err != nil || parsed.Host == "" || (parsed.Scheme != "https" && parsed.Scheme != "http") {
		return nil, errBaseURL
	}
	if parsed.Scheme == "http" && !isLoopbackHost(parsed.Hostname()) {
		return nil, errors.New("GitHub tracker plaintext HTTP is limited to loopback test endpoints")
	}
	if timeout < issueRequestTimeoutFloor {
		return nil, fmt.Errorf("GitHub tracker timeout must be at least %s", issueRequestTimeoutFloor)
	}
	client, err := httpclient.New("insight", version)
	if err != nil {
		return nil, err
	}
	client.Timeout = timeout
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return &GitHubTracker{
		client:           client,
		base:             base,
		token:            token,
		owner:            owner,
		repo:             repo,
		maxResponseBytes: defaultResponseBytes,
	}, nil
}

func isLoopbackHost(host string) bool {
	if strings.EqualFold(host, "localhost") {
		return true
	}
	host = strings.TrimSuffix(strings.TrimPrefix(host, "["), "]")
	addr, err := netip.ParseAddr(host)
	return err == nil && addr.IsLoopback()
}

type githubIssue struct {
	Number      int    `json:"number"`
	Title       string `json:"title"`
	Body        string `json:"body"`
	PullRequest *struct {
		URL string `json:"url"`
	} `json:"pull_request"`
}

type githubComment struct {
	Body string `json:"body"`
}

// ListOpen returns open issues carrying the insight label, excluding pull
// requests (the issues endpoint returns both).
func (t *GitHubTracker) ListOpen(ctx context.Context, label string) ([]ExistingIssue, error) {
	query := url.Values{"state": {"open"}, "per_page": {strconv.Itoa(defaultIssuePageSize)}}
	if label = strings.TrimSpace(label); label != "" {
		query.Set("labels", label)
	}
	var issues []githubIssue
	for page := 1; page <= defaultIssuePageLimit; page++ {
		query.Set("page", strconv.Itoa(page))
		var batch []githubIssue
		if err := t.do(ctx, http.MethodGet, t.repoPath("/issues")+"?"+query.Encode(), nil, &batch); err != nil {
			return nil, err
		}
		issues = append(issues, batch...)
		if len(batch) < defaultIssuePageSize {
			break
		}
		if page == defaultIssuePageLimit {
			return nil, errors.New("open insight issues exceed the pagination limit")
		}
	}
	existing := make([]ExistingIssue, 0, len(issues))
	for _, issue := range issues {
		if issue.PullRequest != nil {
			continue
		}
		existing = append(existing, ExistingIssue{Number: issue.Number, Title: issue.Title, Body: issue.Body})
	}
	return existing, nil
}

// ListComments returns comment bodies for an issue.
func (t *GitHubTracker) ListComments(ctx context.Context, number int) ([]string, error) {
	if number <= 0 {
		return nil, errors.New("issue number must be positive")
	}
	query := url.Values{"per_page": {strconv.Itoa(defaultIssuePageSize)}}
	var bodies []string
	for page := 1; page <= defaultIssuePageLimit; page++ {
		query.Set("page", strconv.Itoa(page))
		var batch []githubComment
		path := fmt.Sprintf("%s/%d/comments", t.repoPath("/issues"), number)
		if err := t.do(ctx, http.MethodGet, path+"?"+query.Encode(), nil, &batch); err != nil {
			return nil, err
		}
		for _, comment := range batch {
			bodies = append(bodies, comment.Body)
		}
		if len(batch) < defaultIssuePageSize {
			return bodies, nil
		}
		if page == defaultIssuePageLimit {
			return nil, errors.New("issue comments exceed the pagination limit")
		}
	}
	return bodies, nil
}

// CreateIssue opens an issue and returns its number.
func (t *GitHubTracker) CreateIssue(ctx context.Context, title, body string, labels []string) (int, error) {
	if strings.TrimSpace(title) == "" {
		return 0, errors.New("issue title is required")
	}
	payload := map[string]any{"title": title, "body": body}
	if len(labels) != 0 {
		payload["labels"] = labels
	}
	var created struct {
		Number int `json:"number"`
	}
	if err := t.do(ctx, http.MethodPost, t.repoPath("/issues"), payload, &created); err != nil {
		return 0, err
	}
	if created.Number <= 0 {
		return 0, errors.New("GitHub API returned an issue without a number")
	}
	return created.Number, nil
}

// CreateComment appends a comment to an issue and returns its ID.
func (t *GitHubTracker) CreateComment(ctx context.Context, number int, body string) (int64, error) {
	if number <= 0 {
		return 0, errors.New("issue number must be positive")
	}
	path := fmt.Sprintf("%s/%d/comments", t.repoPath("/issues"), number)
	var created struct {
		ID int64 `json:"id"`
	}
	if err := t.do(ctx, http.MethodPost, path, map[string]string{"body": body}, &created); err != nil {
		return 0, err
	}
	return created.ID, nil
}

func (t *GitHubTracker) repoPath(suffix string) string {
	return "/repos/" + url.PathEscape(t.owner) + "/" + url.PathEscape(t.repo) + suffix
}

func (t *GitHubTracker) do(ctx context.Context, method, path string, input, output any) error {
	var body io.Reader
	if input != nil {
		encoded, err := json.Marshal(input)
		if err != nil {
			return fmt.Errorf("encode GitHub request: %w", err)
		}
		body = bytes.NewReader(encoded)
	}
	request, err := http.NewRequestWithContext(ctx, method, t.base+path, body)
	if err != nil {
		return fmt.Errorf("build GitHub request: %w", err)
	}
	request.Header.Set("Authorization", "Bearer "+t.token)
	request.Header.Set("Accept", "application/vnd.github+json")
	request.Header.Set("X-GitHub-Api-Version", ghapi.GitHubAPIVersion)
	if input != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	response, err := t.client.Do(request)
	if err != nil {
		return fmt.Errorf("GitHub API %s %s: %w", method, path, err)
	}
	defer func() { _ = response.Body.Close() }()
	data, err := io.ReadAll(io.LimitReader(response.Body, t.maxResponseBytes))
	if err != nil {
		return fmt.Errorf("read GitHub response: %w", err)
	}
	if response.StatusCode < 200 || response.StatusCode > 299 {
		return &APIError{Method: method, Path: path, StatusCode: response.StatusCode, Body: errorSnippet(data)}
	}
	if output != nil && len(bytes.TrimSpace(data)) != 0 {
		if err := json.Unmarshal(data, output); err != nil {
			return fmt.Errorf("decode GitHub response: %w", err)
		}
	}
	return nil
}

func errorSnippet(data []byte) string {
	if len(data) > defaultErrorSnippet {
		data = data[:defaultErrorSnippet]
	}
	return strings.TrimSpace(strings.ToValidUTF8(string(data), ""))
}
