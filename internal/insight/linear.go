package insight

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
)

const (
	linearListOpenQuery = `query ListOpenInsightIssues($teamId: ID!, $first: Int!, $after: String) {
  issues(first: $first, after: $after, filter: { team: { id: { eq: $teamId } }, state: { type: { nin: ["completed", "canceled"] } } }) {
    nodes { id identifier title description }
    pageInfo { hasNextPage endCursor }
  }
}`
	linearListCommentsQuery = `query ListIssueComments($issueId: String!, $first: Int!, $after: String) {
  issue(id: $issueId) {
    comments(first: $first, after: $after) {
      nodes { body }
      pageInfo { hasNextPage endCursor }
    }
  }
}`
	linearCreateIssueMutation = `mutation CreateInsightIssue($input: IssueCreateInput!) {
  issueCreate(input: $input) {
    success
    issue { id identifier }
  }
}`
	linearCreateCommentMutation = `mutation CreateInsightComment($input: CommentCreateInput!) {
  commentCreate(input: $input) {
    success
    comment { id }
  }
}`
)

// LinearTracker implements [IssueTracker] against Linear's GraphQL API using
// fixed parameterized operations and dynamic team/project configuration.
type LinearTracker struct {
	client           httpDoer
	endpoint         string
	token            string
	authMode         AuthMode
	teamID           string
	projectID        string
	maxResponseBytes int64

	mu             sync.Mutex
	nextNum        int
	numToID        map[int]string
	numToKey       map[int]string
	idToNum        map[string]int
	nextCommentID  int64
	commentIDToNum map[string]int64
}

// NewLinearTracker builds a fail-closed Linear issue tracker.
func NewLinearTracker(cfg TrackerConfig) (*LinearTracker, error) {
	if strings.TrimSpace(cfg.Token) == "" {
		return nil, errors.New("linear tracker requires a token")
	}
	teamID := strings.TrimSpace(cfg.TeamID)
	if teamID == "" {
		return nil, errors.New("linear tracker requires team_id")
	}
	endpoint, err := validateTrackerEndpoint("linear", cfg.Endpoint)
	if err != nil {
		return nil, err
	}
	authMode, err := normalizeAuthMode(cfg.AuthMode)
	if err != nil {
		return nil, err
	}
	client, err := newConnectorHTTPClient("insight-linear", cfg.Version, cfg.Timeout)
	if err != nil {
		return nil, err
	}
	return &LinearTracker{
		client:           client,
		endpoint:         endpoint,
		token:            strings.TrimSpace(cfg.Token),
		authMode:         authMode,
		teamID:           teamID,
		projectID:        strings.TrimSpace(cfg.ProjectID),
		maxResponseBytes: defaultResponseBytes,
		nextNum:          1,
		numToID:          make(map[int]string),
		numToKey:         make(map[int]string),
		idToNum:          make(map[string]int),
		nextCommentID:    1,
		commentIDToNum:   make(map[string]int64),
	}, nil
}

// ExternalID returns the Linear identifier (or UUID) for a local tracking number.
func (t *LinearTracker) ExternalID(number int) string {
	t.mu.Lock()
	defer t.mu.Unlock()
	if key := t.numToKey[number]; key != "" {
		return key
	}
	return t.numToID[number]
}

func (t *LinearTracker) registerIssue(id, identifier string) int {
	t.mu.Lock()
	defer t.mu.Unlock()
	if num, ok := t.idToNum[id]; ok {
		if identifier != "" {
			t.numToKey[num] = identifier
		}
		return num
	}
	num := t.nextNum
	t.nextNum++
	t.idToNum[id] = num
	t.numToID[num] = id
	if identifier != "" {
		t.numToKey[num] = identifier
	} else {
		t.numToKey[num] = id
	}
	return num
}

func (t *LinearTracker) registerComment(id string) int64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	if num, ok := t.commentIDToNum[id]; ok {
		return num
	}
	num := t.nextCommentID
	t.nextCommentID++
	t.commentIDToNum[id] = num
	return num
}

func (t *LinearTracker) lookupIssueID(number int) (string, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	id, ok := t.numToID[number]
	if !ok || id == "" {
		return "", fmt.Errorf("linear tracker: unknown issue reference #%d", number)
	}
	return id, nil
}

type linearPageInfo struct {
	HasNextPage bool   `json:"hasNextPage"`
	EndCursor   string `json:"endCursor"`
}

// ListOpen returns open Linear issues in the configured team across all pages
// up to [defaultIssuePageLimit].
func (t *LinearTracker) ListOpen(ctx context.Context, _ string) ([]ExistingIssue, error) {
	var issues []ExistingIssue
	var after string
	for range defaultIssuePageLimit {
		page, info, err := t.listOpenPage(ctx, after)
		if err != nil {
			return nil, err
		}
		issues = append(issues, page...)
		nextCursor := strings.TrimSpace(info.EndCursor)
		if !info.HasNextPage || nextCursor == "" || nextCursor == after {
			break
		}
		after = nextCursor
	}
	return issues, nil
}

func (t *LinearTracker) listOpenPage(ctx context.Context, after string) ([]ExistingIssue, linearPageInfo, error) {
	var resp struct {
		Issues struct {
			Nodes []struct {
				ID          string `json:"id"`
				Identifier  string `json:"identifier"`
				Title       string `json:"title"`
				Description string `json:"description"`
			} `json:"nodes"`
			PageInfo linearPageInfo `json:"pageInfo"`
		} `json:"issues"`
	}
	vars := map[string]any{"teamId": t.teamID, "first": defaultIssuePageSize}
	if after != "" {
		vars["after"] = after
	}
	if err := t.graphql(ctx, linearListOpenQuery, vars, &resp); err != nil {
		return nil, linearPageInfo{}, err
	}
	issues := make([]ExistingIssue, 0, len(resp.Issues.Nodes))
	for _, node := range resp.Issues.Nodes {
		if strings.TrimSpace(node.ID) == "" {
			continue
		}
		num := t.registerIssue(node.ID, node.Identifier)
		extID := node.Identifier
		if extID == "" {
			extID = node.ID
		}
		issues = append(issues, ExistingIssue{
			Number:     num,
			ExternalID: extID,
			Title:      node.Title,
			Body:       node.Description,
		})
	}
	return issues, resp.Issues.PageInfo, nil
}

// ListComments returns comment bodies for a previously tracked Linear issue
// across all pages up to [defaultIssuePageLimit].
func (t *LinearTracker) ListComments(ctx context.Context, number int) ([]string, error) {
	issueID, err := t.lookupIssueID(number)
	if err != nil {
		return nil, err
	}
	var bodies []string
	var after string
	for range defaultIssuePageLimit {
		page, info, err := t.listCommentsPage(ctx, issueID, after)
		if err != nil {
			return nil, err
		}
		bodies = append(bodies, page...)
		nextCursor := strings.TrimSpace(info.EndCursor)
		if !info.HasNextPage || nextCursor == "" || nextCursor == after {
			break
		}
		after = nextCursor
	}
	return bodies, nil
}

func (t *LinearTracker) listCommentsPage(ctx context.Context, issueID, after string) ([]string, linearPageInfo, error) {
	var resp struct {
		Issue struct {
			Comments struct {
				Nodes []struct {
					Body string `json:"body"`
				} `json:"nodes"`
				PageInfo linearPageInfo `json:"pageInfo"`
			} `json:"comments"`
		} `json:"issue"`
	}
	vars := map[string]any{"issueId": issueID, "first": defaultIssuePageSize}
	if after != "" {
		vars["after"] = after
	}
	if err := t.graphql(ctx, linearListCommentsQuery, vars, &resp); err != nil {
		return nil, linearPageInfo{}, err
	}
	bodies := make([]string, 0, len(resp.Issue.Comments.Nodes))
	for _, node := range resp.Issue.Comments.Nodes {
		bodies = append(bodies, node.Body)
	}
	return bodies, resp.Issue.Comments.PageInfo, nil
}

// CreateIssue creates a Linear issue in the configured team and returns a local tracking number.
func (t *LinearTracker) CreateIssue(ctx context.Context, title, body string, _ []string) (int, error) {
	if strings.TrimSpace(title) == "" {
		return 0, errors.New("issue title is required")
	}
	input := map[string]any{
		"teamId":      t.teamID,
		"title":       title,
		"description": body,
	}
	if t.projectID != "" {
		input["projectId"] = t.projectID
	}
	var resp struct {
		IssueCreate struct {
			Success bool `json:"success"`
			Issue   struct {
				ID         string `json:"id"`
				Identifier string `json:"identifier"`
			} `json:"issue"`
		} `json:"issueCreate"`
	}
	if err := t.graphql(ctx, linearCreateIssueMutation, map[string]any{"input": input}, &resp); err != nil {
		return 0, err
	}
	if !resp.IssueCreate.Success || strings.TrimSpace(resp.IssueCreate.Issue.ID) == "" {
		return 0, errors.New("linear API rejected issue creation")
	}
	return t.registerIssue(resp.IssueCreate.Issue.ID, resp.IssueCreate.Issue.Identifier), nil
}

// CreateComment appends a recurrence comment to an existing Linear issue.
func (t *LinearTracker) CreateComment(ctx context.Context, number int, body string) (int64, error) {
	issueID, err := t.lookupIssueID(number)
	if err != nil {
		return 0, err
	}
	var resp struct {
		CommentCreate struct {
			Success bool `json:"success"`
			Comment struct {
				ID string `json:"id"`
			} `json:"comment"`
		} `json:"commentCreate"`
	}
	vars := map[string]any{"input": map[string]any{"issueId": issueID, "body": body}}
	if err := t.graphql(ctx, linearCreateCommentMutation, vars, &resp); err != nil {
		return 0, err
	}
	commentID := strings.TrimSpace(resp.CommentCreate.Comment.ID)
	if !resp.CommentCreate.Success || commentID == "" {
		return 0, errors.New("linear API rejected comment creation")
	}
	return t.registerComment(commentID), nil
}

func (t *LinearTracker) graphql(ctx context.Context, query string, variables map[string]any, output any) error {
	payload, err := json.Marshal(map[string]any{"query": query, "variables": variables})
	if err != nil {
		return fmt.Errorf("encode linear request: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, t.endpoint, bytes.NewReader(payload))
	if err != nil {
		return fmt.Errorf("build linear request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	if t.authMode == AuthModeAPIKey {
		req.Header.Set("Authorization", t.token)
	} else {
		req.Header.Set("Authorization", "Bearer "+t.token)
	}
	resp, err := t.client.Do(req)
	if err != nil {
		return fmt.Errorf("linear request failed: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	data, err := io.ReadAll(io.LimitReader(resp.Body, t.maxResponseBytes))
	if err != nil {
		return fmt.Errorf("read linear response: %w", err)
	}
	if resp.StatusCode == http.StatusUnauthorized {
		return errors.New("linear_auth_failed: unauthorized (401)")
	}
	if resp.StatusCode == http.StatusForbidden {
		return errors.New("linear_scope_denied: forbidden (403)")
	}
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return fmt.Errorf("linear_upstream_error: status %d", resp.StatusCode)
	}
	var envelope struct {
		Data   json.RawMessage `json:"data"`
		Errors []struct {
			Message string `json:"message"`
		} `json:"errors"`
	}
	if err := json.Unmarshal(data, &envelope); err != nil {
		return fmt.Errorf("decode linear response: %w", err)
	}
	if len(envelope.Errors) > 0 {
		return fmt.Errorf("linear_graphql_error: %s", errorSnippet([]byte(envelope.Errors[0].Message)))
	}
	if output != nil && len(bytes.TrimSpace(envelope.Data)) > 0 {
		if err := json.Unmarshal(envelope.Data, output); err != nil {
			return fmt.Errorf("decode linear data: %w", err)
		}
	}
	return nil
}
